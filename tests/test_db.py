"""The bounded read and the one write in ``db``: the seam every tool crosses."""

from __future__ import annotations

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import DictRow

from lares_mcp_bridge import db
from lares_mcp_bridge.config import Settings

# A source without group addresses: the bounded read itself, no visibility predicate
_EMS_NEWEST_FIRST = "SELECT time, topic, curburnpow FROM ems_esp ORDER BY time DESC"


async def test_read_serializes_rows_and_reports_the_cap(db_pool: None, settings: Settings) -> None:
    result = await db.read("t", "ems_esp", _EMS_NEWEST_FIRST, limit=3, overflow="truncate")
    assert len(result.rows) == 3
    assert result.limit == 3
    assert result.truncated is True
    assert isinstance(result.rows[0]["time"], str)  # datetimes arrive isoformat


async def test_read_without_limit_uses_the_configured_cap(
    db_pool: None, settings: Settings
) -> None:
    result = await db.read("t", "ems_esp", _EMS_NEWEST_FIRST, overflow="truncate")
    assert result.limit == settings.query_row_limit
    assert result.truncated is False
    assert len(result.rows) == 201  # the whole seed fits under the default cap


async def test_read_caps_a_caller_limit_at_the_configured_cap(settings: Settings) -> None:
    await db.init_pool(settings.model_copy(update={"query_row_limit": 5}))
    try:
        result = await db.read("t", "ems_esp", _EMS_NEWEST_FIRST, limit=500, overflow="truncate")
        assert result.limit == 5
        assert len(result.rows) == 5
        assert result.truncated is True
    finally:
        await db.close_pool()


async def test_read_errors_on_overflow_with_the_hint(settings: Settings) -> None:
    await db.init_pool(settings.model_copy(update={"query_row_limit": 5}))
    try:
        with pytest.raises(ValueError, match="row_limit_exceeded.*exceed 5 rows; shorten it"):
            await db.read("t", "ems_esp", _EMS_NEWEST_FIRST, overflow="error", hint="shorten it")
    finally:
        await db.close_pool()


async def test_read_accepts_composed_statements(db_pool: None) -> None:
    stmt = sql.SQL("SELECT {col} FROM {tbl} ORDER BY {col} DESC").format(
        col=sql.Identifier("time"), tbl=sql.Identifier("ems_esp")
    )
    result = await db.read("t", "ems_esp", stmt, limit=1, overflow="truncate")
    assert len(result.rows) == 1


async def test_read_binds_params_before_the_limit(db_pool: None) -> None:
    result = await db.read(
        "t",
        "ems_esp",
        "SELECT topic FROM ems_esp WHERE topic = %s ORDER BY time DESC",
        ("boiler_data",),
        limit=2,
        overflow="truncate",
    )
    assert [r["topic"] for r in result.rows] == ["boiler_data", "boiler_data"]


@pytest.mark.parametrize("limit", [0, -1])
async def test_read_rejects_a_non_positive_limit(db_pool: None, limit: int) -> None:
    with pytest.raises(ValueError, match="invalid_limit"):
        await db.read("t", "ems_esp", _EMS_NEWEST_FIRST, limit=limit, overflow="truncate")


async def test_read_before_init_is_a_runtime_error() -> None:
    with pytest.raises(RuntimeError, match="init_pool"):
        await db.read("t", "ems_esp", _EMS_NEWEST_FIRST, overflow="error")


async def test_write_returns_the_serialized_returning_rows(
    db_pool: None, settings: Settings
) -> None:
    conn = psycopg.connect(settings.db_dsn, autocommit=True)
    try:
        conn.execute("TRUNCATE TABLE episode_verdicts")
        episode = conn.execute("SELECT id FROM episodes ORDER BY id LIMIT 1").fetchone()
    finally:
        conn.close()
    assert episode is not None
    rows = await db.write(
        "t",
        "episode_verdicts",
        "INSERT INTO episode_verdicts (episode_id, verdict) VALUES (%s, %s)"
        " RETURNING episode_id, verdict, decided_at",
        (episode[0], "real"),
    )
    assert rows[0]["verdict"] == "real"
    assert isinstance(rows[0]["decided_at"], str)


async def test_write_without_credentials_names_the_missing_setting(settings: Settings) -> None:
    read_only = settings.model_copy(update={"db_write_username": "", "db_write_password": ""})
    await db.init_pool(read_only)
    assert await db.init_write_pool(read_only) is None
    try:
        with pytest.raises(RuntimeError, match="MCP_DB_WRITE_USERNAME"):
            await db.write("t", "episode_verdicts", "SELECT 1")
    finally:
        await db.close_pool()


async def test_lookup_runs_the_statement_whole_regardless_of_the_cap(settings: Settings) -> None:
    await db.init_pool(settings.model_copy(update={"query_row_limit": 2}))
    try:
        rows = await db.lookup("t", "unifi_events", "SELECT event_id FROM unifi_events")
        assert len(rows) == 40  # every seeded event, not the first two
    finally:
        await db.close_pool()


async def test_lookup_parses_placeholders_even_without_params(db_pool: None) -> None:
    # A literal percent sign has to be doubled — the same rule as read() and write().
    rows = await db.lookup("t", "_metadata", "SELECT format('%%s', 1) AS one")
    assert rows == [{"one": "1"}]


async def test_blocking_read_hands_work_a_dict_row_connection(db_pool: None) -> None:
    rows = await db.blocking_read(
        "t", "knx", lambda conn: conn.execute("SELECT count(*) AS n FROM knx").fetchall()
    )
    assert rows == [{"n": 226}]


async def test_blocking_read_cannot_write(db_pool: None) -> None:
    def write(conn: psycopg.Connection[DictRow]) -> None:
        conn.execute("DELETE FROM knx")

    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        await db.blocking_read("t", "knx", write)
    rows = await db.blocking_read(
        "t", "knx", lambda conn: conn.execute("SELECT count(*) AS n FROM knx").fetchall()
    )
    assert rows == [{"n": 226}]


async def test_blocking_read_before_init_is_a_runtime_error() -> None:
    with pytest.raises(RuntimeError, match="init_pool"):
        await db.blocking_read("t", "knx", lambda _conn: None)


@pytest.mark.parametrize(
    "source", ["knx", "knx_1h", "ga_catalog", "ga_catalog_view", "episodes", "episode_view"]
)
async def test_a_guarded_source_read_without_the_predicate_raises(
    db_pool: None, source: str
) -> None:
    stmt = sql.SQL("SELECT * FROM {source}").format(source=sql.Identifier(source))
    with pytest.raises(RuntimeError, match=f"unguarded_read: {source} "):
        await db.read("t", source, stmt, overflow="truncate")
    with pytest.raises(RuntimeError, match=f"unguarded_read: {source} "):
        await db.lookup("t", source, stmt)


async def test_a_guarded_source_is_read_through_the_predicate(db_pool: None) -> None:
    stmt = sql.SQL("SELECT DISTINCT ga FROM knx WHERE {visible}").format(visible=db.visible("ga"))
    rows = await db.lookup("t", "knx", stmt, (["1/2/3", "18/1/0"],))
    assert {r["ga"] for r in rows} == {"1/2/3", "18/1/0"}


async def test_every_guarded_source_a_statement_names_needs_its_predicate(db_pool: None) -> None:
    one_predicate = sql.SQL(
        "SELECT k.ga FROM knx k JOIN ga_catalog c USING (ga) WHERE {visible}"
    ).format(visible=db.visible("k", "ga"))
    with pytest.raises(RuntimeError, match="unguarded_read: ga_catalog, knx "):
        await db.lookup("t", "knx", one_predicate, (["1/2/3"],))


async def test_a_source_without_group_addresses_is_not_guarded(db_pool: None) -> None:
    assert db.guarded("knx") is True
    assert db.guarded("ems_esp") is False
    rows = await db.lookup("t", "ems_esp", "SELECT count(*) AS n FROM ems_esp")
    assert rows == [{"n": 201}]
