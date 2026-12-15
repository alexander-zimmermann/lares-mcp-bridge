"""Every read that touches a group address, with a list that hides one function.

The policy gateway's stand-in hides the seeded function ``Alarm`` (``14/0/1``
in the living room, ``14/0/2`` alone in the vault); ``9/9/9`` writes
telegrams the catalog does not know. Each of them wrote five telegrams five
hours ago, before the first seeded reading, and the first and the last have
an open episode. A list drops them without a word; a call that names one
answers ``hidden``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
import respx

from lares_mcp_bridge import nats as nats_module
from lares_mcp_bridge import visibility
from lares_mcp_bridge.config import Settings
from lares_mcp_bridge.nats import StateMsg
from lares_mcp_bridge.tools import (
    domain,
    episodes,
    live,
    presence,
    runs,
    sources,
    timeseries,
    verdicts,
)

from .support import HIDDEN_REASON

HIDDEN = {"status": "hidden", "ga": "14/0/1", "reason": HIDDEN_REASON}
UNKNOWN = {"status": "hidden", "ga": "9/9/9", "reason": "the catalog does not know this address"}


def _last_day() -> tuple[str, str]:
    now = datetime.now(UTC)
    return (now - timedelta(days=1)).isoformat(), (now + timedelta(minutes=1)).isoformat()


def _hidden_hour() -> tuple[str, str]:
    """A window only the hidden addresses wrote in."""
    now = datetime.now(UTC)
    return (now - timedelta(hours=6)).isoformat(), (now - timedelta(hours=4)).isoformat()


def _retained(monkeypatch: pytest.MonkeyPatch, values: dict[str, Any]) -> list[str]:
    """NATS holding ``values`` by the subject of their telegram.

    Returns those subjects for every address it was asked for.
    """
    asked: list[str] = []

    async def kv_get(bucket: str, key: str) -> bytes | None:
        subject = f"knx.{key}"
        asked.append(subject)
        if subject not in values:
            return None
        ts = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        return json.dumps({"value": values[subject], "ts": ts}).encode()

    monkeypatch.setattr(nats_module, "kv_get", kv_get)
    return asked


def _bus(monkeypatch: pytest.MonkeyPatch, subjects: list[str]) -> None:
    """A bus on which ``subjects`` each carry one message while a subscription is open."""

    async def subscribe(subject: str, cb: Any) -> Any:
        class Subscription:
            async def unsubscribe(self) -> None:
                return None

        for sent in subjects:
            await cb(StateMsg(subject=sent, data=b'{"value": 1}', ts=datetime.now(UTC)))
        return Subscription()

    class Connection:
        pass

    connection = Connection()
    connection.subscribe = subscribe  # type: ignore[attr-defined]
    monkeypatch.setattr(nats_module, "_nc", connection)


def _episode_id(settings: Settings, subject: str) -> int:
    """The id of the seeded episode on ``subject``, read past the bridge."""
    with psycopg.connect(settings.db_dsn) as conn:
        row = conn.execute("SELECT id FROM episodes WHERE subject = %s", (subject,)).fetchone()
    assert row is not None
    return int(row[0])


# =====================================================================
# get_current_state
# =====================================================================


@pytest.mark.parametrize(("ga", "answer"), [("14/0/1", HIDDEN), ("9/9/9", UNKNOWN)])
async def test_get_current_state_on_a_named_hidden_address(
    db_pool: None, monkeypatch: pytest.MonkeyPatch, ga: str, answer: dict[str, str]
) -> None:
    asked = _retained(monkeypatch, {"knx.14.0.1": True, "knx.9.9.9": True})
    assert await live.get_current_state("knx", ga, stale_after_seconds=600) == answer
    assert asked == []  # NATS is not asked for a hidden address


async def test_get_current_state_reads_a_hidden_address_in_no_spelling(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _retained(monkeypatch, {"knx.14.0.1": True})
    assert await live.get_current_state("knx", "14.0.1", stale_after_seconds=600) == HIDDEN


# =====================================================================
# get_current_knx
# =====================================================================


async def test_get_current_knx_shows_no_hidden_address(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _retained(monkeypatch, {"knx.14.0.1": True, "knx.14.0.2": True, "knx.1.2.3": 21.5})

    room = await live.get_current_knx(room="LivingRoom")
    assert [state["ga"] for state in room["states"]] == ["1/2/3"]
    assert "knx.14.0.1" not in asked

    function = await live.get_current_knx(function="Alarm")
    assert function["count"] == 0
    assert function["states"] == []

    named = await live.get_current_knx(name="Alarm")
    assert named["states"] == []


async def test_get_current_knx_shows_no_hidden_address_without_a_telegram(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The vault's door is writable and has no retained telegram.
    _retained(monkeypatch, {})
    assert (await live.get_current_knx(room="Vault"))["states"] == []
    assert (await live.get_current_knx(name="Door"))["states"] == []


# =====================================================================
# subscribe_nats
# =====================================================================


async def test_subscribe_nats_drops_what_the_catalog_does_not_know(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bus(monkeypatch, ["knx.1.2.3", "knx.1.99.99", "knx.1.2.4"])
    out = await live.subscribe_nats("knx.1.>", duration_seconds=1, max_duration_seconds=30)
    assert [message["subject"] for message in out["messages"]] == ["knx.1.2.3", "knx.1.2.4"]
    assert out["message_count"] == 2


async def test_subscribe_nats_drops_write_commands_on_hidden_addresses(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bus(monkeypatch, ["knx.command.14.0.2", "knx.command.1.2.2", "knx.command.9.9.9"])
    out = await live.subscribe_nats("knx.command.>", duration_seconds=1, max_duration_seconds=30)
    assert [message["subject"] for message in out["messages"]] == ["knx.command.1.2.2"]


async def test_subscribe_nats_with_hidden_traffic_only_is_an_empty_window(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bus(monkeypatch, ["knx.14.0.1", "knx.14.0.2"])
    out = await live.subscribe_nats("knx.14.>", duration_seconds=1, max_duration_seconds=30)
    assert out["messages"] == []
    assert out["message_count"] == 0


@pytest.mark.parametrize(
    ("subject", "answer"),
    [("knx.14.0.1", HIDDEN), ("knx.9.9.9", UNKNOWN), ("knx.command.14.0.1", HIDDEN)],
)
async def test_subscribe_nats_on_a_named_hidden_address(
    db_pool: None, monkeypatch: pytest.MonkeyPatch, subject: str, answer: dict[str, str]
) -> None:
    _bus(monkeypatch, [subject])
    out = await live.subscribe_nats(subject, duration_seconds=1, max_duration_seconds=30)
    assert out == answer


async def test_subscribe_nats_leaves_the_other_streams_alone(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _bus(monkeypatch, ["ems-esp.boiler_data"])
    out = await live.subscribe_nats("ems-esp.boiler_data", 1, max_duration_seconds=30)
    assert out["message_count"] == 1


# =====================================================================
# query_timeseries
# =====================================================================


@pytest.mark.parametrize(
    ("table", "column", "aggregation"),
    [("knx", "value", "count"), ("knx_1h", "sample_count", "sum")],
)
async def test_query_timeseries_aggregates_visible_addresses_only(
    db_pool: None, table: str, column: str, aggregation: Any
) -> None:
    out = await timeseries.query_timeseries(
        table, [column], *_last_day(), aggregation=aggregation, bucket="1 day"
    )
    # The 201 seeded readings; the 15 telegrams of the hidden addresses are not among them.
    assert sum(row[f"{column}_{aggregation}"] for row in out["rows"]) == 201


@pytest.mark.parametrize(("ga", "answer"), [("14/0/1", HIDDEN), ("9/9/9", UNKNOWN)])
async def test_query_timeseries_on_a_named_hidden_address(
    db_pool: None, ga: str, answer: dict[str, str]
) -> None:
    out = await timeseries.query_timeseries(
        "knx", ["value"], *_last_day(), aggregation="count", filters={"ga": ga}
    )
    assert out == answer


# =====================================================================
# query_knx_events, and the functions it knows
# =====================================================================


async def test_query_knx_events_lists_no_hidden_telegram(db_pool: None) -> None:
    out = await domain.query_knx_events(*_hidden_hour())
    assert out["rows"] == []
    assert out["truncated"] is False

    out = await domain.query_knx_events(*_last_day(), room="LivingRoom", limit=5000)
    assert {row["ga"] for row in out["rows"]} == {"1/2/3", "1/2/4"}


@pytest.mark.parametrize(("ga", "answer"), [("14/0/1", HIDDEN), ("9/9/9", UNKNOWN)])
async def test_query_knx_events_on_a_named_hidden_address(
    db_pool: None, ga: str, answer: dict[str, str]
) -> None:
    assert await domain.query_knx_events(*_last_day(), ga=ga) == answer


async def test_a_function_with_hidden_addresses_only_is_unknown(db_pool: None) -> None:
    with pytest.raises(ValueError, match="unknown_functions") as refused:
        await domain.query_knx_events(*_last_day(), functions=["Alarm"])
    assert "Lighting" in str(refused.value)
    assert "Alarm" not in str(refused.value).split("valid:")[1]


# =====================================================================
# query_room_climate, and the rooms it knows
# =====================================================================


async def test_query_room_climate_averages_visible_addresses_only(db_pool: None) -> None:
    out = await domain.query_room_climate("LivingRoom", *_last_day(), bucket="1 day")
    assert {row["ga_name"] for row in out["rows"]} == {
        "Sensors.GF.LivingRoom.Temperature",
        "Sensors.GF.LivingRoom.Humidity",
    }


async def test_a_room_with_hidden_addresses_only_is_unknown(db_pool: None) -> None:
    with pytest.raises(ValueError, match="unknown_room") as refused:
        await domain.query_room_climate("Vault", *_last_day())
    assert "LivingRoom" in str(refused.value)
    assert "Vault" not in str(refused.value).split("valid:")[1]


# =====================================================================
# correlate_events
# =====================================================================


async def test_correlate_events_reads_visible_addresses_only(db_pool: None) -> None:
    # Five minutes of telegrams from the hidden addresses alone: without them, no sample.
    out = await domain.correlate_events(
        {"table": "knx", "column": "value"},
        {"table": "knx", "column": "value"},
        *_hidden_hour(),
        window="2 minutes",
        bucket="1 minute",
    )
    assert out["top"] == []
    assert out["best"] is None


async def test_a_source_created_while_the_bridge_runs_is_filtered_too(
    db_pool: None, settings: Settings
) -> None:
    with psycopg.connect(settings.db_dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE knx_late (time TIMESTAMPTZ NOT NULL, ga TEXT, value FLOAT8)")
        conn.execute("SELECT create_hypertable('knx_late', by_range('time'))")
        conn.execute("INSERT INTO knx_late VALUES (now(), '1/2/3', 1), (now(), '14/0/1', 1)")
    try:
        sources.invalidate_cache()
        out = await timeseries.query_timeseries(
            "knx_late", ["value"], *_last_day(), aggregation="count", bucket="1 day"
        )
        assert sum(row["value_count"] for row in out["rows"]) == 1
    finally:
        with psycopg.connect(settings.db_dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE knx_late")


# =====================================================================
# list_data_sources, get_schema
# =====================================================================


async def test_a_range_ends_with_the_newest_visible_value_of_an_earlier_chunk(
    db_pool: None, settings: Settings
) -> None:
    """The newest chunk holds a hidden telegram only; the visible reading is a month old."""
    with psycopg.connect(settings.db_dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE knx_late (time TIMESTAMPTZ NOT NULL, ga TEXT, value FLOAT8)")
        conn.execute("SELECT create_hypertable('knx_late', by_range('time'))")
        conn.execute(
            "INSERT INTO knx_late VALUES"
            " ('2026-10-01T12:00:00Z', '1/2/3', 1), ('2026-11-01T12:00:00Z', '14/0/1', 1)"
        )
    try:
        sources.invalidate_cache()
        by_name = {s["name"]: s for s in await sources.list_data_sources()}
        assert by_name["knx_late"]["time_range"]["max"] == "2026-10-01T12:00:00+00:00"
    finally:
        with psycopg.connect(settings.db_dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE knx_late")


async def test_the_data_sources_answer_with_the_filter_on(db_pool: None) -> None:
    by_name = {s["name"]: s for s in await sources.list_data_sources()}
    assert by_name["knx"]["time_range"]["max"] is not None
    schema = await sources.get_schema("knx")
    assert {entry["key"] for entry in schema["jsonb_top_keys"]["raw"]} == {"value", "unit"}


# =====================================================================
# list_episodes, get_episode
# =====================================================================


async def test_list_episodes_shows_no_episode_on_a_hidden_address(db_pool: None) -> None:
    listed = await episodes.list_episodes(days=365)
    subjects = {episode["subject"] for episode in listed["episodes"]}
    assert not subjects & {"14/0/1", "9/9/9"}
    # An episode whose subject names no address has nothing to hide.
    assert "ems boiler" in subjects
    assert listed["row_count"] == len(listed["episodes"])


async def test_an_episode_on_a_room_stays_when_the_address_that_locates_it_is_hidden(
    db_pool: None, policy_gateway: respx.MockRouter
) -> None:
    """The seeded room fault names `1/2/0` only to say which room it is in."""
    policy_gateway["hidden"].respond(json={"result": {"1/2/0": "a room's own sensor"}})
    await visibility.refresh()
    listed = await episodes.list_episodes(fault="fbh_cold", days=365)
    assert [episode["subject"] for episode in listed["episodes"]] == ["eg-buero"]


async def test_list_episodes_finds_no_hidden_episode_by_its_id(
    db_pool: None, settings: Settings
) -> None:
    listed = await episodes.list_episodes(episode_id=_episode_id(settings, "14/0/1"))
    assert listed["episodes"] == []
    assert listed["truncated"] is False


@pytest.mark.parametrize(("subject", "answer"), [("14/0/1", HIDDEN), ("9/9/9", UNKNOWN)])
async def test_get_episode_on_a_hidden_address(
    db_pool: None, settings: Settings, subject: str, answer: dict[str, str]
) -> None:
    assert await episodes.get_episode(episode_id=_episode_id(settings, subject)) == answer


async def test_get_episode_names_no_hidden_channel_beside_it(
    db_pool: None, settings: Settings
) -> None:
    bundle = await episodes.get_episode(episode_id=_episode_id(settings, "knx [1/2/3]"))
    assert bundle["episode"]["room"] == "LivingRoom"
    assert "visible" not in bundle["episode"]
    beside = {sibling["name"] for sibling in bundle["siblings"]}
    assert "Sensors.GF.LivingRoom.Humidity" in beside
    assert "Alarm.GF.LivingRoom.Window" not in beside


# =====================================================================
# set_verdict
# =====================================================================


@pytest.mark.parametrize(("subject", "answer"), [("14/0/1", HIDDEN), ("9/9/9", UNKNOWN)])
async def test_set_verdict_on_a_hidden_episode_writes_nothing(
    clean_verdicts: None, settings: Settings, subject: str, answer: dict[str, str]
) -> None:
    episode_id = _episode_id(settings, subject)
    out = await verdicts.set_verdict(
        enduser_id=None, target="episode", verdict="real", episode_id=episode_id
    )
    assert out == answer
    with psycopg.connect(settings.db_dsn) as conn:
        written = conn.execute(
            "SELECT count(*) FROM episode_verdicts WHERE episode_id = %s", (episode_id,)
        ).fetchone()
    assert written == (0,)


# =====================================================================
# list_runs, set_verdict on a run
# =====================================================================


def _run_id(settings: Settings, episode_subject: str) -> int:
    """The id of the seeded run on the episode on ``episode_subject``, read past the bridge."""
    key = f"{_episode_id(settings, episode_subject)}:appeared"
    with psycopg.connect(settings.db_dsn) as conn:
        row = conn.execute("SELECT id FROM agent_runs WHERE subject_key = %s", (key,)).fetchone()
    assert row is not None
    return int(row[0])


async def test_list_runs_shows_no_run_on_a_hidden_episode(
    db_pool: None, settings: Settings
) -> None:
    hidden_run = _run_id(settings, "14/0/1")
    listed = await runs.list_runs(enduser_id=None, use_case="explain-episode", days=30)
    assert listed["row_count"] == 2  # the two explanations of the visible episode
    assert hidden_run not in {run["run_id"] for run in listed["runs"]}

    named = await runs.list_runs(enduser_id="kim", run_id=hidden_run)
    assert named["runs"] == []


async def test_a_run_on_a_hidden_episode_takes_no_verdict(
    clean_verdicts: None, settings: Settings
) -> None:
    with pytest.raises(ValueError, match="unknown_run"):
        await verdicts.set_verdict(
            enduser_id=None, target="run", verdict="useless", run_id=_run_id(settings, "14/0/1")
        )
    with pytest.raises(ValueError, match="no_run_on_subject"):
        await verdicts.set_verdict(
            enduser_id=None,
            target="run",
            verdict="useless",
            subject_kind="episode",
            subject_key=str(_episode_id(settings, "14/0/1")),
        )


# =====================================================================
# query_presence
# =====================================================================


async def test_query_presence_knows_no_person_whose_presence_is_hidden(
    db_pool: None, policy_gateway: respx.MockRouter
) -> None:
    hidden = {"18/2/0": "not this person", "18/3/0": "nor this one"}
    policy_gateway["hidden"].respond(json={"result": hidden})
    await visibility.refresh()

    out = await presence.query_presence("2026-09-01T06:00:00Z", "2026-09-01T18:00:00Z")
    assert set(out["persons"]) == {"Anna", "Dora"}  # Ben is hidden
    assert out["silent"] == []  # so is Cleo, who never wrote
