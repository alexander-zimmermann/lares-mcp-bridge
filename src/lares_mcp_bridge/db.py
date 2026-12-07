"""TimescaleDB access: the two pools, and the bounded read every query tool goes through.

Two pools, not one: the read pool carries the SELECT-only role every query
tool uses, the write pool carries a role whose whole privilege is the
verdict table. Keeping them apart is what still makes the server read-only
for everything but that one table — the separation is in the grants, not
just in which function happens to call which pool.

Two reads: ``read()`` is the bounded one every data tool goes through — it
appends the LIMIT, fetches one row past it, and either refuses the result or
truncates and flags it, as the tool decides. ``lookup()`` is for the small
reads that must come back whole (catalog, validation lists, one row by key)
and runs its statement verbatim. Neither hands the tool a connection, a
metric label or the +1 trick. Statements are always placeholder-parsed, so a
literal ``%`` is written ``%%``.

``blocking_read()`` is the one door that does hand out a connection: library
code that reads through a synchronous psycopg connection (the engine's
back-test) gets one of its own on the read role, in a worker thread, with
the transaction opened READ ONLY.

The caps a tool's own arguments get clamped to live here too, beside the row
limit they belong with: ``window_days()`` for the day window every list tool
takes, ``row_cap()`` for a row limit a tool cuts a list to itself.

Both reads guard the sources that carry a group address: every table and
view with a ``ga`` column, plus the episodes, whose address sits in the
subject. A statement that names one of them carries ``visible()`` once per
source it names, or the read raises, so a forgotten filter is a failure and
not a leak. ``blocking_read()`` cannot be guarded: the statements are the
library's, and its caller holds the library to the visible addresses itself.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, LiteralString
from zoneinfo import ZoneInfo

import psycopg
from opentelemetry.instrumentation.utils import suppress_instrumentation
from psycopg import sql
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

from . import metrics as metrics_module
from .config import Settings
from .logging_setup import get_logger

log = get_logger(__name__)

# The pool is generic in the row type; we lock it to DictRow so cursor reads
# return dicts everywhere — both at runtime (via row_factory=dict_row in
# kwargs) and for static analysis (via the type parameter).
_Pool = AsyncConnectionPool[psycopg.AsyncConnection[DictRow]]
_pool: _Pool | None = None
_write_pool: _Pool | None = None
_row_limit: int = 0
_zone: ZoneInfo = ZoneInfo("UTC")
# The read role's DSN, for the connections blocking_read() opens beside the pool.
_read_dsn: str | None = None

# The write pool serves one tool called by one person at a time; two
# connections is already generous.
_WRITE_POOL_MAX = 2

Statement = LiteralString | sql.SQL | sql.Composed

# The sources with a `ga` column: read when the pool opens, and with every source listing
_SOURCES_WITH_GA_SQL = """
SELECT DISTINCT table_name FROM information_schema.columns
WHERE column_name = 'ga' AND NOT starts_with(table_schema, '_timescaledb')
"""
# An episode's group address sits in its subject, not in a column named `ga`
_EPISODE_SOURCES = frozenset({"episodes", "episode_view"})
_guarded: frozenset[str] = frozenset()
_guarded_names: re.Pattern[str] | None = None
# What visible() ends in, and what the guard counts
_VISIBLE_MARK: LiteralString = "/* visible */"

# What happens when a result would exceed its limit: aggregation tools refuse
# (a sum over a partial result is silently wrong), event-log tools keep the
# first ``limit`` rows and say so (newest-first stays meaningful).
Overflow = Literal["error", "truncate"]


# Five years is past every retention policy in the database; a wider window
# is a typo, not a question.
_MAX_WINDOW_DAYS = 365 * 5


def window_days(days: int) -> int:
    """Validate a day window and clamp it to the widest one worth asking for."""
    if days <= 0:
        raise ValueError(f"invalid_days: {days}")
    return min(days, _MAX_WINDOW_DAYS)


def row_cap(limit: int | None) -> int:
    """Validate a caller's row limit and clamp it to the configured row limit."""
    if limit is not None and limit <= 0:
        raise ValueError(f"invalid_limit: {limit}")
    return _row_limit if limit is None else min(limit, _row_limit)


@dataclass(frozen=True)
class Result:
    """Rows of one bounded read, datetimes already isoformat, plus the cap that shaped them."""

    rows: list[dict[str, Any]]
    limit: int
    truncated: bool


async def _open_pool(dsn: str, min_size: int, max_size: int) -> _Pool:
    pool: _Pool = AsyncConnectionPool(
        conninfo=dsn,
        min_size=min_size,
        max_size=max_size,
        kwargs={"autocommit": True, "row_factory": dict_row},
        open=False,
    )
    await pool.open(wait=True, timeout=10.0)
    return pool


async def init_pool(settings: Settings) -> _Pool:
    """Open the module-level read pool and take the row cap and zone. Idempotent once open."""
    global _pool, _row_limit, _zone, _read_dsn
    if _pool is not None:
        return _pool
    _zone = ZoneInfo(settings.timezone)
    _pool = await _open_pool(settings.db_dsn, settings.db_pool_min, settings.db_pool_max)
    _row_limit = settings.query_row_limit
    _read_dsn = settings.db_dsn
    await load_guarded_sources()
    log.info(
        "db_pool_ready",
        host=settings.db_host,
        database=settings.db_name,
        user=settings.db_username,
        pool_min=settings.db_pool_min,
        pool_max=settings.db_pool_max,
        row_limit=_row_limit,
        timezone=_zone.key,
        guarded_sources=sorted(_guarded),
    )
    return _pool


async def load_guarded_sources() -> None:
    """Read which sources carry a group address.

    Again with every listing of the data sources, so a table created while
    the bridge runs is guarded before a tool can name it.
    """
    global _guarded, _guarded_names
    rows = await _execute(_require_pool(), "visibility", "_metadata", _SOURCES_WITH_GA_SQL, ())
    _guarded = _EPISODE_SOURCES | {row["table_name"] for row in rows}
    names = "|".join(re.escape(name) for name in sorted(_guarded))
    _guarded_names = re.compile(rf"(?<!\w)(?:{names})(?!\w)")


def guarded(source: str) -> bool:
    """Whether ``source`` is one a statement reads only through ``visible()``."""
    return source in _guarded


def visible(*column: str) -> sql.Composed:
    """The predicate a guarded source is read through: ``column`` holds a visible address.

    ``column`` is the address column, qualified where the statement needs it
    (``visible("k", "ga")``). The predicate binds one parameter in its place,
    the list of visible addresses.
    """
    return sql.SQL("{column} = ANY(%s) " + _VISIBLE_MARK).format(column=sql.Identifier(*column))


def _guard(stmt: Statement) -> None:
    """Refuse a statement that names more guarded sources than it carries predicates."""
    if _guarded_names is None:
        raise RuntimeError("DB pool not initialised — call init_pool() first")
    text = stmt if isinstance(stmt, str) else stmt.as_string()
    named = _guarded_names.findall(text)
    if len(named) > text.count(_VISIBLE_MARK):
        raise RuntimeError(
            f"unguarded_read: {', '.join(sorted(set(named)))} read without"
            " db.visible() on every one of them"
        )


async def init_write_pool(settings: Settings) -> _Pool | None:
    """Open the write pool when write credentials are configured.

    Without them the server runs read-only and this is a no-op — a missing
    credential must never keep the query tools from serving.
    """
    global _write_pool
    if _write_pool is not None:
        return _write_pool
    if not settings.db_write_enabled:
        log.info("db_write_pool_disabled", reason="no write credentials configured")
        return None
    _write_pool = await _open_pool(settings.db_write_dsn, 0, _WRITE_POOL_MAX)
    log.info(
        "db_write_pool_ready",
        host=settings.db_host,
        database=settings.db_name,
        user=settings.db_write_username,
    )
    return _write_pool


async def close_pool() -> None:
    """Close and drop both module-level pools (no-op when already closed)."""
    global _pool, _write_pool, _read_dsn
    _read_dsn = None
    if _pool is not None:
        await _pool.close()
        _pool = None
    if _write_pool is not None:
        await _write_pool.close()
        _write_pool = None


def _require_pool() -> _Pool:
    if _pool is None:
        raise RuntimeError("DB pool not initialised — call init_pool() first")
    return _pool


def _require_write_pool() -> _Pool:
    if _write_pool is None:
        raise RuntimeError(
            "no write credentials configured — set MCP_DB_WRITE_USERNAME /"
            " MCP_DB_WRITE_PASSWORD (or the *_FILE variants) to record verdicts"
        )
    return _write_pool


async def healthcheck() -> bool:
    """Round-trip ``SELECT 1``; False (never an exception) when the DB is unreachable."""
    try:
        # The readiness probe runs every 10 s and is no bridge call: no trace.
        with suppress_instrumentation():
            async with _require_pool().connection() as conn:
                await conn.execute("SELECT 1")
        return True
    except Exception as exc:
        log.warning("db_healthcheck_failed", error=str(exc))
        return False


def zone() -> str:
    """The configured zone's IANA name, to bind as ``time_bucket``'s timezone."""
    return _zone.key


def _serialize(row: dict[str, Any], zone: ZoneInfo | None = None) -> dict[str, Any]:
    return {
        k: ((v.astimezone(zone) if zone else v).isoformat() if isinstance(v, datetime) else v)
        for k, v in row.items()
    }


@contextmanager
def _measured(tool: str, table_used: str) -> Iterator[None]:
    """Count one query of ``tool`` on ``table_used`` and time it."""
    m = metrics_module.get()
    m.db_queries.labels(tool=tool, table_used=table_used).inc()
    with m.db_query_duration.labels(tool=tool).time():
        yield


async def _execute(
    pool: _Pool,
    tool: str,
    table_used: str,
    stmt: Statement,
    params: Sequence[Any],
    zone: ZoneInfo | None = None,
) -> list[dict[str, Any]]:
    with _measured(tool, table_used):
        async with pool.connection() as conn:
            rows = await (await conn.execute(stmt, params)).fetchall()
    return [_serialize(r, zone) for r in rows]


async def read(
    tool: str,
    table_used: str,
    stmt: Statement,
    params: Sequence[Any] = (),
    *,
    overflow: Overflow,
    limit: int | None = None,
    hint: str = "",
    local: bool = False,
) -> Result:
    """Run ``stmt`` on the read pool, bounded to ``limit`` rows.

    ``stmt`` is a complete SELECT without a trailing LIMIT; the effective limit
    is ``limit`` capped at the configured row limit, or the row limit itself when
    ``limit`` is None. The caller names what an overflow means: ``"error"``
    raises ``row_limit_exceeded`` with ``hint`` appended, ``"truncate"`` returns
    the first ``limit`` rows with ``truncated`` set. A non-positive ``limit`` is
    ``invalid_limit``. ``local`` renders datetimes in the configured zone.
    """
    pool = _require_pool()
    _guard(stmt)
    effective = row_cap(limit)

    bounded = sql.SQL("{stmt} LIMIT %s").format(
        stmt=sql.SQL(stmt) if isinstance(stmt, str) else stmt
    )
    rows = await _execute(
        pool, tool, table_used, bounded, [*params, effective + 1], _zone if local else None
    )

    truncated = len(rows) > effective
    if truncated and overflow == "error":
        detail = f"; {hint}" if hint else ""
        raise ValueError(f"row_limit_exceeded: result would exceed {effective} rows{detail}")
    return Result(rows=rows[:effective], limit=effective, truncated=truncated)


async def lookup(
    tool: str, table_used: str, stmt: Statement, params: Sequence[Any] = ()
) -> list[dict[str, Any]]:
    """Run ``stmt`` verbatim on the read pool and return every row, serialized.

    For reads whose completeness is the point — a truncated column list or
    room list would be a wrong answer, not a shorter one. Any bound belongs
    in the statement itself.
    """
    pool = _require_pool()
    _guard(stmt)
    return await _execute(pool, tool, table_used, stmt, params)


async def catalog_addresses() -> frozenset[str]:
    """Every group address the catalog knows.

    The one read past the guard: the visible addresses ``visible()`` binds
    are built from it.
    """
    rows = await _execute(
        _require_pool(), "visibility", "ga_catalog", "SELECT ga FROM ga_catalog", ()
    )
    return frozenset(row["ga"] for row in rows)


async def blocking_read[T](
    tool: str, table_used: str, work: Callable[[psycopg.Connection[DictRow]], T]
) -> T:
    """Run ``work`` on a synchronous read connection of its own, in a worker thread.

    The connection carries the read role and opens its transaction READ ONLY,
    so whatever ``work`` runs cannot write; it is closed when ``work`` returns.
    Counted as one query of ``tool`` on ``table_used``, however many
    statements ``work`` runs. ``asyncio.to_thread`` copies the context into
    the thread, so the queries are traced under the call that made them.
    """
    if _read_dsn is None:
        raise RuntimeError("DB pool not initialised — call init_pool() first")
    dsn = _read_dsn

    def run() -> T:
        with psycopg.connect(dsn, row_factory=dict_row) as conn:
            conn.read_only = True
            return work(conn)

    with _measured(tool, table_used):
        return await asyncio.to_thread(run)


async def write(
    tool: str, table_used: str, stmt: Statement, params: Sequence[Any] = ()
) -> list[dict[str, Any]]:
    """Run ``stmt`` on the write pool and return its ``RETURNING`` rows, serialized."""
    return await _execute(_require_write_pool(), tool, table_used, stmt, params)
