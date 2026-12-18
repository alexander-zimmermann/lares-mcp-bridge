"""Domain tools — high-level queries that hide table layout / joins."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from psycopg import sql

from .. import db, visibility
from ..interval import Interval
from . import sources

# The hint an aggregation tool attaches when it refuses an over-cap result.
_AGGREGATE_HINT = "widen the bucket or shorten the time range"

# =====================================================================
# query_energy_flow
# =====================================================================

# An hour's mean watts are its Wh; each inverter and meter adds its own share.
_ENERGY_FLOW_SQL = sql.SQL(
    """
    WITH pf AS (
        SELECT bucket,
               sum(pv_production_avg)                    AS pv_production,
               sum(grid_power_avg)                       AS grid_power,
               sum(consumer_total_avg)                   AS consumer_total,
               sum(battery_charge_avg)                   AS battery_charge,
               sum(consumer_used_battery_production_avg) AS consumer_used_battery_production
        FROM solaredge_powerflow_1h
        WHERE bucket BETWEEN %s AND %s
        GROUP BY bucket
    ),
    m AS (
        SELECT bucket, sum(power_total_avg) AS evcharger
        FROM warp_meter_1h
        WHERE bucket BETWEEN %s AND %s
        GROUP BY bucket
    )
    SELECT
        time_bucket(%s, bucket, %s::text)            AS bucket,
        sum(pv_production) / 1000                    AS pv_production_kwh,
        sum(grid_power) / 1000                       AS grid_power_kwh,
        sum(consumer_total) / 1000                   AS consumer_total_kwh,
        sum(battery_charge) / 1000                   AS battery_charge_kwh,
        sum(consumer_used_battery_production) / 1000 AS consumer_used_battery_production_kwh,
        sum(evcharger) / 1000                        AS evcharger_kwh
    FROM pf FULL OUTER JOIN m USING (bucket)
    GROUP BY 1
    ORDER BY 1
    """
)


async def query_energy_flow(
    from_ts: str | datetime,
    to_ts: str | datetime,
    bucket: str = "1 hour",
) -> dict[str, Any]:
    """Energy per bucket in kWh: PV / grid / consumer / battery / wallbox.

    Pulls from the hourly continuous aggregates ``solaredge_powerflow_1h`` and
    ``warp_meter_1h`` (the only source of wallbox power), sums both inverters
    and all wallbox meters per hour, and adds the hours up into ``bucket``. An
    hour missing from the aggregates counts as no energy.
    """
    width = Interval.parse(bucket)
    if not width.whole_hours:
        raise ValueError(
            f"invalid_bucket: {bucket!r} — energy_flow adds up 1h CAGGs, need whole hours"
        )

    result = await db.read(
        "query_energy_flow",
        "solaredge_powerflow_1h",
        _ENERGY_FLOW_SQL,
        (from_ts, to_ts, from_ts, to_ts, str(width), db.zone()),
        overflow="error",
        hint=_AGGREGATE_HINT,
        local=True,
    )
    return {
        "bucket": str(width),
        "from_ts": str(from_ts),
        "to_ts": str(to_ts),
        "row_count": len(result.rows),
        "rows": result.rows,
    }


# =====================================================================
# query_heating_cycles
# =====================================================================

_HEATING_CYCLES_SQL = sql.SQL(
    """
    WITH samples AS (
        SELECT time,
               curburnpow,
               (curburnpow > 0)::int AS on_state,
               LAG((curburnpow > 0)::int) OVER (ORDER BY time) AS prev_state
        FROM ems_esp
        WHERE topic = 'boiler_data'
          AND time BETWEEN %s AND %s
    ),
    transitions AS (
        SELECT *,
               CASE WHEN on_state IS DISTINCT FROM prev_state THEN 1 ELSE 0 END AS is_change
        FROM samples
    ),
    cycles AS (
        SELECT *, SUM(is_change) OVER (ORDER BY time) AS cycle_id
        FROM transitions
    ),
    aggregated AS (
        SELECT
            cycle_id,
            MIN(time)                               AS start_ts,
            MAX(time)                               AS end_ts,
            EXTRACT(EPOCH FROM (MAX(time) - MIN(time)))::float AS duration_seconds,
            MAX(curburnpow)::float                  AS peak_modulation_pct,
            AVG(curburnpow)::float                  AS avg_modulation_pct
        FROM cycles
        WHERE on_state = 1
        GROUP BY cycle_id
    )
    SELECT start_ts, end_ts, duration_seconds, peak_modulation_pct, avg_modulation_pct
    FROM aggregated
    WHERE duration_seconds >= %s
    ORDER BY start_ts
    """
)


async def query_heating_cycles(
    from_ts: str | datetime,
    to_ts: str | datetime,
    min_duration_seconds: int = 60,
) -> dict[str, Any]:
    """Detect ON/OFF burner cycles from raw ``ems_esp`` boiler telemetry.

    A cycle is a contiguous run with ``curburnpow > 0``; transitions are
    detected via ``LAG`` window. Returns one row per cycle with start, end,
    duration, and the peak and average burner modulation in percent
    (``curburnpow``). Cycles shorter than ``min_duration_seconds`` are
    filtered (defaults to 60 s).
    """
    if min_duration_seconds < 0:
        raise ValueError(f"invalid_min_duration_seconds: {min_duration_seconds}")

    result = await db.read(
        "query_heating_cycles",
        "ems_esp",
        _HEATING_CYCLES_SQL,
        (from_ts, to_ts, min_duration_seconds),
        overflow="error",
        hint="shorten the time range or raise min_duration_seconds",
    )
    total_runtime = sum(float(r["duration_seconds"]) for r in result.rows)
    return {
        "from_ts": str(from_ts),
        "to_ts": str(to_ts),
        "min_duration_seconds": min_duration_seconds,
        "cycle_count": len(result.rows),
        "total_runtime_seconds": total_runtime,
        "cycles": result.rows,
    }


# =====================================================================
# query_room_climate
# =====================================================================

# The rooms and functions a caller may name: those with a visible address.
_DISTINCT_ROOMS_SQL = sql.SQL(
    "SELECT DISTINCT room FROM ga_catalog WHERE room IS NOT NULL AND {visible} ORDER BY room"
).format(visible=db.visible("ga"))
_DISTINCT_FUNCTIONS_SQL = sql.SQL(
    "SELECT DISTINCT function FROM ga_catalog"
    " WHERE function IS NOT NULL AND {visible} ORDER BY function"
).format(visible=db.visible("ga"))


async def _known_rooms() -> list[str]:
    known = await db.lookup(
        "query_room_climate", "ga_catalog", _DISTINCT_ROOMS_SQL, (visibility.visible_addresses(),)
    )
    return [r["room"] for r in known]


async def _known_functions() -> list[str]:
    known = await db.lookup(
        "query_knx_events", "ga_catalog", _DISTINCT_FUNCTIONS_SQL, (visibility.visible_addresses(),)
    )
    return [r["function"] for r in known]


async def query_room_climate(
    room: str,
    from_ts: str | datetime,
    to_ts: str | datetime,
    bucket: str = "1 hour",
    functions: list[str] | None = None,
) -> dict[str, Any]:
    """Bucketed average reading per GA name within a room.

    ``room`` is validated against the distinct values in ``ga_catalog`` so
    unknown rooms produce a precise error the LLM can self-correct against.

    Optional ``functions`` narrows the result to GAs whose ETS function name
    is in the given list (e.g. climate-style names the LLM picks from
    ``query_knx_events`` / ``get_schema``). When omitted, all GAs in the room
    are aggregated — the project's function vocabulary is not assumed.
    """
    width = Interval.parse(bucket)

    valid_rooms = await _known_rooms()
    if room not in valid_rooms:
        raise ValueError(f"unknown_room: {room!r}; valid: {valid_rooms}")

    where_parts: list[sql.Composable] = [
        sql.SQL("room = %s"),
        sql.SQL("time BETWEEN %s AND %s"),
        db.visible("ga"),
    ]
    params: list[Any] = [
        str(width),
        db.zone(),
        room,
        from_ts,
        to_ts,
        visibility.visible_addresses(),
    ]
    if functions:
        where_parts.append(sql.SQL("function = ANY(%s)"))
        params.append(list(functions))

    stmt = sql.SQL(
        """
        SELECT
            time_bucket(%s, time, %s::text) AS bucket,
            ga_name,
            AVG(value)::float     AS value_avg
        FROM ga_catalog_view
        WHERE {where}
        GROUP BY bucket, ga_name
        ORDER BY bucket, ga_name
        """
    ).format(where=sql.SQL(" AND ").join(where_parts))
    result = await db.read(
        "query_room_climate",
        "ga_catalog_view",
        stmt,
        params,
        overflow="error",
        hint=_AGGREGATE_HINT,
        local=True,
    )
    return {
        "room": room,
        "bucket": str(width),
        "from_ts": str(from_ts),
        "to_ts": str(to_ts),
        "functions": functions,
        "row_count": len(result.rows),
        "rows": result.rows,
    }


# =====================================================================
# query_knx_events
# =====================================================================


async def query_knx_events(
    from_ts: str | datetime,
    to_ts: str | datetime,
    room: str | None = None,
    ga: str | None = None,
    name: str | None = None,
    functions: list[str] | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    """Raw event log against ``ga_catalog_view``.

    Predicates (all optional, AND-combined):

    * ``room``      — exact match against ``ga_catalog.room``
    * ``ga``        — exact GA match (``"4/2/161"``)
    * ``name``      — substring match against ``ga_name`` via ``ILIKE``;
                      pass partial words like ``"Beleuchtung"``
    * ``functions`` — list of ETS function names to include (e.g.
                      ``["Beleuchtung", "Schalten"]``); validated against
                      the catalog so invalid names produce a precise error

    Default ``limit`` is 200 (typical "what happened recently" window),
    capped at the server's row limit. When more rows match, the newest
    ``limit`` rows are returned with ``truncated: true`` — the newest-first
    ordering keeps a truncated event log meaningful (unlike the aggregation
    tools, which error instead of computing on partial data).

    Hidden addresses are not in the log; a ``ga`` that names one answers with
    the ``hidden`` status.
    """
    if ga is not None and not visibility.visible(ga):
        return visibility.hidden_answer("query_knx_events", ga)
    if functions:
        valid_functions = await _known_functions()
        unknown = sorted(set(functions) - set(valid_functions))
        if unknown:
            raise ValueError(f"unknown_functions: {unknown}; valid: {valid_functions}")

    where_parts: list[sql.Composable] = [sql.SQL("time BETWEEN %s AND %s"), db.visible("ga")]
    params: list[Any] = [from_ts, to_ts, visibility.visible_addresses()]
    if room is not None:
        where_parts.append(sql.SQL("room = %s"))
        params.append(room)
    if ga is not None:
        where_parts.append(sql.SQL("ga = %s"))
        params.append(ga)
    if name is not None:
        where_parts.append(sql.SQL("ga_name ILIKE %s"))
        params.append(f"%{name}%")
    if functions:
        where_parts.append(sql.SQL("function = ANY(%s)"))
        params.append(list(functions))

    stmt = sql.SQL(
        """
        SELECT time, ga, ga_name, room, function, dpt, value
        FROM ga_catalog_view
        WHERE {where}
        ORDER BY time DESC
        """
    ).format(where=sql.SQL(" AND ").join(where_parts))
    result = await db.read(
        "query_knx_events", "ga_catalog_view", stmt, params, limit=limit, overflow="truncate"
    )
    return {
        "from_ts": str(from_ts),
        "to_ts": str(to_ts),
        "filters": {"room": room, "ga": ga, "name": name, "functions": functions},
        "limit": result.limit,
        "row_count": len(result.rows),
        "truncated": result.truncated,
        "rows": result.rows,
    }


# =====================================================================
# query_unifi_events
# =====================================================================


async def query_unifi_events(
    from_ts: str | datetime,
    to_ts: str | datetime,
    camera: str | None = None,
    detection_type: str | None = None,
    event_type: str | None = None,
    min_score: int | None = None,
    event_id: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Recent UniFi Protect Alarm Manager events for security review.

    Each row is one trigger that the redpanda-connect pipeline ``unifi_webhook``
    publishes on ``unifi.events.<camera>.<detection_type>`` or ``unifi.geofence.trigger``.

    Predicates (all optional, AND-combined):

    * ``camera``         — exact camera name (e.g. ``"fassade"``, ``"eingang"``,
                           ``"terrasse_wohnzimmer"``, ``"terrasse_esszimmer"``)
    * ``detection_type`` — trigger ``key`` (e.g. ``"person"``, ``"motion"``,
                           ``"face_known"``, ``"vehicle"``,
                           ``"license_plate_known"``, ``"audio_alarm_siren"``)
    * ``event_type``     — UniFi-internal source type
                           (``"smartDetectZone"`` / ``"smartDetectLine"`` /
                           ``"motion"``)
    * ``min_score``      — confidence floor 0..100; UniFi smart-detect score
                           lives in ``sourceEvent.score``
    * ``event_id``       — exact UUID; use to look up details for one alarm

    Default ``limit`` is 20, capped at the server's row limit. When more
    rows match, the newest ``limit`` rows are returned with ``truncated: true``.
    """
    if min_score is not None and not 0 <= min_score <= 100:
        raise ValueError(f"invalid_min_score: {min_score}; must be 0..100")

    where_parts: list[sql.Composable] = [sql.SQL("time BETWEEN %s AND %s")]
    params: list[Any] = [from_ts, to_ts]
    if camera is not None:
        where_parts.append(sql.SQL("camera = %s"))
        params.append(camera)
    if detection_type is not None:
        where_parts.append(sql.SQL("detection_type = %s"))
        params.append(detection_type)
    if event_type is not None:
        where_parts.append(sql.SQL("event_type = %s"))
        params.append(event_type)
    if min_score is not None:
        where_parts.append(sql.SQL("score >= %s"))
        params.append(min_score)
    if event_id is not None:
        where_parts.append(sql.SQL("event_id = %s"))
        params.append(event_id)

    stmt = sql.SQL(
        """
        SELECT time, camera, detection_type, score, event_type, value, event_id
        FROM unifi_events
        WHERE {where}
        ORDER BY time DESC
        """
    ).format(where=sql.SQL(" AND ").join(where_parts))
    result = await db.read(
        "query_unifi_events", "unifi_events", stmt, params, limit=limit, overflow="truncate"
    )
    return {
        "from_ts": str(from_ts),
        "to_ts": str(to_ts),
        "filters": {
            "camera": camera,
            "detection_type": detection_type,
            "event_type": event_type,
            "min_score": min_score,
            "event_id": event_id,
        },
        "limit": result.limit,
        "row_count": len(result.rows),
        "truncated": result.truncated,
        "rows": result.rows,
    }


# =====================================================================
# correlate_events
# =====================================================================

_CORRELATE_SQL_TEMPLATE = sql.SQL(
    """
    WITH a AS (
        SELECT time_bucket(%s, {time_a}, %s::text) AS bts, AVG({col_a})::float AS v
        FROM {tbl_a}
        WHERE {time_a} BETWEEN %s AND %s AND {visible_a}
        GROUP BY bts
    ),
    b AS (
        SELECT time_bucket(%s, {time_b}, %s::text) AS bts, AVG({col_b})::float AS v
        FROM {tbl_b}
        WHERE {time_b} BETWEEN %s AND %s AND {visible_b}
        GROUP BY bts
    ),
    lags AS (
        SELECT generate_series(-%s::int, %s::int)::int AS lag
    ),
    joined AS (
        SELECT lags.lag,
               corr(a.v, b.v)::float AS c,
               COUNT(*)::int          AS n
        FROM lags
        CROSS JOIN a
        INNER JOIN b ON b.bts = a.bts + (lags.lag * (%s)::interval)
        GROUP BY lags.lag
        HAVING COUNT(*) >= 3
    )
    SELECT lag, c, n FROM joined ORDER BY abs(c) DESC NULLS LAST
    """
)
_CORRELATE_TOP_N = 10


async def correlate_events(
    source_a: dict[str, Any],
    source_b: dict[str, Any],
    from_ts: str | datetime,
    to_ts: str | datetime,
    window: str = "15 minutes",
    bucket: str = "1 minute",
) -> dict[str, Any]:
    """Lagged Pearson correlation between two time-series streams.

    Each ``source`` is ``{"table": str, "column": str}``. Both streams are
    bucketed to ``bucket`` width, then for every lag in
    ``[-N, +N]`` (where ``N = window / bucket``) the correlation is computed
    over matched buckets. The top 10 lags by ``|corr|`` are returned.
    """
    width = Interval.parse(bucket)
    span = Interval.parse(window)

    n_lags = span // width
    if n_lags <= 0:
        raise ValueError(f"window must be larger than bucket; got window={window}, bucket={bucket}")

    column_a = source_a["column"]
    column_b = source_b["column"]
    a = await sources.resolve(source_a["table"])
    b = await sources.resolve(source_b["table"])

    visible_a, visible_a_params = sources.visible_rows(a.name)
    visible_b, visible_b_params = sources.visible_rows(b.name)
    stmt = _CORRELATE_SQL_TEMPLATE.format(
        time_a=sql.Identifier(a.time_column),
        col_a=sql.Identifier(column_a),
        tbl_a=sql.Identifier(a.schema, a.name),
        visible_a=visible_a,
        time_b=sql.Identifier(b.time_column),
        col_b=sql.Identifier(column_b),
        tbl_b=sql.Identifier(b.schema, b.name),
        visible_b=visible_b,
    )
    params = (
        str(width),
        db.zone(),
        from_ts,
        to_ts,
        *visible_a_params,
        str(width),
        db.zone(),
        from_ts,
        to_ts,
        *visible_b_params,
        n_lags,
        n_lags,
        str(width),
    )
    result = await db.read(
        "correlate_events",
        f"{a.name}+{b.name}",
        stmt,
        params,
        limit=_CORRELATE_TOP_N,
        overflow="truncate",
    )

    top: list[dict[str, Any]] = [
        {
            "lag_buckets": int(r["lag"]),
            "corr": float(r["c"]) if r["c"] is not None else None,
            "samples": int(r["n"]),
        }
        for r in result.rows
    ]
    return {
        "source_a": {"table": a.name, "column": column_a, "time_column": a.time_column},
        "source_b": {"table": b.name, "column": column_b, "time_column": b.time_column},
        "bucket": str(width),
        "window": str(span),
        "n_lags": n_lags,
        "best": top[0] if top else None,
        "top": top,
    }
