"""backtest_fault through the MCP layer: the engine's own back-test on the seeded container.

Nothing of the engine is replaced. The candidate goes through the engine's
schema, kind registry, measurement and fold exactly as Propose will send it,
reading the container's `knx_1h` and `ga_catalog` over the bridge's read
role. The scenario is the engine's own silence case: two power channels
reported every hour for a week and then fell quiet six hours before the
aggregate's newest bucket, so each has been silent six times its usual pause.

The daily-yield candidate is the one measurement that needs the site for more
than a name: the plane's inverter and its kWp come from the site file, the
satellite series and the inverter's counter from the container.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import respx
from fastmcp import Client
from lares_diagnostics_engine.deviation import plane_expected_kwh
from lares_diagnostics_engine.plane_irradiance import Sky
from lares_diagnostics_engine.site import Location, Plane
from testcontainers.core.container import DockerContainer

from lares_mcp_bridge import server, visibility
from lares_mcp_bridge.config import Settings
from lares_mcp_bridge.tools import backtest as backtest_tools

from .support import connect

_QUIET = {
    "1/3/10": "Appliance.GF.Kitchen.Freezer.Power",
    "1/3/20": "Appliance.GF.Kitchen.Fridge.Power",
}

_SILENCE = {
    "name": "candidate_silence",
    "sentence": "Ein Kanal schweigt länger als das Fünffache seiner Sendepause.",
    "unit": "× der üblichen Sendepause",
    "kind": "silence",
    "parameters": {"gap_factor": 5, "gap_quantile": 0.95},
    "scope": {"include": ["Appliance.%.Power"]},
    "target": {"per_main_group": True},
}

_EXTERNAL = {
    "name": "candidate_external",
    "sentence": "Der Systemdruck der Gastherme liegt unter 1,0 bar.",
    "unit": "bar",
    "kind": "external",
    "scope": {"include": "%.Gastherme.System-Druck-Anomalie"},
}

# A room is measured on the channel the site names for it; this one the site lacks.
_ROOM = {
    "name": "candidate_room",
    "sentence": "Ein Raum bleibt unter seinem Sollwert, obwohl das Ventil offen ist.",
    "unit": "K",
    "kind": "deviation",
    "parameters": {"min_hours": 2, "gate_min_pct": 50},
    "roles": {"reference": "%.Setpoint", "gate": "%.Valve"},
    "scope": {"include": ["Climate.%.Setpoint", "Climate.%.Valve"]},
    "rooms": {"GF.Attic": {"min_gap_k": 1.0}},
    "target": {"per_room": True, "name": "Climate.{entity}.Anomaly"},
}

# The site's one plane, West: 6.4 kWp on inverter 1, which delivers 3.7 kW.
_YIELD = {
    "name": "candidate_pv",
    "sentence": "Eine Dachfläche hat über 5 Tage im Schnitt zu wenig erzeugt.",
    "unit": "× des erlaubten Fehlbetrags",
    "kind": "deviation",
    "expectation": "satellite_radiation",
    "parameters": {
        "window_days": 5,
        "min_window_fraction": 0.8,
        "min_shortfall_pct": 15,
        "min_expected_kwh": 7.5,
    },
    "references": {"West": {"performance_ratio": 0.75}},
    "target": {"ga": "15/4/11"},
}

_D0 = datetime(2026, 6, 1, tzinfo=UTC)
_DAY = timedelta(days=1)

# Ten hours of even overcast and a night: global and diffuse 400 W/m², no
# beam. What a healthy plane makes of such a day is the engine's to say — its
# own tests hold that number — and here it only sets the counter.
_OVERCAST_W_M2 = 400.0
_HEALTHY_KWH = plane_expected_kwh(
    [
        (
            _D0 + timedelta(hours=hour),
            Sky(ghi=_OVERCAST_W_M2, dni=0.0, dhi=_OVERCAST_W_M2)
            if 6 <= hour < 16
            else Sky(ghi=0.0, dni=0.0, dhi=0.0),
        )
        for hour in range(24)
    ],
    plane=Plane(
        key="West",
        inverter_id=1,
        inverter_serial="1234ABCD-01",
        tilt=17.0,
        azimuth=129.0,
        kwp=6.4,
        ac_limit_kw=3.7,
    ),
    location=Location(latitude=50.0, longitude=6.0),
    performance_ratio=0.75,
)[_D0]


@pytest.fixture(scope="module")
def short_plane(timescaledb_container: DockerContainer) -> Iterator[None]:
    """Fourteen days of the west plane, at half its expectation from day 4 on.

    The satellite holds the first twelve days completely: ten hours of
    overcast each, of which a healthy plane makes `_HEALTHY_KWH`. The
    counter closes at noon and in the evening.
    """
    conn = connect(timescaledb_container)
    try:
        conn.execute(
            """
            CREATE TABLE satellite_radiation (
                time       TIMESTAMPTZ      NOT NULL,
                model      TEXT             NOT NULL,
                ghi_w_m2   DOUBLE PRECISION NOT NULL,
                dni_w_m2   DOUBLE PRECISION NOT NULL,
                dhi_w_m2   DOUBLE PRECISION NOT NULL,
                created_at TIMESTAMPTZ      NOT NULL DEFAULT now(),
                PRIMARY KEY (time, model)
            )
            """
        )
        conn.execute("SELECT create_hypertable('satellite_radiation', by_range('time'))")
        conn.execute(
            """
            INSERT INTO satellite_radiation (time, model, ghi_w_m2, dni_w_m2, dhi_w_m2)
            SELECT %(d0)s + make_interval(days => d, hours => h), 'eumetsat_sarah3',
                   light, 0, light
            FROM generate_series(0, 11) AS d,
                 generate_series(0, 23) AS h,
                 LATERAL (
                     SELECT CASE WHEN h >= 6 AND h < 16 THEN %(light)s ELSE 0 END
                 ) AS sky (light)
            """,
            {"d0": _D0, "light": _OVERCAST_W_M2},
        )
        # In production an hourly aggregate; the engine reads these three columns.
        conn.execute(
            """
            CREATE TABLE solaredge_inverter_1h (
                bucket           TIMESTAMPTZ NOT NULL,
                inverter_id      SMALLINT    NOT NULL,
                energytotal_last DOUBLE PRECISION
            )
            """
        )
        conn.execute(
            """
            INSERT INTO solaredge_inverter_1h (bucket, inverter_id, energytotal_last)
            SELECT %(d0)s + make_interval(days => d, hours => h), 1,
                   1000.0 * %(kwh)s * (least(d, 3) + 0.5 * greatest(d - 3, 0) + 1)
            FROM generate_series(-1, 13) AS d, (VALUES (12), (19)) AS close (h)
            """,
            {"d0": _D0, "kwh": _HEALTHY_KWH},
        )
        yield
    finally:
        conn.execute("DROP TABLE IF EXISTS satellite_radiation")
        conn.execute("DROP TABLE IF EXISTS solaredge_inverter_1h")
        conn.close()


@pytest.fixture(scope="module")
def quiet_channels(timescaledb_container: DockerContainer) -> Iterator[datetime]:
    """Seed the two quiet channels and yield the aggregate's newest bucket; removed after."""
    conn = connect(timescaledb_container)
    try:
        row = conn.execute("SELECT max(bucket) FROM knx_1h").fetchone()
        assert row is not None
        frontier: datetime = row[0]
        conn.execute(
            """
            INSERT INTO ga_catalog (ga, name, room, function, dpt)
            VALUES ('1/3/20', 'Appliance.GF.Kitchen.Fridge.Power', 'Kitchen', 'Appliance', '7.012')
            """
        )
        conn.execute(
            """
            INSERT INTO knx (time, ga, knx_main, knx_middle, knx_sub, dpt, value)
            SELECT %(frontier)s - (h || ' hours')::interval, g.ga, 1, 3, g.sub, '7.012', 40
            FROM generate_series(6, 168) AS h,
                 (VALUES ('1/3/10', 10), ('1/3/20', 20)) AS g (ga, sub)
            """,
            {"frontier": frontier},
        )
        conn.execute("CALL refresh_continuous_aggregate('knx_1h', NULL, NULL)")
        yield frontier
    finally:
        conn.execute("DELETE FROM knx WHERE ga = ANY(%s)", (list(_QUIET),))
        conn.execute("DELETE FROM ga_catalog WHERE ga = '1/3/20'")
        conn.execute("CALL refresh_continuous_aggregate('knx_1h', NULL, NULL)")
        conn.close()


@pytest.fixture(autouse=True)
def site(settings: Settings) -> None:
    backtest_tools.init(settings)


async def _backtest(**arguments: Any) -> dict[str, Any]:
    async with Client(server.mcp) as client:
        result = await client.call_tool("backtest_fault", arguments)
    data: dict[str, Any] = result.data
    return data


async def test_a_candidate_returns_the_episodes_it_would_have_produced(
    db_pool: None, quiet_channels: datetime
) -> None:
    frontier = quiet_channels

    result = await _backtest(candidate=_SILENCE, weeks=1)

    assert result["fault"] == "candidate_silence"
    assert result["kind"] == "silence"
    assert datetime.fromisoformat(result["frontier"]) == frontier
    assert datetime.fromisoformat(result["window_start"]) == frontier - timedelta(weeks=1)
    assert result["episode_count"] == 2
    assert result["truncated"] is False
    assert [(e["subject"], e["label"]) for e in result["episodes"]] == list(_QUIET.items())
    for episode in result["episodes"]:
        assert datetime.fromisoformat(episode["started_at"]) == frontier
        assert episode["ended_at"] is None
        # Six hours quiet against an hourly pause: six times it, in the fault's unit.
        assert episode["peak_score"] == 6.0
        assert episode["severity"] == 1


async def test_a_candidate_measures_no_hidden_address(
    db_pool: None, quiet_channels: datetime, policy_gateway: respx.MockRouter
) -> None:
    """Both power channels are in the candidate's scope; the hidden one is not measured."""
    policy_gateway["hidden"].respond(json={"result": {"1/3/20": "not this appliance"}})
    await visibility.refresh()

    result = await _backtest(candidate=_SILENCE, weeks=1)

    assert [e["subject"] for e in result["episodes"]] == ["1/3/10"]
    assert result["episode_count"] == 1
    # The record counts what was measured, so it does not give the other channel away.
    assert result["measured"]["channels"] == 1


async def test_the_measurement_record_makes_no_episodes_readable(
    db_pool: None, quiet_channels: datetime
) -> None:
    """A scope that matched nothing says so, instead of passing for a quiet house."""
    candidate = {**_SILENCE, "scope": {"include": ["Nothing.%.Matches"]}}

    result = await _backtest(candidate=candidate, weeks=1)

    assert result["episodes"] == []
    assert result["measured"]["channels"] == 0


async def test_the_list_is_cut_to_the_limit_and_says_so(
    db_pool: None, quiet_channels: datetime
) -> None:
    result = await _backtest(candidate=_SILENCE, weeks=1, limit=1)

    assert result["episode_count"] == 2
    assert result["truncated"] is True
    assert [e["subject"] for e in result["episodes"]] == ["1/3/10"]


async def test_a_daily_yield_candidate_is_judged_on_the_sites_plane(
    db_pool: None, short_plane: None
) -> None:
    result = await _backtest(candidate=_YIELD, weeks=2)

    assert result["kind"] == "deviation"
    # The newest day both sides know completely is the satellite's twelfth.
    assert datetime.fromisoformat(result["frontier"]) == _D0 + 11 * _DAY
    assert result["measured"]["expectation"] == "satellite_radiation"
    assert result["measured"]["subjects"]["west"] == {
        "judged_days": 12,
        "mean_shortfall_pct": 50.0,
        "short_since": (_D0 + 5 * _DAY).isoformat(),
    }
    (episode,) = result["episodes"]
    assert (episode["subject"], episode["label"]) == ("west", "West")
    # Halved from day 4: one day in five is 10 %, the second makes it 20 %.
    assert datetime.fromisoformat(episode["started_at"]) == _D0 + 5 * _DAY
    assert episode["ended_at"] is None
    assert episode["peak_score"] == pytest.approx(50.0 / 15.0)


@pytest.fixture
def forecast_curve(timescaledb_container: DockerContainer) -> Iterator[None]:
    """Fourteen days of Forecast.Solar's curve for the plant: ten hours a day
    at the power that adds up to a healthy day."""
    conn = connect(timescaledb_container)
    try:
        conn.execute("TRUNCATE TABLE forecast")
        conn.execute(
            """
            INSERT INTO forecast (forecast_for, source, metric, model, forecast_value)
            SELECT %(d0)s + make_interval(days => d, hours => h),
                   'forecast_solar', 'pv_production', 'forecast_solar',
                   CASE WHEN h >= 6 AND h < 16 THEN %(watts)s ELSE 0 END
            FROM generate_series(0, 13) AS d, generate_series(0, 23) AS h
            """,
            {"d0": _D0, "watts": 100.0 * _HEALTHY_KWH},
        )
        yield
    finally:
        conn.execute("TRUNCATE TABLE forecast")
        conn.close()


async def test_a_forecast_candidate_reads_the_stored_forecast(
    db_pool: None, short_plane: None, forecast_curve: None
) -> None:
    candidate = {key: value for key, value in _YIELD.items() if key != "references"}
    result = await _backtest(candidate=candidate | {"expectation": "forecast_solar"}, weeks=2)

    # The engine library reads the table by name: a rename shows here.
    assert result["measured"]["expectation"] == "forecast_solar"
    assert result["measured"]["subjects"]["pv"] == {
        "judged_days": 13,
        "mean_shortfall_pct": 50.0,
        "short_since": (_D0 + 5 * _DAY).isoformat(),
    }


@pytest.mark.parametrize(
    ("candidate", "weeks", "reason"),
    [
        ({**_SILENCE, "parameters": {"gap_factor": 5}}, 1, "candidate_silence.*gap_quantile"),
        (_SILENCE, 53, "53 weeks reaches past the 52 weeks"),
        (_SILENCE, 0, "at least one week"),
        ({**_SILENCE, "target": {"ga": "0/0/230"}}, 1, "per_main_group"),
        (_EXTERNAL, 1, "Basalte"),
        (_ROOM, 1, "'GF.Attic' is not a room of the site"),
        (
            {**_YIELD, "references": {"Ost": _YIELD["references"]["West"]}},  # type: ignore[index]
            1,
            "'Ost' is not a plane of the site",
        ),
    ],
    ids=[
        "schema",
        "past-history",
        "under-a-week",
        "target-form",
        "external",
        "unknown-room",
        "unknown-plane",
    ],
)
async def test_what_cannot_be_measured_is_refused_in_the_engines_words(
    db_pool: None, candidate: dict[str, Any], weeks: int, reason: str
) -> None:
    async with Client(server.mcp) as client:
        result = await client.call_tool("backtest_fault", {"candidate": candidate, "weeks": weeks})
    # A refusal is a result, not an error: the harness must not count it as a strike.
    assert re.search(f"backtest_refused: .*{reason}", result.data["refused"])
