"""Live-tool tests.

The JetStream layer (``lares_mcp_bridge.nats``) is monkeypatched — these are unit
tests of the domain→subject mapping, field extraction, freshness logic and the
subscribe allowlist. The unknown path of a stream domain hits the real seeded
TimescaleDB via the ``db_pool`` fixture to exercise the ``last_known_in_tsdb``
fallback.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from lares_mcp_bridge import nats as nats_module
from lares_mcp_bridge.nats import StateMsg
from lares_mcp_bridge.tools import live

# The thresholds the server reads from settings; fixed here so the tests need no DB.
_STALE_AFTER = 600
_MAX_TAIL = 30


def _msg(subject: str, payload: Any, ts: datetime | None = None) -> StateMsg:
    return StateMsg(subject=subject, data=json.dumps(payload).encode(), ts=ts or datetime.now(UTC))


def _patch_last_msg(
    monkeypatch: pytest.MonkeyPatch, mapping: dict[str, StateMsg | None]
) -> list[str]:
    """Patch nats.last_msg from a subject→msg mapping; return captured subjects."""
    seen: list[str] = []

    async def _fake(stream: str, subject: str) -> StateMsg | None:
        seen.append(subject)
        return mapping.get(subject)

    monkeypatch.setattr(nats_module, "last_msg", _fake)
    return seen


def _bus_time(at: datetime) -> str:
    """A time as knx-nats-bridge writes it into a telegram's ``ts``."""
    return at.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _patch_bucket(
    monkeypatch: pytest.MonkeyPatch, telegrams: dict[str, dict[str, Any]]
) -> list[tuple[str, str]]:
    """Patch nats.kv_get with ``telegrams`` by key; return the (bucket, key) reads.

    A telegram without ``ts`` was on the bus just now.
    """
    seen: list[tuple[str, str]] = []

    async def _fake(bucket: str, key: str) -> bytes | None:
        seen.append((bucket, key))
        if key not in telegrams:
            return None
        return json.dumps({"ts": _bus_time(datetime.now(UTC))} | telegrams[key]).encode()

    monkeypatch.setattr(nats_module, "kv_get", _fake)
    return seen


def _patch_tail(monkeypatch: pytest.MonkeyPatch, factory: Callable[[str], list[StateMsg]]) -> None:
    async def _fake(
        subject: str,
        duration_s: float,
        max_messages: int = 200,
        keep: Callable[[str], bool] | None = None,
    ) -> list[StateMsg]:
        return factory(subject)

    monkeypatch.setattr(nats_module, "tail", _fake)


# =====================================================================
# get_current_state — happy paths (no DB needed)
# =====================================================================


async def test_heating_ok_fresh_not_stale(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_last_msg(
        monkeypatch,
        {
            "ems-esp.boiler_data": _msg(
                "ems-esp.boiler_data",
                {
                    "curflowtemp": 42.5,
                    "rettemp": 38.0,
                    "curburnpow": 60,
                    "pumpstatus": 1,
                    "selflowtemp": 45,
                },
            )
        },
    )
    out = await live.get_current_state("heating", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"
    assert out["state"]["flow_temp"] == 42.5
    assert out["state"]["burner_power"] == 60
    assert out["state"]["target_flow_temp"] == 45
    assert out["freshness_seconds"] < 5
    assert out["stale"] is False  # cyclic domain, fresh message


async def test_dhw_merges_two_subjects(monkeypatch: pytest.MonkeyPatch) -> None:
    # storage temp / setpoint live on boiler_data_dhw; tap-water flag on boiler_data.
    _patch_last_msg(
        monkeypatch,
        {
            "ems-esp.boiler_data_dhw": _msg(
                "ems-esp.boiler_data_dhw", {"storagetemp1": 51.2, "seltemp": 55}
            ),
            "ems-esp.boiler_data": _msg("ems-esp.boiler_data", {"tapwateractive": 1, "circ": 0}),
        },
    )
    out = await live.get_current_state("dhw", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"
    assert out["state"]["dhw_storage_temp"] == 51.2  # from boiler_data_dhw
    assert out["state"]["dhw_setpoint"] == 55  # from boiler_data_dhw
    assert out["state"]["dhw_active"] == 1  # from boiler_data


async def test_knx_ok_reads_the_address_from_the_bucket(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = _patch_bucket(
        monkeypatch,
        {"1.2.3": {"ga": "1/2/3", "name": "LR Temp", "dpt": "9.001", "value": 21.5}},
    )
    out = await live.get_current_state("knx", "1/2/3", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"
    assert out["state"]["value"] == 21.5
    assert out["state"]["name"] == "LR Temp"
    assert seen == [("knx", "1.2.3")]
    assert "stale" not in out  # knx is event-driven — no stale flag


async def test_solar_ok_sums_both_inverters(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_last_msg(
        monkeypatch,
        {
            "solaredge-1.powerflow": _msg(
                "solaredge-1.powerflow",
                {"pv_production": 1000, "grid": {"power": -200}, "consumer": {"house": 800}},
            ),
            "solaredge-2.powerflow": _msg(
                "solaredge-2.powerflow", {"pv_production": 500, "grid": {"power": -100}}
            ),
        },
    )
    out = await live.get_current_state("solar", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"
    assert out["state"]["pv_power"] == 1500
    assert set(out["state"]["inverters"]) == {"1", "2"}
    assert out["state"]["inverters"]["1"]["grid_power"] == -200


async def test_wallbox_state_and_power_with_separate_ages(monkeypatch: pytest.MonkeyPatch) -> None:
    # Charger state is days old (event-driven), power is fresh (cyclic).
    old = datetime.now(UTC) - timedelta(days=3)
    _patch_last_msg(
        monkeypatch,
        {
            "warp.evse.state": _msg(
                "warp.evse.state",
                {"charger_state": 2, "iec61851_state": 1, "allowed_charging_current": 16000},
                ts=old,
            ),
            "warp.meters.0.values": _msg(
                "warp.meters.0.values", [230, 230, 230, 5, 5, 5, 1100, 1100, 1100]
            ),
        },
    )
    out = await live.get_current_state("wallbox", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"
    assert "stale" not in out  # wallbox is event-driven
    assert out["state"]["charger_state"] == 2
    assert out["state"]["allowed_charging_current"] == 16000
    assert out["state"]["power_w"] == 3300
    assert out["state"]["state_age_seconds"] > 200000  # ~3 days
    assert out["state"]["power_age_seconds"] < 5  # fresh


# =====================================================================
# Freshness semantics
# =====================================================================


async def test_cyclic_domain_flags_stale_but_keeps_value(monkeypatch: pytest.MonkeyPatch) -> None:
    old = datetime.now(UTC) - timedelta(hours=1)  # > _STALE_AFTER
    _patch_last_msg(
        monkeypatch,
        {"ems-esp.boiler_data": _msg("ems-esp.boiler_data", {"curflowtemp": 40}, ts=old)},
    )
    out = await live.get_current_state("heating", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"  # still ok — JetStream keeps the value
    assert out["stale"] is True
    assert out["state"]["flow_temp"] == 40
    assert "last_known_in_tsdb" not in out  # fallback is only for the unknown path


async def test_event_driven_old_value_is_not_stale(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Older than stream `KNX` keeps a telegram: the bucket still holds it.
    sent = datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
    _patch_bucket(monkeypatch, {"1.2.2": {"ga": "1/2/2", "value": False, "ts": _bus_time(sent)}})
    out = await live.get_current_state("knx", "1/2/2", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "ok"
    assert "stale" not in out  # a light switched off weeks ago is still off
    assert out["state"]["value"] is False
    assert out["as_of"] == "2026-11-01T06:30:00+00:00"
    assert out["freshness_seconds"] == pytest.approx(
        (datetime.now(UTC) - sent).total_seconds(), abs=5
    )


# =====================================================================
# get_current_state — unknown path (real seeded DB fallback)
# =====================================================================


async def test_unknown_falls_back_to_tsdb(db_pool: None, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_last_msg(monkeypatch, {"ems-esp.boiler_data": None})
    out = await live.get_current_state("heating", stale_after_seconds=_STALE_AFTER)
    assert out["status"] == "unknown"
    assert out["last_known_in_tsdb"] is not None
    assert "time" in out["last_known_in_tsdb"]


async def test_a_knx_address_without_a_telegram_is_unknown_and_not_read_from_timescaledb(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The seeded `knx` table has rows for 1/2/3: the current state of an address is NATS's alone.
    _patch_bucket(monkeypatch, {})
    out = await live.get_current_state("knx", "1/2/3", stale_after_seconds=_STALE_AFTER)
    assert out == {
        "status": "unknown",
        "domain": "knx",
        "reason": "no message retained on NATS",
    }


# =====================================================================
# get_current_state — validation
# =====================================================================


async def test_unknown_domain_rejected() -> None:
    with pytest.raises(ValueError, match="unknown_domain"):
        await live.get_current_state("furnace", stale_after_seconds=_STALE_AFTER)


async def test_knx_requires_identifier() -> None:
    with pytest.raises(ValueError, match="knx_requires_identifier"):
        await live.get_current_state("knx", stale_after_seconds=_STALE_AFTER)


async def test_knx_invalid_ga_rejected() -> None:
    with pytest.raises(ValueError, match="invalid_ga"):
        await live.get_current_state("knx", "not-a-ga", stale_after_seconds=_STALE_AFTER)


# =====================================================================
# subscribe_nats
# =====================================================================


async def test_subscribe_rejects_top_level_wildcard() -> None:
    with pytest.raises(ValueError, match="wildcard_too_broad"):
        await live.subscribe_nats("knx.>", duration_seconds=5, max_duration_seconds=_MAX_TAIL)


async def test_subscribe_rejects_unknown_prefix() -> None:
    with pytest.raises(ValueError, match="subject_not_allowed"):
        await live.subscribe_nats("foo.bar.baz", duration_seconds=5, max_duration_seconds=_MAX_TAIL)


async def test_subscribe_rejects_over_cap_duration() -> None:
    with pytest.raises(ValueError, match="duration_too_long"):
        await live.subscribe_nats("knx.1.2.3", duration_seconds=31, max_duration_seconds=_MAX_TAIL)


async def test_subscribe_accepts_sub_wildcard_and_collects(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_tail(
        monkeypatch,
        lambda _subject: [
            _msg("knx.1.2.3", {"value": True}),
            _msg("knx.1.2.4", {"value": 21.0}),
        ],
    )
    out = await live.subscribe_nats("knx.1.>", duration_seconds=5, max_duration_seconds=_MAX_TAIL)
    assert out["message_count"] == 2
    assert out["messages"][0]["data"] == {"value": True}
    assert out["messages"][0]["subject"] == "knx.1.2.3"


# =====================================================================
# get_current_knx — "what's on right now?" (catalog join + live values)
# =====================================================================


async def test_get_current_knx_only_active(db_pool: None, monkeypatch: pytest.MonkeyPatch) -> None:
    # Seeded catalog: 1/2/2 = Lighting Bedroom, 1/2/100 = Lighting LivingRoom.
    _patch_bucket(
        monkeypatch,
        {
            "1.2.2": {"value": True},  # bedroom ceiling ON
            "1.2.100": {"value": False},  # living-room ceiling OFF
        },
    )
    out = await live.get_current_knx(function="Lighting", only_active=True)
    assert out["count"] == 1
    assert out["states"][0]["ga"] == "1/2/2"
    assert out["states"][0]["value"] is True
    assert out["states"][0]["room"] == "Bedroom"
    assert out["states"][0]["age_seconds"] < 5


async def test_get_current_knx_takes_the_age_from_the_telegrams_own_time(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # NATS stamps a copied telegram with the time of the copy; `ts` is when it was on the bus.
    sent = datetime.now(UTC) - timedelta(days=30)
    seen = _patch_bucket(monkeypatch, {"1.2.2": {"value": True, "ts": _bus_time(sent)}})
    out = await live.get_current_knx(room="Bedroom", function="Lighting")
    assert [(s["ga"], s["value"]) for s in out["states"]] == [("1/2/2", True)]
    assert out["states"][0]["age_seconds"] == pytest.approx(2_592_000, abs=5)
    assert seen == [("knx", "1.2.2")]


async def test_a_bucket_value_that_is_no_telegram_is_the_bridges_failure_not_a_refusal(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A ValueError would reach the caller as a refusal of its arguments.
    _patch_bucket(monkeypatch, {"1.2.2": {"value": True, "ts": "yesterday"}})
    with pytest.raises(RuntimeError, match="1/2/2") as failure:
        await live.get_current_knx(room="Bedroom", function="Lighting")
    assert not isinstance(failure.value, ValueError)


async def test_get_current_knx_only_active_looks_past_the_limit(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The one light that is on sorts behind more lights than the limit holds.
    _patch_bucket(
        monkeypatch,
        {
            "1.2.100": {"value": False},
            "1.2.2": {"value": False},
            "1.4.0": {"value": False},
            "1.4.2": {"value": True},
        },
    )
    out = await live.get_current_knx(function="Lighting", only_active=True, limit=2)
    assert [s["ga"] for s in out["states"]] == ["1/4/2"]
    assert out["truncated"] is False


async def test_get_current_knx_says_when_states_were_cut(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bucket(
        monkeypatch,
        {
            "1.2.100": {"value": True},
            "1.2.2": {"value": True},
            "1.4.2": {"value": True},
        },
    )
    out = await live.get_current_knx(function="Lighting", only_active=True, limit=2)
    assert out["count"] == 2
    assert [s["ga"] for s in out["states"]] == ["1/2/100", "1/2/2"]
    assert out["truncated"] is True


async def test_get_current_knx_rejects_a_non_positive_limit(db_pool: None) -> None:
    with pytest.raises(ValueError, match="invalid_limit"):
        await live.get_current_knx(function="Lighting", limit=0)


async def test_get_current_knx_lists_all_matching(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bucket(
        monkeypatch,
        {
            "1.2.2": {"value": True},
            "1.2.100": {"value": False},
        },
    )
    out = await live.get_current_knx(function="Lighting")
    assert out["count"] == 2
    assert {s["ga"] for s in out["states"]} == {"1/2/2", "1/2/100"}


async def test_get_current_knx_omits_gas_without_a_telegram(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bucket(monkeypatch, {"1.2.2": {"value": True}})
    out = await live.get_current_knx(function="Lighting")
    assert out["count"] == 1  # 1/2/100 has no telegram in the bucket → omitted
    assert out["states"][0]["ga"] == "1/2/2"


async def test_get_current_knx_no_catalog_match(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bucket(monkeypatch, {})
    out = await live.get_current_knx(room="Nonexistent")
    assert out["count"] == 0
    assert out["states"] == []


# Kitchen track (1/3/x): Switch + Switch-Status, Dim-Absolute + Dim-Status.
_KITCHEN_ALL_OFF: dict[str, dict[str, Any]] = {
    "1.3.0": {"value": True},  # last order: on, days ago
    "1.3.1": {"value": False},  # the device says: off
    "1.3.2": {"value": 100},  # last order: 100 %
    "1.3.3": {"value": 0},  # the device says: 0 %
}


def _patch_kitchen(monkeypatch: pytest.MonkeyPatch, values: dict[str, dict[str, Any]]) -> None:
    _patch_bucket(monkeypatch, values)


async def test_get_current_knx_roles_from_status_siblings(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_kitchen(monkeypatch, _KITCHEN_ALL_OFF)
    out = await live.get_current_knx(room="Kitchen")
    assert {s["name"].rsplit(".", 1)[1]: s["role"] for s in out["states"]} == {
        "Switch": "command",
        "Switch-Status": "status",
        "Dim-Absolute": "command",
        "Dim-Status": "status",
    }


async def test_get_current_knx_reading_without_status_sibling(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bucket(monkeypatch, {"1.2.0": {"value": 21.5}})
    out = await live.get_current_knx(room="Bedroom", function="Sensors")
    assert out["states"][0]["role"] == "reading"


async def test_get_current_knx_only_active_skips_stale_commands(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_kitchen(monkeypatch, _KITCHEN_ALL_OFF)
    out = await live.get_current_knx(room="Kitchen", only_active=True)
    assert out["count"] == 0  # the orders say on, the device says off


async def test_get_current_knx_only_active_reports_status_on(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_kitchen(
        monkeypatch, {**_KITCHEN_ALL_OFF, "1.3.1": {"value": True}, "1.3.3": {"value": 60}}
    )
    out = await live.get_current_knx(room="Kitchen", only_active=True)
    assert [(s["ga"], s["role"], s["value"]) for s in out["states"]] == [
        ("1/3/1", "status", True),
        ("1/3/3", "status", 60),
    ]


async def test_get_current_knx_command_role_survives_a_narrow_filter(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The filter matches the command alone; its -Status sibling still decides the role.
    _patch_kitchen(monkeypatch, _KITCHEN_ALL_OFF)
    out = await live.get_current_knx(name="Dim-Absolute")
    assert out["states"][0]["role"] == "command"
    out = await live.get_current_knx(name="Dim-Absolute", only_active=True)
    assert out["count"] == 0


# Bathroom heating (6/3/x): only the setpoint's status has a retained telegram.
def _patch_bathroom(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_bucket(monkeypatch, {"6.3.3": {"value": 21}})


async def test_get_current_knx_shows_a_writable_address_without_a_telegram(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bathroom(monkeypatch)
    out = await live.get_current_knx(room="Bathroom", name="Setpoint")
    assert [
        (s["ga"], s["name"], s["role"], s["value"], s["age_seconds"]) for s in out["states"]
    ] == [
        ("6/3/2", "Climate.1F.Bathroom.Heating.Setpoint", "command", None, None),
        (
            "6/3/3",
            "Climate.1F.Bathroom.Heating.Setpoint-Status",
            "status",
            21,
            pytest.approx(0, abs=5),
        ),
    ]


async def test_get_current_knx_rows_without_a_telegram_are_the_writable_ones_that_are_no_status(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bathroom(monkeypatch)
    out = await live.get_current_knx(room="Bathroom")
    # Left out: Valve-Status (writable, a status) and Active (not writable).
    assert [(s["name"].rsplit(".", 1)[1], s["role"], s["value"]) for s in out["states"]] == [
        ("Lock", "reading", None),
        ("Setpoint", "command", None),
        ("Setpoint-Status", "status", 21),
    ]


async def test_get_current_knx_a_role_does_not_depend_on_a_retained_telegram(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # With a telegram in the bucket or without one: the row has the same role.
    _patch_bucket(monkeypatch, {"6.3.0": {"value": False}})
    retained = await live.get_current_knx(name="Heating.Lock")
    _patch_bucket(monkeypatch, {})
    absent = await live.get_current_knx(name="Heating.Lock")
    assert [(s["role"], s["value"]) for s in retained["states"]] == [("reading", False)]
    assert [(s["role"], s["value"]) for s in absent["states"]] == [("reading", None)]


async def test_get_current_knx_only_active_shows_no_row_without_a_telegram(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bathroom(monkeypatch)
    out = await live.get_current_knx(room="Bathroom", only_active=True)
    assert [s["name"].rsplit(".", 1)[1] for s in out["states"]] == ["Setpoint-Status"]


async def test_get_current_knx_limit_counts_rows_without_a_telegram(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bathroom(monkeypatch)
    out = await live.get_current_knx(room="Bathroom", limit=2)
    assert [s["ga"] for s in out["states"]] == ["6/3/0", "6/3/2"]
    assert out["count"] == 2
    assert out["truncated"] is True
    out = await live.get_current_knx(room="Bathroom", limit=3)
    assert out["truncated"] is False


async def test_get_current_knx_note_says_null_is_not_never_sent_and_no_previous_value(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bathroom(monkeypatch)
    note = (await live.get_current_knx(room="Bathroom"))["note"]
    assert "no telegram is retained" in note
    assert "not 'never sent'" in note
    assert "no previous value" in note


async def test_get_current_knx_every_row_carries_the_catalog_flag(
    db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_bucket(
        monkeypatch,
        {
            "6.3.0": {"value": False},
            "6.3.1": {"value": 40},
            "6.3.4": {"value": True},
        },
    )
    out = await live.get_current_knx(room="Bathroom")
    assert [(s["name"].rsplit(".", 1)[1], s["writable"], s["value"]) for s in out["states"]] == [
        ("Lock", True, False),
        ("Valve-Status", True, 40),
        ("Setpoint", True, None),
        ("Active", False, True),
    ]
