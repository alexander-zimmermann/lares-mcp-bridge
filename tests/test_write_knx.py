"""``write_knx`` as the agent gateway calls it: through the MCP layer, with the caller it names.

The catalog is the seeded TimescaleDB container's. NATS is stood in by a
knx-nats-bridge on the module's three calls: the bucket holds its last
telegram per address, it answers a write command, and it may put a telegram
on the bus after it.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
import structlog
from fastmcp import Client
from fastmcp.exceptions import ToolError
from opentelemetry import trace

from lares_mcp_bridge import nats as nats_module
from lares_mcp_bridge import server
from lares_mcp_bridge.config import Settings
from lares_mcp_bridge.logging_setup import configure_logging
from lares_mcp_bridge.nats import StateMsg

_TRACER = trace.get_tracer(__name__)

# The kitchen light of the seeded catalog: a dimmer command and the status it reports on.
DIMMER = "Lighting.GF.Kitchen.Dim-Absolute"
AS_OF = datetime(2026, 12, 7, 9, 30, tzinfo=UTC)
# The same moment as knx-nats-bridge writes it into a telegram
AS_OF_ON_THE_BUS = "2026-12-07T09:30:00.000000Z"


class KnxNatsBridge:
    """knx-nats-bridge as the NATS module sees it.

    ``answer`` is what it replies to a write command, or the error the
    request ends in; ``telegrams`` are what the bus carries after an accepted
    command, the bridge's own among them or not.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        last: dict[str, Any] | None = None,
        answer: dict[str, str] | Exception | None = None,
        telegrams: list[dict[str, Any]] | None = None,
    ) -> None:
        self._last = last or {}
        self._answer = answer
        self._telegrams = telegrams or []
        self._open: list[str] = []
        # Every write command that arrived, every subject subscribed, every wait for a telegram
        self.commands: list[dict[str, Any]] = []
        self.subscribed: list[str] = []
        self.waits: list[float] = []
        monkeypatch.setattr(nats_module, "kv_get", self._kv_get)
        monkeypatch.setattr(nats_module, "request", self._request)
        monkeypatch.setattr(nats_module, "listen", self._listen)

    @property
    def still_subscribed(self) -> list[str]:
        return list(self._open)

    async def _kv_get(self, bucket: str, key: str) -> bytes | None:
        # The bucket NATS fills from the telegrams: one key per address, the time in `ts`.
        assert bucket == "knx"
        subject = f"knx.{key}"
        if subject not in self._last:
            return None
        return json.dumps(self._last[subject] | {"ts": AS_OF_ON_THE_BUS}).encode()

    async def _request(self, subject: str, data: bytes, *, timeout: float) -> bytes:
        assert self._answer is not None, "no write command is expected"
        self.commands.append(
            {
                "subject": subject,
                "payload": json.loads(data),
                "timeout": timeout,
                "subscribed": list(self._open),
            }
        )
        if isinstance(self._answer, Exception):
            raise self._answer
        return json.dumps(self._answer).encode()

    @asynccontextmanager
    async def _listen(self, subject: str) -> AsyncIterator[_Bus]:
        self.subscribed.append(subject)
        self._open.append(subject)
        try:
            yield _Bus(self, subject)
        finally:
            self._open.remove(subject)

    def first_telegram(
        self, subject: str, wanted: Callable[[StateMsg], bool], timeout: float
    ) -> StateMsg | None:
        self.waits.append(timeout)
        for telegram in self._telegrams:
            msg = StateMsg(subject=subject, data=json.dumps(telegram).encode(), ts=AS_OF)
            if wanted(msg):
                return msg
        return None


class _Bus:
    """What ``nats.listen`` hands out: the telegrams on one subject."""

    def __init__(self, bridge: KnxNatsBridge, subject: str) -> None:
        self._bridge = bridge
        self._subject = subject

    async def first(self, wanted: Callable[[StateMsg], bool], timeout: float) -> StateMsg | None:
        return self._bridge.first_telegram(self._subject, wanted, timeout)


@pytest.fixture
def caller(clean_context: None) -> None:
    """The route and the person the agent gateway names in its two headers."""
    structlog.contextvars.bind_contextvars(**{"client_id": "lares-knx-write", "enduser.id": "kim"})


@pytest.fixture
def unset_mode(settings: Settings, monkeypatch: pytest.MonkeyPatch) -> None:
    """The bridge as it starts without ``MCP_WRITE_KNX_MODE``."""
    monkeypatch.delenv("MCP_WRITE_KNX_MODE", raising=False)
    monkeypatch.setattr(server, "_settings", Settings())  # type: ignore[call-arg]


@pytest.fixture
def execute_mode(settings: Settings, monkeypatch: pytest.MonkeyPatch) -> None:
    """The bridge as it starts with ``MCP_WRITE_KNX_MODE=execute``."""
    monkeypatch.setenv("MCP_WRITE_KNX_MODE", "execute")
    monkeypatch.setattr(server, "_settings", Settings())  # type: ignore[call-arg]


async def test_without_the_setting_a_write_sends_nothing_and_says_so(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    bridge = KnxNatsBridge(monkeypatch, last={"knx.1.3.3": {"ga": "1/3/3", "value": 40}})
    async with Client(server.mcp) as client:
        result = await client.call_tool("write_knx", {"name": DIMMER, "value": 30})

    assert result.is_error is False
    assert result.data == {
        "outcome": "shadow",
        "note": "allowed, not executed (shadow mode)",
        "name": DIMMER,
        "ga": "1/3/2",
        "value": 30,
        "previous_value": {"value": 40, "ga": "1/3/3", "as_of": AS_OF.isoformat()},
    }
    assert bridge.commands == []
    assert bridge.subscribed == []


async def _write(name: str, value: bool | float) -> Any:
    async with Client(server.mcp) as client:
        return await client.call_tool("write_knx", {"name": name, "value": value})


async def test_the_previous_value_of_a_switch_is_what_its_status_last_said(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The command's own last telegram is the last order sent, not the state.
    last = {"knx.1.3.0": {"value": True}, "knx.1.3.1": {"value": False}}
    KnxNatsBridge(monkeypatch, last=last)
    result = await _write("Lighting.GF.Kitchen.Switch", True)
    assert result.data["ga"] == "1/3/0"
    assert result.data["previous_value"] == {
        "value": False,
        "ga": "1/3/1",
        "as_of": AS_OF.isoformat(),
    }


async def test_the_previous_value_comes_from_the_status_closest_to_the_written_name(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `Level-High` extends `Level` too, whose status says which level runs, not this one's state.
    last = {"knx.5.0.1": {"value": 2}, "knx.5.0.3": {"value": False}}
    KnxNatsBridge(monkeypatch, last=last)
    result = await _write("Supply.Ventilation.Level-High", True)
    assert result.data["previous_value"] == {
        "value": False,
        "ga": "5/0/3",
        "as_of": AS_OF.isoformat(),
    }
    result = await _write("Supply.Ventilation.Level", 3)
    assert result.data["previous_value"]["ga"] == "5/0/1"


async def test_a_scene_has_no_previous_value(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    KnxNatsBridge(monkeypatch, last={"knx.1.4.9": {"value": 3}})
    result = await _write("General.EG.Flur.Scenes", 4)
    assert result.data["outcome"] == "shadow"
    assert result.data["previous_value"] == "no state"


async def test_a_status_that_never_reported_is_no_state(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    KnxNatsBridge(monkeypatch)
    result = await _write(DIMMER, 30)
    assert result.data["previous_value"] == "no state"


async def test_an_unknown_name_is_refused_as_an_ordinary_result(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    KnxNatsBridge(monkeypatch)
    result = await _write("Lighting.GF.Kitchen.Dimmer", 30)
    assert result.is_error is False
    assert result.data == {
        "refused": "unknown_name: 'Lighting.GF.Kitchen.Dimmer'; take the name from a read tool"
    }


async def test_a_hidden_name_is_as_unknown_as_one_the_catalog_lacks(
    db_pool: None, caller: None, unset_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    KnxNatsBridge(monkeypatch)
    result = await _write("Alarm.GF.LivingRoom.Window", True)
    assert result.data["refused"].startswith("unknown_name")


def _outcome_lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    """The outcome lines the bridge wrote, as Loki would parse them."""
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    return [entry for entry in map(json.loads, lines) if entry["event"] == "write_knx_outcome"]


async def test_the_outcome_line_is_the_record_of_the_write_under_the_calls_trace(
    db_pool: None,
    caller: None,
    unset_mode: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO", "json")
    KnxNatsBridge(monkeypatch, last={"knx.1.3.3": {"value": 40}})
    # The agent gateway's span: its trace id reaches the bridge as `traceparent` in `_meta`.
    with _TRACER.start_as_current_span("agent gateway") as gateway:
        await _write(DIMMER, 30)

    (line,) = _outcome_lines(capsys)
    del line["timestamp"], line["span_id"]
    assert line == {
        "event": "write_knx_outcome",
        "level": "info",
        "trace_id": f"{gateway.get_span_context().trace_id:032x}",
        "enduser.id": "kim",
        "client_id": "lares-knx-write",
        "name": DIMMER,
        "ga": "1/3/2",
        "dpt": "5.001",
        "value": 30,
        "previous_value": 40,
        "previous_ga": "1/3/3",
        "previous_at": AS_OF.isoformat(),
        "outcome": "shadow",
        "reason": None,
    }


async def test_the_outcome_line_of_a_write_without_a_previous_value(
    db_pool: None,
    caller: None,
    unset_mode: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO", "json")
    KnxNatsBridge(monkeypatch)
    await _write("General.EG.Flur.Scenes", 4)

    (line,) = _outcome_lines(capsys)
    assert (line["previous_value"], line["previous_ga"], line["previous_at"]) == (None, None, None)
    assert (line["ga"], line["dpt"], line["value"]) == ("1/4/9", "17.001", 4)


# The dimmer's telegram as knx-nats-bridge publishes it: its own carry the source 0.0.0.
def _telegram(source: str) -> dict[str, Any]:
    return {"ga": "1/3/2", "name": DIMMER, "dpt": "5.001", "value": 30, "source": source}


async def test_an_accepted_write_the_bus_echoes_is_confirmed(
    db_pool: None, caller: None, execute_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    bridge = KnxNatsBridge(
        monkeypatch,
        last={"knx.1.3.3": {"value": 40}},
        answer={"outcome": "accepted"},
        telegrams=[_telegram("1.1.20"), _telegram("0.0.0")],
    )
    result = await _write(DIMMER, 30)

    assert result.data == {
        "outcome": "confirmed",
        "name": DIMMER,
        "ga": "1/3/2",
        "value": 30,
        "previous_value": {"value": 40, "ga": "1/3/3", "as_of": AS_OF.isoformat()},
    }
    # One command, sent while the address's telegrams were already subscribed.
    assert bridge.commands == [
        {
            "subject": "knx.command.1.3.2",
            "payload": {"value": 30, "dpt": "5.001"},
            "timeout": 5,
            "subscribed": ["knx.1.3.2"],
        }
    ]
    assert bridge.waits == [10]
    assert bridge.still_subscribed == []


async def test_an_accepted_write_only_another_device_answers_is_unconfirmed(
    db_pool: None, caller: None, execute_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    bridge = KnxNatsBridge(
        monkeypatch, answer={"outcome": "accepted"}, telegrams=[_telegram("1.1.20")]
    )
    result = await _write(DIMMER, 30)
    assert result.data["outcome"] == "unconfirmed"
    assert "reason" not in result.data
    assert bridge.still_subscribed == []


async def test_a_rejected_write_carries_the_reason_of_knx_nats_bridge(
    db_pool: None,
    caller: None,
    execute_mode: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO", "json")
    bridge = KnxNatsBridge(monkeypatch, answer={"outcome": "rejected", "reason": "tunnel_down"})
    result = await _write(DIMMER, 30)

    assert result.is_error is False
    assert (result.data["outcome"], result.data["reason"]) == ("rejected", "tunnel_down")
    assert bridge.waits == []  # nothing was queued, so no telegram is waited for
    (line,) = _outcome_lines(capsys)
    assert (line["outcome"], line["reason"]) == ("rejected", "tunnel_down")


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        (nats_module.NoRespondersError("knx.command.1.3.2"), "no_responders"),
        (TimeoutError(), "timeout"),
    ],
)
async def test_a_write_knx_nats_bridge_does_not_answer_is_an_outcome_of_its_own(
    db_pool: None,
    caller: None,
    execute_mode: None,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    outcome: str,
) -> None:
    bridge = KnxNatsBridge(monkeypatch, answer=error)
    result = await _write(DIMMER, 30)
    assert result.is_error is False
    assert result.data["outcome"] == outcome
    assert bridge.waits == []
    assert bridge.still_subscribed == []


@pytest.mark.parametrize(
    ("name", "value", "sent"),
    [
        ("Lighting.GF.Kitchen.Switch", True, "true"),
        (DIMMER, 30, "30"),
        ("Sensors.GF.LivingRoom.Temperature", 21.5, "21.5"),
    ],
)
async def test_the_value_reaches_knx_nats_bridge_as_the_json_it_was_given(
    db_pool: None,
    caller: None,
    execute_mode: None,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    value: bool | float,
    sent: str,
) -> None:
    """knx-nats-bridge encodes without coercion: a switch takes ``true``, never ``1``."""
    bridge = KnxNatsBridge(monkeypatch, answer={"outcome": "rejected", "reason": "tunnel_down"})
    await _write(name, value)
    assert json.dumps(bridge.commands[0]["payload"]["value"]) == sent


async def test_a_write_that_fails_on_the_way_is_an_error_and_still_leaves_its_record(
    db_pool: None,
    caller: None,
    execute_mode: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """NATS gone is the bridge's own failure, but the command may have left."""
    configure_logging("INFO", "json")
    bridge = KnxNatsBridge(monkeypatch, answer=RuntimeError("connection closed"))
    with pytest.raises(ToolError):
        await _write(DIMMER, 30)

    (line,) = _outcome_lines(capsys)
    assert (line["ga"], line["value"], line["outcome"]) == ("1/3/2", 30, "error")
    assert "connection closed" in line["reason"]
    assert bridge.still_subscribed == []


async def test_a_value_of_another_kind_is_never_read_as_a_boolean(
    db_pool: None, caller: None, execute_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The value is written as the policy gateway saw it: ``"on"`` is no ``true``."""
    bridge = KnxNatsBridge(monkeypatch, answer={"outcome": "accepted"})
    async with Client(server.mcp) as client:
        result = await client.call_tool(
            "write_knx",
            {"name": "Lighting.GF.Kitchen.Switch", "value": "on"},
            raise_on_error=False,
        )
    assert result.is_error is True
    assert bridge.commands == []


async def test_the_null_of_an_address_without_a_telegram_is_no_value_to_write(
    db_pool: None, caller: None, execute_mode: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``get_current_knx`` shows such an address with ``value: null``; an undo must not write it."""
    bridge = KnxNatsBridge(monkeypatch, answer={"outcome": "accepted"})
    async with Client(server.mcp) as client:
        result = await client.call_tool(
            "write_knx",
            {"name": "Climate.1F.Bathroom.Heating.Setpoint", "value": None},
            raise_on_error=False,
        )
    assert result.is_error is True
    assert "validation errors for call[write_knx]\nvalue." in result.content[0].text
    assert bridge.commands == []
