"""Integration tests for the NATS layer against a real nats-server.

Unlike test_live_tools.py and test_write_knx.py (which stand in for
``lares_mcp_bridge.nats``), these exercise the actual nats-py API usage against
a throwaway ``nats`` container with JetStream enabled: ``get_last_msg``
parsing, the read of the key-value bucket NATS fills from stream ``KNX``, the
core-subscribe tail, and the write command of ``write_knx`` with the telegram
that confirms it, answered by a second connection in the place of
knx-nats-bridge.
"""

from __future__ import annotations

import asyncio
import json
import urllib.request
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import nats as natslib
import pytest
import pytest_asyncio
from nats.aio.msg import Msg
from nats.js.api import DiscardPolicy, StreamSource, SubjectTransform
from opentelemetry import trace
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from lares_mcp_bridge import nats as nats_module
from lares_mcp_bridge.config import Settings
from lares_mcp_bridge.tools import knx_write

from .support import GATEWAY_KEY, POLICY_GATEWAY_URL, SITE_FILE

NATS_IMAGE = "nats:2.15-alpine"

_TRACER = trace.get_tracer(__name__)


@dataclass(frozen=True)
class NatsServer:
    url: str
    # The server's own monitoring API: what it holds subscribed, per connection
    monitor_url: str


@pytest.fixture(scope="module")
def nats_server() -> Iterator[NatsServer]:
    container = (
        DockerContainer(NATS_IMAGE)
        .with_command("-js -m 8222")
        .with_exposed_ports(4222, 8222)
        .waiting_for(LogMessageWaitStrategy("Server is ready"))
    )
    container.start()
    try:
        host = container.get_container_host_ip()
        yield NatsServer(
            url=f"nats://{host}:{container.get_exposed_port(4222)}",
            monitor_url=f"http://{host}:{container.get_exposed_port(8222)}",
        )
    finally:
        container.stop()


@pytest.fixture(scope="module")
def nats_url(nats_server: NatsServer) -> str:
    return nats_server.url


# What NACK makes of the `KeyValue` resource lares declares: a bucket NATS fills itself.
_BUCKET_SOURCE = StreamSource(
    name="KNX",
    subject_transforms=[
        SubjectTransform(
            src="knx.*.*.*",
            dest="$KV.knx.{{wildcard(1)}}.{{wildcard(2)}}.{{wildcard(3)}}",
        )
    ],
)


@pytest_asyncio.fixture
async def seeded_nats(nats_url: str) -> AsyncIterator[str]:
    """Create the KNX stream and its bucket, seed two telegrams, then open our module connection."""
    seed = await natslib.connect(servers=[nats_url])
    js = seed.jetstream()
    # Three tokens, as lares declares the stream: a write command stays out of it.
    await js.add_stream(name="KNX", subjects=["knx.*.*.*"])
    await js.publish(
        "knx.1.2.3",
        json.dumps({"ga": "1/2/3", "value": 21.5, "ts": "2026-12-01T06:30:00.000000Z"}).encode(),
    )
    # The kitchen dimmer's status, which is the previous value of a write to the dimmer.
    await js.publish(
        "knx.1.3.3",
        json.dumps({"ga": "1/3/3", "value": 40, "ts": "2026-12-07T09:30:00.000000Z"}).encode(),
    )
    # Created after the telegrams: the bucket starts with what the stream holds.
    await js.add_stream(
        name="KV_knx",
        max_msgs_per_subject=1,
        discard=DiscardPolicy.NEW,
        allow_rollup_hdrs=True,
        deny_delete=True,
        allow_direct=True,
        sources=[_BUCKET_SOURCE],
    )
    deadline = asyncio.get_running_loop().time() + 5
    while (await js.stream_info("KV_knx")).state.messages < 2:
        assert asyncio.get_running_loop().time() < deadline, "the bucket was not filled"
        await asyncio.sleep(0.05)
    await seed.flush()
    await seed.close()

    settings = Settings(
        site_file=SITE_FILE,
        db_host="unused",
        db_name="unused",
        db_username="unused",
        db_password="unused",
        gateway_key=GATEWAY_KEY,
        policy_gateway_url=POLICY_GATEWAY_URL,
        nats_servers=nats_url,
    )
    await nats_module.init(settings)
    try:
        yield nats_url
    finally:
        await nats_module.close()


async def test_last_msg_round_trip(seeded_nats: str) -> None:
    msg = await nats_module.last_msg("KNX", "knx.1.2.3")
    assert msg is not None
    assert json.loads(msg.data)["value"] == 21.5
    assert msg.ts.tzinfo is not None  # tz-aware UTC parsed from the JetStream time


async def test_last_msg_missing_subject_returns_none(seeded_nats: str) -> None:
    assert await nats_module.last_msg("KNX", "knx.9.9.9") is None


async def test_kv_get_returns_the_last_telegram_of_an_address(seeded_nats: str) -> None:
    data = await nats_module.kv_get("knx", "1.2.3")
    assert data is not None
    assert json.loads(data) == {"ga": "1/2/3", "value": 21.5, "ts": "2026-12-01T06:30:00.000000Z"}


async def test_kv_get_on_an_address_without_a_telegram_is_none(seeded_nats: str) -> None:
    assert await nats_module.kv_get("knx", "9.9.9") is None


async def test_the_bucket_keeps_a_telegram_the_stream_no_longer_holds(seeded_nats: str) -> None:
    # The stream drops a telegram at its age limit; emptying it stands in for that.
    admin = await natslib.connect(servers=[seeded_nats])
    await admin.jetstream().purge_stream("KNX")
    await admin.close()
    assert await nats_module.last_msg("KNX", "knx.1.2.3") is None
    data = await nats_module.kv_get("knx", "1.2.3")
    assert data is not None
    assert json.loads(data)["value"] == 21.5


async def test_tail_collects_live_messages(seeded_nats: str) -> None:
    async def _publish_after_delay() -> None:
        await asyncio.sleep(0.3)
        pub = await natslib.connect(servers=[seeded_nats])
        await pub.publish("knx.1.2.4", json.dumps({"value": True}).encode())
        await pub.flush()
        await pub.close()

    publisher = asyncio.create_task(_publish_after_delay())
    msgs = await nats_module.tail("knx.1.2.4", duration_s=2.0, max_messages=10)
    await publisher
    assert any(json.loads(m.data).get("value") is True for m in msgs)


# =====================================================================
# write_knx: the write command and the telegram that confirms it
# =====================================================================

DIMMER = "Lighting.GF.Kitchen.Dim-Absolute"
_ECHO = json.dumps({"ga": "1/3/2", "value": 30, "source": "0.0.0"}).encode()


@dataclass
class _Seen:
    """What the connection in the place of knx-nats-bridge got and did."""

    commands: list[Msg]
    # Set once its telegram is on the address
    echoed: asyncio.Event


@asynccontextmanager
async def _knx_nats_bridge(
    url: str,
    *,
    answers: bool = True,
    echo_before_reply: bool = False,
    echo_after: float | None = None,
) -> AsyncIterator[_Seen]:
    """A connection in the place of knx-nats-bridge.

    It accepts every command. Its telegram on the address goes out before the
    reply, ``echo_after`` seconds after it, or never.
    """
    nc = await natslib.connect(servers=[url])
    seen = _Seen(commands=[], echoed=asyncio.Event())

    async def echo(subject: str) -> None:
        await nc.publish(subject, _ECHO)
        await nc.flush()
        seen.echoed.set()

    async def on_command(msg: Msg) -> None:
        seen.commands.append(msg)
        telegrams = msg.subject.replace("knx.command.", "knx.")
        if echo_before_reply:
            await echo(telegrams)
        if answers:
            await msg.respond(json.dumps({"outcome": "accepted"}).encode())
        if echo_after is not None:
            await asyncio.sleep(echo_after)
            await echo(telegrams)

    await nc.subscribe("knx.command.*.*.*", cb=on_command)
    await nc.flush()
    try:
        yield seen
    finally:
        await nc.close()


def _subscriptions_of_the_bridge(server: NatsServer) -> list[str]:
    """What the server holds subscribed for the bridge's connection."""
    with urllib.request.urlopen(f"{server.monitor_url}/connz?subs=1") as response:
        connections: list[dict[str, Any]] = json.load(response)["connections"]
    (bridge,) = [c for c in connections if c.get("name") == "lares-mcp-bridge"]
    return list(bridge.get("subscriptions_list", []))


async def test_a_write_command_arrives_with_its_trace_and_is_confirmed_by_the_telegram(
    seeded_nats: str, db_pool: None
) -> None:
    async with _knx_nats_bridge(seeded_nats, echo_after=0.2) as bridge:
        with _TRACER.start_as_current_span("tools/call write_knx") as call:
            out = await knx_write.write_knx(DIMMER, 30, mode="execute")

    assert out["outcome"] == "confirmed"
    assert out["previous_value"] == {
        "value": 40,
        "ga": "1/3/3",
        "as_of": "2026-12-07T09:30:00+00:00",
    }
    (command,) = bridge.commands
    assert command.subject == "knx.command.1.3.2"
    assert json.loads(command.data) == {"value": 30, "dpt": "5.001"}
    assert command.headers is not None
    _, trace_id, _, _ = command.headers["traceparent"].split("-")
    assert trace_id == f"{call.get_span_context().trace_id:032x}"


async def test_the_telegrams_are_subscribed_before_the_command_is_sent(
    seeded_nats: str, db_pool: None
) -> None:
    """A telegram on the bus before the reply is back still confirms the write."""
    async with _knx_nats_bridge(seeded_nats, echo_before_reply=True):
        out = await knx_write.write_knx(DIMMER, 30, mode="execute")
    assert out["outcome"] == "confirmed"


async def test_a_telegram_after_the_window_changes_nothing(
    seeded_nats: str,
    db_pool: None,
    nats_server: NatsServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(knx_write, "ECHO_TIMEOUT_SECONDS", 0.3)
    async with _knx_nats_bridge(seeded_nats, echo_after=0.8) as bridge:
        out = await knx_write.write_knx(DIMMER, 30, mode="execute")
        # Answered before the telegram came, and the address is unsubscribed by then.
        assert out["outcome"] == "unconfirmed"
        assert not bridge.echoed.is_set()
        deadline = asyncio.get_running_loop().time() + 0.4
        while "knx.1.3.2" in await asyncio.to_thread(_subscriptions_of_the_bridge, nats_server):
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.02)
        # The telegram comes, to nobody: the bridge's connection is as it was.
        await asyncio.wait_for(bridge.echoed.wait(), timeout=2)
        assert await nats_module.healthcheck()
        assert "knx.1.3.2" not in await asyncio.to_thread(_subscriptions_of_the_bridge, nats_server)


async def test_a_command_nobody_listens_for_ends_as_no_responders(
    seeded_nats: str, db_pool: None
) -> None:
    out = await knx_write.write_knx(DIMMER, 30, mode="execute")
    assert out["outcome"] == "no_responders"


async def test_a_command_nobody_answers_ends_as_timeout(
    seeded_nats: str, db_pool: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(knx_write, "REQUEST_TIMEOUT_SECONDS", 0.3)
    async with _knx_nats_bridge(seeded_nats, answers=False):
        out = await knx_write.write_knx(DIMMER, 30, mode="execute")
    assert out["outcome"] == "timeout"
