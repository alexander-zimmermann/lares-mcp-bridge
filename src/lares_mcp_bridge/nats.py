"""NATS access: live "current state" reads from JetStream, and one request with its answer.

The MCP tools read the last retained message per subject straight from
JetStream (`get_last_msg`, no consumer/ack required) — no projector, no Redis.
A key-value bucket is read the same way, one direct get per key. The KNX
write tool sends its write command as a core request, and listens on
a subject while it waits for the telegram that confirms it. This module owns a
single shared connection (opened in the app lifespan, like the DB pool) and
normalises every NATS message into a small `StateMsg` so the tool layer never
touches nats-py types directly.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import nats
import nats.errors
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from nats.js.errors import KeyNotFoundError, NotFoundError
from nats.js.kv import KeyValue
from opentelemetry import propagate

from .config import Settings
from .logging_setup import get_logger

log = get_logger(__name__)

# A single shared connection + JetStream context, opened once in the lifespan.
_nc: NATSClient | None = None
_js: JetStreamContext | None = None
# The key-value buckets read so far, opened once per connection
_buckets: dict[str, KeyValue] = {}

# Trailing fractional seconds beyond microsecond precision — NATS server times
# carry nanoseconds, which datetime.fromisoformat() cannot parse.
_NANOS_RE = re.compile(r"(\.\d{6})\d+")


@dataclass(frozen=True)
class StateMsg:
    """One NATS message reduced to what the live tools need."""

    subject: str
    data: bytes
    ts: datetime  # tz-aware UTC; JetStream stored time, or receipt time on a subscription


async def _on_disconnect() -> None:
    log.warning("nats_disconnected")


async def _on_reconnect() -> None:
    log.info("nats_reconnected")


async def _on_closed() -> None:
    log.warning("nats_closed")


async def _on_error(err: Exception) -> None:
    # nats.py's own callback would log a traceback per reconnect attempt
    log.warning("nats_error", error=str(err))


async def init(settings: Settings) -> None:
    """Open the shared connection. Idempotent — a no-op once connected."""
    global _nc, _js
    if _nc is not None and _nc.is_connected:
        return
    kwargs: dict[str, Any] = {
        "servers": settings.nats_servers_list,
        "name": "lares-mcp-bridge",
        "max_reconnect_attempts": -1,
        "reconnect_time_wait": 2,
        "connect_timeout": 10,
        "disconnected_cb": _on_disconnect,
        "reconnected_cb": _on_reconnect,
        "closed_cb": _on_closed,
        "error_cb": _on_error,
    }
    if settings.nats_nkey_seed_file:
        kwargs["nkeys_seed"] = settings.nats_nkey_seed_file
    _nc = await nats.connect(**kwargs)
    _js = _nc.jetstream()
    _buckets.clear()
    log.info("nats_connected", servers=settings.nats_servers_list)


async def close() -> None:
    """Drain and drop the shared connection."""
    global _nc, _js
    if _nc is not None:
        with contextlib.suppress(Exception):
            await _nc.drain()
        _nc = None
        _js = None
        _buckets.clear()


async def healthcheck() -> bool:
    return _nc is not None and _nc.is_connected


def _require_js() -> JetStreamContext:
    if _js is None:
        raise RuntimeError("NATS not initialised — call init() first")
    return _js


def _require_nc() -> NATSClient:
    if _nc is None:
        raise RuntimeError("NATS not initialised — call init() first")
    return _nc


async def last_msg(stream: str, subject: str) -> StateMsg | None:
    """Last retained message for an exact subject, or None if the stream holds none."""
    js = _require_js()
    try:
        raw = await js.get_last_msg(stream, subject)
    except NotFoundError:
        return None
    return StateMsg(
        subject=raw.subject or subject,
        data=raw.data or b"",
        ts=_parse_ts(raw.time),
    )


async def kv_get(bucket: str, key: str) -> bytes | None:
    """What the key-value bucket ``bucket`` holds for ``key``, or None if it holds nothing."""
    kv = _buckets.get(bucket)
    if kv is None:
        kv = _buckets[bucket] = await _require_js().key_value(bucket)
    try:
        entry = await kv.get(key)
    except KeyNotFoundError:
        return None
    return entry.value or b""


async def tail(
    subject: str,
    duration_s: float,
    max_messages: int = 200,
    keep: Callable[[str], bool] | None = None,
) -> list[StateMsg]:
    """Collect live messages on ``subject`` for a bounded window via a core subscription.

    With ``keep``, a message is collected only when its subject passes; one
    that does not takes no place among ``max_messages``.
    """

    def kept(msg: StateMsg) -> bool:
        return keep is None or keep(msg.subject)

    out: list[StateMsg] = []
    loop = asyncio.get_running_loop()
    deadline = loop.time() + duration_s
    async with listen(subject) as messages:
        while len(out) < max_messages:
            msg = await messages.first(kept, deadline - loop.time())
            if msg is None:
                break
            out.append(msg)
    return out


class NoRespondersError(Exception):
    """Nobody listens on the subject a request went to."""


async def request(subject: str, data: bytes, *, timeout: float) -> bytes:
    """Send one core request and return the reply's payload.

    The current trace travels in the headers, so whoever answers continues
    it. Raises ``NoRespondersError`` when nobody listens on ``subject`` and
    ``TimeoutError`` when no reply came within ``timeout`` seconds.
    """
    nc = _require_nc()
    headers: dict[str, str] = {}
    propagate.inject(headers)
    try:
        reply = await nc.request(subject, data, timeout=timeout, headers=headers)
    except nats.errors.NoRespondersError as exc:
        raise NoRespondersError(subject) from exc
    return reply.data


class Listener:
    """The messages a subscription opened by ``listen()`` receives."""

    def __init__(self, queue: asyncio.Queue[StateMsg]) -> None:
        self._queue = queue

    async def first(self, wanted: Callable[[StateMsg], bool], timeout: float) -> StateMsg | None:
        """The first message ``wanted`` accepts, or None when ``timeout`` seconds pass without one.

        Counts from the subscription on: a message that arrived before the
        call is still found.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while (remaining := deadline - loop.time()) > 0:
            try:
                msg = await asyncio.wait_for(self._queue.get(), timeout=remaining)
            except TimeoutError:
                break
            if wanted(msg):
                return msg
        return None


@contextlib.asynccontextmanager
async def listen(subject: str) -> AsyncIterator[Listener]:
    """Subscribe ``subject`` on core NATS for the length of the block.

    What arrives after the block is dropped: the subscription ends with it.
    """
    nc = _require_nc()
    queue: asyncio.Queue[StateMsg] = asyncio.Queue()

    async def _on_message(msg: Any) -> None:
        await queue.put(StateMsg(subject=msg.subject, data=msg.data or b"", ts=datetime.now(UTC)))

    sub = await nc.subscribe(subject, cb=_on_message)
    try:
        yield Listener(queue)
    finally:
        with contextlib.suppress(Exception):
            await sub.unsubscribe()


def _parse_ts(value: str | datetime | None) -> datetime:
    """Parse a NATS RFC3339 timestamp (nanosecond precision) into tz-aware UTC."""
    if value is None:
        return datetime.now(UTC)
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    text = _NANOS_RE.sub(r"\1", value.strip().replace("Z", "+00:00"))
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return datetime.now(UTC)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
