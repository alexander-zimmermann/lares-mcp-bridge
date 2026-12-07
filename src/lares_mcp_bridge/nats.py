"""NATS JetStream access for live "current state" reads.

The MCP tools read the last retained message per subject straight from
JetStream (`get_last_msg`, no consumer/ack required) — no projector, no Redis.
This module owns a single shared connection (opened in the app lifespan, like
the DB pool) and normalises every NATS message into a small `StateMsg` so the
tool layer never touches nats-py types directly.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import nats
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from nats.js.errors import NotFoundError

from .config import Settings
from .logging_setup import get_logger

log = get_logger(__name__)

# A single shared connection + JetStream context, opened once in the lifespan.
_nc: NATSClient | None = None
_js: JetStreamContext | None = None

# Trailing fractional seconds beyond microsecond precision — NATS server times
# carry nanoseconds, which datetime.fromisoformat() cannot parse.
_NANOS_RE = re.compile(r"(\.\d{6})\d+")


@dataclass(frozen=True)
class StateMsg:
    """One NATS message reduced to what the live tools need."""

    subject: str
    data: bytes
    ts: datetime  # tz-aware UTC; JetStream stored time (or receipt time for tails)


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
    log.info("nats_connected", servers=settings.nats_servers_list)


async def close() -> None:
    """Drain and drop the shared connection."""
    global _nc, _js
    if _nc is not None:
        with contextlib.suppress(Exception):
            await _nc.drain()
        _nc = None
        _js = None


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
    nc = _require_nc()
    queue: asyncio.Queue[Any] = asyncio.Queue()

    async def _on_message(msg: Any) -> None:
        await queue.put(msg)

    sub = await nc.subscribe(subject, cb=_on_message)
    out: list[StateMsg] = []
    loop = asyncio.get_running_loop()
    deadline = loop.time() + duration_s
    try:
        while len(out) < max_messages:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                msg = await asyncio.wait_for(queue.get(), timeout=remaining)
            except TimeoutError:  # nats.errors.TimeoutError subclasses the builtin
                break
            if keep is not None and not keep(msg.subject):
                continue
            out.append(StateMsg(subject=msg.subject, data=msg.data or b"", ts=datetime.now(UTC)))
    finally:
        with contextlib.suppress(Exception):
            await sub.unsubscribe()
    return out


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
