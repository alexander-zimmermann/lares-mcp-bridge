"""The hidden list: the group addresses the policy gateway hides from a model.

Some of the house is not a topic for a model, whoever drives it: the alarm
system, the video analytics. The policy gateway publishes which group
addresses that covers, each with its reason, and this module holds that list
against the catalog. What a tool may show is the catalog without the list, a
positive list: an address the catalog does not know is hidden too, so a
catalog import in progress fails closed.

The read tools use it in three ways. A statement over a source with group
addresses binds ``visible_addresses()`` to ``db.visible()``. A tool that reads NATS
asks ``visible()`` per address. A call that names a hidden address answers
with ``hidden_answer()``: a status and the rule's reason, as an ordinary result. A
list drops hidden rows without a word.

The first fetch is part of the start: without a list the bridge does not come
up. After it ``refresh_forever()`` reads list and catalog again every minute.
A refresh that fails keeps the last list and warns. The policy gateway
publishes a list only while it holds its catalog: an answer without one is a
failed fetch, an empty list says that nothing is hidden.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import httpx
from opentelemetry.instrumentation.utils import suppress_instrumentation

from . import db
from . import metrics as metrics_module
from .config import Settings
from .logging_setup import get_logger

log = get_logger(__name__)

# Where the policy gateway publishes the list, as a map from address to reason
_HIDDEN_LIST_PATH = "/v1/data/lares/policy/hidden"
_TIMEOUT_SECONDS = 5.0
REFRESH_SECONDS: float = 60

# The reason a named address gets that the catalog does not know; the model reads it
_UNKNOWN_REASON = "the catalog does not know this address"


@dataclass(frozen=True)
class _Snapshot:
    """One fetch of list and catalog, swapped in whole."""

    hidden: dict[str, str]
    visible: frozenset[str]
    addresses: list[str]


_client: httpx.AsyncClient | None = None
_snapshot: _Snapshot | None = None


async def init(settings: Settings) -> None:
    """Open the client and fetch the first list; without one the start fails.

    Needs the read pool, for the catalog.
    """
    global _client
    if _client is None:
        _client = httpx.AsyncClient(
            base_url=settings.policy_gateway_url.rstrip("/"), timeout=_TIMEOUT_SECONDS
        )
    try:
        snapshot = await _load()
    except Exception as exc:
        raise RuntimeError(f"hidden_list_unavailable: {exc}") from exc
    log.info(
        "hidden_list_ready",
        url=settings.policy_gateway_url,
        hidden=len(snapshot.hidden),
        visible=len(snapshot.addresses),
    )


async def close() -> None:
    """Close the client and drop the list."""
    global _client, _snapshot
    _snapshot = None
    if _client is not None:
        await _client.aclose()
        _client = None


async def refresh() -> None:
    """Fetch list and catalog again; a failure keeps what is there and warns."""
    try:
        await _load()
    except Exception as exc:
        log.warning("hidden_list_refresh_failed", error=str(exc))


async def refresh_forever() -> None:
    """Refresh every minute until cancelled; the lifespan runs it as a task."""
    while True:
        await asyncio.sleep(REFRESH_SECONDS)
        await refresh()


async def _load() -> _Snapshot:
    global _snapshot
    # Every minute and no bridge call: no trace, like the readiness probe.
    with suppress_instrumentation():
        hidden = await _fetch_hidden()
        catalog = await db.catalog_addresses()
    visible = catalog - hidden.keys()
    _snapshot = _Snapshot(hidden=hidden, visible=visible, addresses=sorted(visible))
    return _snapshot


async def _fetch_hidden() -> dict[str, str]:
    if _client is None:
        raise RuntimeError("the hidden list is not initialised: call init() first")
    response = await _client.get(_HIDDEN_LIST_PATH)
    response.raise_for_status()
    body = response.json()
    result = body.get("result") if isinstance(body, dict) else None
    if not isinstance(result, dict) or not all(
        isinstance(address, str) and isinstance(reason, str) for address, reason in result.items()
    ):
        raise ValueError("the policy gateway's answer is no map from address to reason")
    return result


def _require() -> _Snapshot:
    if _snapshot is None:
        raise RuntimeError("the hidden list is not loaded: call init() first")
    return _snapshot


def visible(ga: str) -> bool:
    """Whether a tool may show ``ga``: the catalog knows it and the list does not hide it."""
    return ga in _require().visible


def visible_addresses() -> list[str]:
    """Every visible address: the parameter ``db.visible()`` binds."""
    return _require().addresses


def hidden_answer(tool: str, ga: str) -> dict[str, Any]:
    """What ``tool`` answers a call that names the hidden ``ga``; counted and logged."""
    reason = _require().hidden.get(ga, _UNKNOWN_REASON)
    metrics_module.get().read_hidden.labels(tool=tool).inc()
    # The context carries who asked.
    log.info("read_hidden", tool=tool, ga=ga)
    return {"status": "hidden", "ga": ga, "reason": reason}
