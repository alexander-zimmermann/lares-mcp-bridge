"""The KNX write tool: one value onto one group address, named as the catalog names it.

The tool decides nothing. The policy gateway decided the call before it
arrived, and a person approved it on a card. What is left is the catalog
lookup for the address and the datapoint type, the previous value for an
undo, the write itself, and one log line that says how it ended: the record
of the write, also when the write fails on the way.

The previous value is the last telegram of the ``-Status`` datapoint that
reports on the written one (:mod:`.roles`); a datapoint without one, such as
a scene, has none.
"""

from __future__ import annotations

import json
from typing import Any, Literal

from psycopg import sql

from .. import db, visibility
from .. import nats as nats_module
from ..config import WriteKnxMode
from ..logging_setup import get_logger
from .roles import device_of, status_sibling
from .telegrams import last_telegram

log = get_logger(__name__)

Outcome = Literal["shadow", "confirmed", "unconfirmed", "rejected", "no_responders", "timeout"]

# How long knx-nats-bridge has to answer a write command
REQUEST_TIMEOUT_SECONDS: float = 5
# How long its telegram may take from the queue onto the bus after it accepted one
ECHO_TIMEOUT_SECONDS: float = 10

# The source address of every telegram knx-nats-bridge sends itself
_BRIDGE_SOURCE = "0.0.0"

_NO_STATE = "no state"
_SHADOW_NOTE = "allowed, not executed (shadow mode)"

# The written name and the other datapoints of its device, the visible ones
_DATAPOINTS_SQL = sql.SQL(
    "SELECT ga, name, dpt FROM ga_catalog WHERE (name = %s OR starts_with(name, %s)) AND {visible}"
).format(visible=db.visible("ga"))


async def write_knx(name: str, value: bool | int | float, *, mode: WriteKnxMode) -> dict[str, Any]:
    """Write ``value`` to the group address named ``name``, or in shadow mode say it would.

    A name the catalog does not show is ``unknown_name``, a refusal.
    """
    datapoints = {
        row["name"]: row
        for row in await db.lookup(
            "write_knx",
            "ga_catalog",
            _DATAPOINTS_SQL,
            (name, f"{device_of(name)}.", visibility.visible_addresses()),
        )
    }
    if name not in datapoints:
        raise ValueError(f"unknown_name: {name!r}; take the name from a read tool")
    ga, dpt = datapoints[name]["ga"], datapoints[name]["dpt"]
    previous = await _previous_value(name, datapoints)

    def record(outcome: str, reason: str | None) -> None:
        # The context adds the person, the route and the trace.
        log.info(
            "write_knx_outcome",
            name=name,
            ga=ga,
            dpt=dpt,
            value=value,
            previous_value=previous and previous["value"],
            previous_ga=previous and previous["ga"],
            previous_at=previous and previous["as_of"],
            outcome=outcome,
            reason=reason,
        )

    outcome: Outcome
    reason: str | None
    if mode == "shadow":
        outcome, reason = "shadow", None
    else:
        try:
            outcome, reason = await _send(ga, dpt, value)
        except BaseException as exc:
            # The command may have left: the record says so before the failure travels on.
            record("error", repr(exc))
            raise
    record(outcome, reason)

    reply: dict[str, Any] = {"outcome": outcome}
    if outcome == "shadow":
        reply["note"] = _SHADOW_NOTE
    if reason is not None:
        reply["reason"] = reason
    return reply | {
        "name": name,
        "ga": ga,
        "value": value,
        "previous_value": previous or _NO_STATE,
    }


async def _send(ga: str, dpt: str, value: bool | int | float) -> tuple[Outcome, str | None]:
    """Send the write command for ``ga`` and wait for the telegram that confirms it.

    The telegrams of the address are subscribed before the command leaves, so
    one that is on the bus before the reply is back still counts. Accepted
    means queued; confirmed means knx-nats-bridge's own telegram was seen.
    """
    command = json.dumps({"value": value, "dpt": dpt}).encode()
    async with nats_module.listen(_subject(ga)) as telegrams:
        try:
            answer = json.loads(
                await nats_module.request(
                    _command_subject(ga), command, timeout=REQUEST_TIMEOUT_SECONDS
                )
            )
        except nats_module.NoRespondersError:
            return "no_responders", None
        except TimeoutError:
            return "timeout", None
        if answer["outcome"] != "accepted":
            return "rejected", answer["reason"]
        echo = await telegrams.first(_sent_by_the_bridge, ECHO_TIMEOUT_SECONDS)
    return ("confirmed" if echo is not None else "unconfirmed"), None


def _sent_by_the_bridge(telegram: nats_module.StateMsg) -> bool:
    return bool(json.loads(telegram.data)["source"] == _BRIDGE_SOURCE)


async def _previous_value(
    name: str, datapoints: dict[str, dict[str, Any]]
) -> dict[str, Any] | None:
    """What the status datapoint of ``name`` last said, with its address and time."""
    status = status_sibling(name, datapoints)
    if status is None:
        return None
    ga = datapoints[status]["ga"]
    telegram = await last_telegram(ga)
    if telegram is None:
        return None
    return {"value": telegram.value, "ga": ga, "as_of": telegram.at.isoformat()}


def _subject(ga: str) -> str:
    """The subject knx-nats-bridge publishes the telegrams of ``ga`` on."""
    return "knx." + ga.replace("/", ".")


def _command_subject(ga: str) -> str:
    """The subject knx-nats-bridge takes a write command for ``ga`` on."""
    return "knx.command." + ga.replace("/", ".")
