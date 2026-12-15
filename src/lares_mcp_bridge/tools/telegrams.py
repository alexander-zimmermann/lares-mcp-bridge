"""The last telegram of a KNX group address.

NATS copies every telegram of stream ``KNX`` into the key-value bucket
``knx``, one key per address, and keeps the last one without an age limit,
which the stream has. A telegram's time is its own ``ts``, when
knx-nats-bridge saw it on the bus: the bucket's stamp is the time of the
copy.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .. import nats as nats_module

_BUCKET = "knx"


@dataclass(frozen=True)
class Telegram:
    """One telegram as knx-nats-bridge published it."""

    payload: dict[str, Any]
    value: Any
    at: datetime  # tz-aware, when it was on the bus


async def last_telegram(ga: str) -> Telegram | None:
    """The last telegram of ``ga`` (``main/middle/sub``), or None if the bucket holds none.

    A value that is no telegram is the bridge's failure, never a ``ValueError``:
    that one says the caller's arguments were refused.
    """
    data = await nats_module.kv_get(_BUCKET, ga.replace("/", "."))
    if data is None:
        return None
    try:
        payload = json.loads(data)
        return Telegram(
            payload=payload, value=payload["value"], at=datetime.fromisoformat(payload["ts"])
        )
    except (ValueError, KeyError, TypeError) as exc:
        raise RuntimeError(f"bucket {_BUCKET} holds no telegram for {ga}: {exc!r}") from exc
