"""What a catalog channel is to its device: its state, an order sent to it, or a reading.

The house names every channel ``Function.Device.Datapoint``. A ``-Status``
datapoint is the state of its device; a datapoint it reports on (the same
datapoint without the suffix, or one that extends it with a dash:
``Dimmen-Absolut`` for ``Dimmen-Status``) is a command; everything else is a
reading. Which datapoints a device has comes from the catalog, so a lone
``Dimmen-Absolut`` still knows it is a command.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Literal

Role = Literal["status", "command", "reading"]

_STATUS_SUFFIX = "-Status"
_ANOMALY_SUFFIX = "-Anomalie"


def device_of(name: str) -> str:
    """The device part of a catalog name: everything before the datapoint."""
    return name.rpartition(".")[0]


def classify(names: Iterable[str], catalog_names: Iterable[str]) -> dict[str, Role]:
    """The role of each name, judged against the datapoints its device has in the catalog."""
    datapoints: dict[str, set[str]] = {}
    for name in catalog_names:
        device, _, datapoint = name.rpartition(".")
        datapoints.setdefault(device, set()).add(datapoint)

    roles: dict[str, Role] = {}
    for name in names:
        device, _, datapoint = name.rpartition(".")
        if datapoint.endswith(_STATUS_SUFFIX):
            roles[name] = "status"
        elif datapoint.endswith(_ANOMALY_SUFFIX):
            roles[name] = "reading"
        elif _status_of(datapoint, datapoints.get(device, ())) is not None:
            roles[name] = "command"
        else:
            roles[name] = "reading"
    return roles


def status_sibling(name: str, catalog_names: Iterable[str]) -> str | None:
    """The catalog name of the ``-Status`` datapoint that reports on the command ``name``.

    None for a name that is no command: a status, a reading, or a datapoint
    its device reports no state for, such as a scene.
    """
    device, _, datapoint = name.rpartition(".")
    if datapoint.endswith((_STATUS_SUFFIX, _ANOMALY_SUFFIX)):
        return None
    siblings = [other.rpartition(".")[2] for other in catalog_names if device_of(other) == device]
    status = _status_of(datapoint, siblings)
    return None if status is None else f"{device}.{status}"


def _status_of(datapoint: str, device_datapoints: Iterable[str]) -> str | None:
    """The ``-Status`` datapoint of a device that reports on ``datapoint``; the closest wins."""
    bases = [
        point.removesuffix(_STATUS_SUFFIX)
        for point in device_datapoints
        if point.endswith(_STATUS_SUFFIX)
    ]
    reported = [base for base in bases if datapoint == base or datapoint.startswith(base + "-")]
    return max(reported, key=len) + _STATUS_SUFFIX if reported else None
