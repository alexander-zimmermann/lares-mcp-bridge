"""The hidden list: fetched from the policy gateway, held against the catalog.

The policy gateway's REST answer is a respx mock; the catalog is the seeded
one in the TimescaleDB container.
"""

from __future__ import annotations

import logging

import httpx
import pytest
import respx

from lares_mcp_bridge import db, visibility
from lares_mcp_bridge import metrics as metrics_module
from lares_mcp_bridge.config import Settings
from lares_mcp_bridge.logging_setup import configure_logging

from .support import HIDDEN_LIST, HIDDEN_REASON


async def test_visible_is_the_catalog_without_the_hidden_list(db_pool: None) -> None:
    assert visibility.visible("1/2/3") is True
    assert visibility.visible("14/0/1") is False
    assert "1/2/3" in visibility.visible_addresses()
    assert not set(HIDDEN_LIST) & set(visibility.visible_addresses())


async def test_an_address_the_catalog_does_not_know_is_hidden(db_pool: None) -> None:
    assert visibility.visible("9/9/9") is False
    assert "9/9/9" not in visibility.visible_addresses()


async def test_a_named_hidden_address_answers_with_the_rules_reason(db_pool: None) -> None:
    metrics_module.reset()
    assert visibility.hidden_answer("get_current_state", "14/0/1") == {
        "status": "hidden",
        "ga": "14/0/1",
        "reason": HIDDEN_REASON,
    }
    unknown = visibility.hidden_answer("get_current_state", "9/9/9")
    assert unknown["status"] == "hidden"
    assert unknown["reason"] == "the catalog does not know this address"
    counted = metrics_module.get().registry.get_sample_value(
        "lares_mcp_bridge_read_hidden_total", {"tool": "get_current_state"}
    )
    assert counted == 2


@pytest.mark.parametrize(
    "failure",
    [
        httpx.Response(503),
        httpx.Response(200, json={}),
        httpx.Response(200, json={"result": ["14/0/1"]}),
        httpx.ConnectError("connection refused"),
    ],
    ids=["unavailable", "no result", "not a mapping", "no connection"],
)
async def test_a_failed_refresh_keeps_the_last_list(
    db_pool: None, policy_gateway: respx.MockRouter, failure: httpx.Response | Exception
) -> None:
    policy_gateway["hidden"].mock(
        return_value=failure if isinstance(failure, httpx.Response) else None,
        side_effect=failure if isinstance(failure, Exception) else None,
    )
    await visibility.refresh()
    assert visibility.visible("14/0/1") is False
    assert visibility.visible("1/2/3") is True


async def test_an_empty_list_hides_nothing_the_catalog_knows(
    db_pool: None, policy_gateway: respx.MockRouter
) -> None:
    """The policy gateway publishes a list only while it holds its catalog: empty is an answer."""
    policy_gateway["hidden"].respond(json={"result": {}})
    await visibility.refresh()
    assert visibility.visible("14/0/1") is True
    assert visibility.visible("9/9/9") is False  # still unknown to the catalog


async def test_a_refresh_takes_the_new_list(
    db_pool: None, policy_gateway: respx.MockRouter
) -> None:
    policy_gateway["hidden"].respond(json={"result": {"18/2/0": "a person's presence"}})
    await visibility.refresh()
    assert visibility.visible("18/2/0") is False
    assert visibility.visible("14/0/1") is True
    assert visibility.hidden_answer("t", "18/2/0")["reason"] == "a person's presence"


@pytest.mark.parametrize(
    "answer", [httpx.Response(503), httpx.Response(200, json={})], ids=["503", "no list"]
)
async def test_the_first_fetch_has_to_succeed(
    settings: Settings, policy_gateway: respx.MockRouter, answer: httpx.Response
) -> None:
    policy_gateway["hidden"].mock(return_value=answer)
    await db.init_pool(settings)
    try:
        with pytest.raises(RuntimeError, match="hidden_list_unavailable"):
            await visibility.init(settings)
        with pytest.raises(RuntimeError, match="hidden list"):
            visibility.visible("1/2/3")
    finally:
        await visibility.close()
        await db.close_pool()


async def test_the_bridge_starts_on_an_empty_list(
    settings: Settings, policy_gateway: respx.MockRouter
) -> None:
    policy_gateway["hidden"].respond(json={"result": {}})
    await db.init_pool(settings)
    try:
        await visibility.init(settings)
        assert visibility.visible("14/0/1") is True
    finally:
        await visibility.close()
        await db.close_pool()


async def test_a_refresh_writes_no_log_line(
    db_pool: None, caplog: pytest.LogCaptureFixture
) -> None:
    """It runs every minute: httpx's request line would be 1 440 lines a day."""
    configure_logging("INFO", "json")
    with caplog.at_level(logging.INFO):
        await visibility.refresh()
    assert visibility.visible("14/0/1") is False  # it did fetch
    assert [record.getMessage() for record in caplog.records if record.name == "httpx"] == []
