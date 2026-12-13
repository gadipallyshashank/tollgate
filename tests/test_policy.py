from __future__ import annotations

from tollgate.jsonrpc import INVALID_PARAMS
from tollgate.policy import Policy

from .conftest import rpc


def test_patterns_and_deny_by_default():
    policy = Policy({"support-bot": ["orders__*", "payments__refund_order"]})
    assert policy.is_allowed("support-bot", "orders__lookup_order")
    assert policy.is_allowed("support-bot", "payments__refund_order")
    assert not policy.is_allowed("support-bot", "payments__delete_customer")
    assert not policy.is_allowed("unknown-bot", "orders__lookup_order")


def test_matching_is_case_sensitive():
    policy = Policy({"bot": ["payments__refund_order"]})
    assert not policy.is_allowed("bot", "PAYMENTS__refund_order")


async def test_tools_list_is_filtered_per_agent(gateway_client):
    resp = await rpc(gateway_client, "tools/list", agent="readonly-bot")
    assert [t["name"] for t in resp["result"]["tools"]] == ["orders__lookup_order"]


async def test_unlisted_agent_sees_no_tools(gateway_client):
    resp = await rpc(gateway_client, "tools/list", agent="stranger-bot")
    assert resp["result"]["tools"] == []


async def test_denied_call_looks_like_unknown_tool_and_never_reaches_upstream(gateway_client, mocks):
    resp = await rpc(gateway_client, "tools/call",
                     {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 5}},
                     agent="readonly-bot")
    assert resp["error"]["code"] == INVALID_PARAMS
    assert resp["error"]["message"] == "Unknown tool: payments__refund_order"
    assert mocks["payments"].state["refunds"] == []


async def test_allowed_call_goes_through(gateway_client):
    resp = await rpc(gateway_client, "tools/call",
                     {"name": "orders__lookup_order", "arguments": {"order_id": 9281}}, agent="readonly-bot")
    assert resp["result"]["isError"] is False
