from __future__ import annotations

import httpx
import pytest

from mock_servers.server import create_mock_app, orders_server
from tollgate.app import create_app
from tollgate.jsonrpc import INVALID_PARAMS, METHOD_NOT_FOUND, PARSE_ERROR, UPSTREAM_UNAVAILABLE
from tollgate.upstream import _parse_sse

from .conftest import SECRET, RoutingTransport, auth_header, make_config, rpc
from .fakes import FakeAuditSink, FakePinStore


async def test_tools_list_aggregates_and_namespaces(gateway_client):
    resp = await rpc(gateway_client, "tools/list")
    names = sorted(t["name"] for t in resp["result"]["tools"])
    assert names == ["orders__lookup_order", "payments__refund_order"]
    assert "_meta" not in resp["result"]


async def test_tools_call_routes_to_right_upstream(gateway_client, mocks):
    resp = await rpc(gateway_client, "tools/call",
                     {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 49.99}})
    assert resp["result"]["isError"] is False
    assert "Refund of $49.99" in resp["result"]["content"][0]["text"]
    assert mocks["payments"].state["refunds"] == [{"order_id": 9281, "amount": 49.99}]


async def test_tool_level_error_is_passed_through(gateway_client):
    resp = await rpc(gateway_client, "tools/call", {"name": "orders__lookup_order", "arguments": {"order_id": 1}})
    assert resp["result"]["isError"] is True


@pytest.mark.parametrize("name", ["nope", "unknown__tool", "orders__", "__lookup_order"])
async def test_unknown_tool(gateway_client, name):
    resp = await rpc(gateway_client, "tools/call", {"name": name, "arguments": {}})
    assert resp["error"]["code"] == INVALID_PARAMS


async def test_upstream_jsonrpc_error_passthrough(gateway_client):
    # Namespace exists, tool does not: the upstream itself rejects it.
    resp = await rpc(gateway_client, "tools/call", {"name": "orders__missing", "arguments": {}})
    assert resp["error"]["code"] == INVALID_PARAMS
    assert "missing" in resp["error"]["message"]


async def test_down_upstream_is_isolated(redis):
    # payments has no app behind it: connections are refused.
    upstream_http = httpx.AsyncClient(transport=RoutingTransport({"orders": create_mock_app(orders_server())}))
    app = create_app(make_config(), SECRET, client=upstream_http, redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        listed = await rpc(client, "tools/list")
        assert [t["name"] for t in listed["result"]["tools"]] == ["orders__lookup_order"]
        assert listed["result"]["_meta"]["tollgate/unavailableUpstreams"] == ["payments"]

        called = await rpc(client, "tools/call", {"name": "payments__refund_order",
                                                  "arguments": {"order_id": 9281, "amount": 5}})
        assert called["error"]["code"] == UPSTREAM_UNAVAILABLE
    await upstream_http.aclose()


async def test_notification_gets_202(gateway_client):
    resp = await gateway_client.post("/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"},
                                     headers=auth_header())
    assert resp.status_code == 202


async def test_parse_error(gateway_client):
    resp = await gateway_client.post("/mcp", content=b"{not json", headers=auth_header())
    assert resp.json()["error"]["code"] == PARSE_ERROR


async def test_unknown_method(gateway_client):
    resp = await rpc(gateway_client, "resources/list")
    assert resp["error"]["code"] == METHOD_NOT_FOUND


async def test_ping_and_initialize(gateway_client):
    assert (await rpc(gateway_client, "ping"))["result"] == {}
    init = await rpc(gateway_client, "initialize", {"protocolVersion": "2025-11-25"})
    assert init["result"]["serverInfo"]["name"] == "tollgate"


def test_sse_response_parsing():
    stream = (
        'event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress","params":{}}\n\n'
        'event: message\ndata: {"jsonrpc":"2.0","id":7,"result":{"ok":true}}\n\n'
    )
    assert _parse_sse(stream, 7) == {"jsonrpc": "2.0", "id": 7, "result": {"ok": True}}
    assert _parse_sse(stream, 8) is None


def test_config_rejects_separator_in_name():
    with pytest.raises(ValueError):
        make_config(upstreams=[{"name": "bad__name", "urls": ["http://x/mcp"]}])
