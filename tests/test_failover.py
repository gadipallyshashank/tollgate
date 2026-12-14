"""Replicas, circuit breakers and failover, through the whole gateway.

Each upstream has two replicas, "-a" (primary) and "-b". They are separate
mock servers with separate state, so a refund that ran twice shows up as one
refund on each.
"""

from __future__ import annotations

import httpx
import pytest
from opentelemetry.trace import NoOpTracer

from mock_servers.server import create_mock_app, orders_server, payments_server
from tollgate.app import create_app
from tollgate.config import UpstreamConfig
from tollgate.jsonrpc import UPSTREAM_OUTCOME_UNKNOWN, UPSTREAM_UNAVAILABLE
from tollgate.upstream import Upstream

from .conftest import SECRET, RoutingTransport, make_config, rpc
from .fakes import FakeAuditSink, FakePinStore

TIMEOUT_S = 0.2
SLOW = {"mode": "slow", "delay_s": 1.0}  # longer than TIMEOUT_S
FAIL = {"mode": "fail", "delay_s": 0.0}
REFUND = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 49.99}}
LOOKUP = {"name": "orders__lookup_order", "arguments": {"order_id": 9281}}


def upstream(name: str, **extra) -> dict:
    return {"name": name, "urls": [f"http://{name}-a/mcp", f"http://{name}-b/mcp"], "timeout_s": TIMEOUT_S,
            "breaker": {"failure_threshold": 2, "reset_timeout_s": 10}, **extra}


@pytest.fixture
def servers():
    return {"orders-a": orders_server(), "orders-b": orders_server(),
            "payments-a": payments_server(), "payments-b": payments_server()}


@pytest.fixture
def transport(servers):
    return RoutingTransport({host: create_mock_app(srv) for host, srv in servers.items()})


async def make_client(transport, clock, redis, orders_extra=None):
    config = make_config(upstreams=[upstream("orders", **(orders_extra or {})), upstream("payments")])
    app = create_app(config, SECRET, client=httpx.AsyncClient(transport=transport), clock=clock, redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate")


@pytest.fixture
async def client(transport, clock, redis):
    async with await make_client(transport, clock, redis) as c:
        yield c


def refunds(servers, host):
    return len(servers[host].state["refunds"])


async def test_primary_down_fails_over_even_for_side_effects(client, transport, servers):
    transport.down.add("payments-a")  # connection refused: the request never arrived
    resp = await rpc(client, "tools/call", REFUND)
    assert resp["result"]["isError"] is False
    assert (refunds(servers, "payments-a"), refunds(servers, "payments-b")) == (0, 1)


async def test_timeout_on_side_effect_does_not_fail_over(client, servers):
    servers["payments-a"].fault = SLOW  # runs the refund, then answers too late
    resp = await rpc(client, "tools/call", REFUND)
    assert resp["error"]["code"] == UPSTREAM_OUTCOME_UNKNOWN
    assert (refunds(servers, "payments-a"), refunds(servers, "payments-b")) == (1, 0)  # no double refund


async def test_5xx_on_side_effect_does_not_fail_over(client, servers):
    servers["payments-a"].fault = FAIL
    resp = await rpc(client, "tools/call", REFUND)
    assert resp["error"]["code"] == UPSTREAM_OUTCOME_UNKNOWN
    assert refunds(servers, "payments-b") == 0


async def test_timeout_on_read_only_tool_fails_over(client, servers):
    await rpc(client, "tools/list")  # learns lookup_order's readOnlyHint
    servers["orders-a"].fault = SLOW
    resp = await rpc(client, "tools/call", LOOKUP)
    assert resp["result"]["isError"] is False


async def test_first_call_lists_tools_so_hints_are_known(client, servers, transport):
    # No tools/list from the agent yet: the gateway lists (and pin-checks) the
    # server itself before the first call, so lookup_order's readOnlyHint is
    # known and the timed-out call may fail over.
    servers["orders-a"].fault = SLOW
    resp = await rpc(client, "tools/call", LOOKUP)
    assert resp["result"]["isError"] is False
    assert transport.requests["orders-b"] == 2  # the listing, then the call


async def test_config_override_beats_server_hint(transport, clock, redis, servers):
    async with await make_client(transport, clock, redis, {"retry_safe": {"lookup_order": False}}) as client:
        await rpc(client, "tools/list")
        servers["orders-a"].fault = SLOW
        resp = await rpc(client, "tools/call", LOOKUP)
        assert resp["error"]["code"] == UPSTREAM_OUTCOME_UNKNOWN


async def test_all_replicas_down_is_unavailable_not_unknown(client, transport):
    transport.down.update({"payments-a", "payments-b"})
    resp = await rpc(client, "tools/call", REFUND)
    assert resp["error"]["code"] == UPSTREAM_UNAVAILABLE  # safe to retry: nothing ran


async def test_tools_list_survives_one_dead_replica(client, servers):
    servers["payments-a"].fault = FAIL
    resp = await rpc(client, "tools/list")
    assert len(resp["result"]["tools"]) == 2
    assert "_meta" not in resp["result"]


async def test_open_breaker_skips_primary_then_trial_recovers_it(client, transport, servers, clock):
    await rpc(client, "tools/list")
    transport.requests.clear()  # count only the calls below
    servers["orders-a"].fault = FAIL
    for _ in range(2):  # threshold is 2: these open orders-a's breaker
        assert "result" in await rpc(client, "tools/call", LOOKUP)
    assert transport.requests["orders-a"] == 2

    await rpc(client, "tools/call", LOOKUP)
    assert transport.requests["orders-a"] == 2  # skipped, no wasted request

    servers["orders-a"].fault = {"mode": "ok", "delay_s": 0.0}
    clock.now += 10  # reset timeout passes: one trial call goes to orders-a
    await rpc(client, "tools/call", LOOKUP)
    assert transport.requests["orders-a"] == 3
    before_b = transport.requests["orders-b"]
    await rpc(client, "tools/call", LOOKUP)  # trial worked: breaker closed, primary serves again
    assert transport.requests["orders-a"] == 4 and transport.requests["orders-b"] == before_b


async def test_connect_timeout_is_separate_and_capped(clock):
    seen = []

    class Capture(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            seen.append(request.extensions["timeout"])
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {}})

    async with httpx.AsyncClient(transport=Capture()) as http:
        for cfg, expected_connect in (({"timeout_s": 5, "connect_timeout_s": 0.25}, 0.25),
                                      ({"timeout_s": 0.1, "connect_timeout_s": 1.0}, 0.1)):
            up = Upstream(UpstreamConfig(name="x", urls=["http://x/mcp"], **cfg), lambda url: http, "2026-07-28", clock,
                          NoOpTracer())
            await up.rpc("ping")
            assert seen[-1]["connect"] == expected_connect
            assert seen[-1]["read"] == cfg["timeout_s"]


async def test_each_replica_gets_its_own_connection_pool(redis):
    # A bulkhead: requests stuck connecting to a dead replica must not use up
    # the connections that failover to the healthy replica needs.
    config = make_config(upstreams=[{"name": "orders", "urls": ["http://a/mcp", "http://b/mcp"]}],
                         http_clients=4, upstream_connections=16)
    app = create_app(config, SECRET, redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    a, b = (r.client for r in app.state.gateway.registry._upstreams["orders"].replicas)
    assert a is not b
    assert len(a.clients) == len(b.clients) == 4
    assert a.clients[0]._transport._pool._max_connections == 4  # 16 connections over 4 clients
    for pool in (a, b):
        await pool.aclose()
