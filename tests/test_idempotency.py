"""Idempotency keys, through the whole gateway, with (fake) Redis.

The payments mock records every refund it runs, so "refunded once" is checked
against what the tool server actually did.
"""

from __future__ import annotations

import asyncio

import fakeredis
import httpx
import pytest
from fakeredis import aioredis

from mock_servers.server import create_mock_app, orders_server, payments_server
from tollgate.app import create_app
from tollgate.jsonrpc import (
    IDEMPOTENCY_IN_PROGRESS,
    IDEMPOTENCY_KEY_REUSED,
    INVALID_REQUEST,
    STATE_STORE_UNAVAILABLE,
    UPSTREAM_OUTCOME_UNKNOWN,
    UPSTREAM_UNAVAILABLE,
)

from .conftest import SECRET, FakeClock, RoutingTransport, make_config, post_rpc, rpc
from .fakes import FakeAuditSink, FakePinStore

REFUND = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 49.99}}


@pytest.fixture
def payments():
    return payments_server()


@pytest.fixture
def transport(payments):
    return RoutingTransport({"orders": create_mock_app(orders_server()), "payments": create_mock_app(payments)})


@pytest.fixture
async def client(transport, redis):
    config = make_config(upstreams=[
        {"name": "orders", "urls": ["http://orders/mcp"]},
        {"name": "payments", "urls": ["http://payments/mcp"], "timeout_s": 0.2},
    ])
    app = create_app(config, SECRET, client=httpx.AsyncClient(transport=transport), clock=FakeClock(), redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate") as c:
        yield c


def refunds(payments) -> int:
    return len(payments.state["refunds"])


async def test_same_key_twice_refunds_once_and_returns_same_result(client, payments):
    first = await rpc(client, "tools/call", REFUND, idem_key="refund-9281")
    second = await rpc(client, "tools/call", REFUND, idem_key="refund-9281")
    assert first["result"] == second["result"]
    assert refunds(payments) == 1


async def test_without_a_key_every_call_runs(client, payments):
    await rpc(client, "tools/call", REFUND)
    await rpc(client, "tools/call", REFUND)
    assert refunds(payments) == 2


async def test_different_keys_run_separately(client, payments):
    await rpc(client, "tools/call", REFUND, idem_key="a")
    await rpc(client, "tools/call", REFUND, idem_key="b")
    assert refunds(payments) == 2


async def test_key_reused_for_different_arguments_is_refused(client, payments):
    await rpc(client, "tools/call", REFUND, idem_key="k")
    other = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 500}}
    resp = await rpc(client, "tools/call", other, idem_key="k")
    assert resp["error"]["code"] == IDEMPOTENCY_KEY_REUSED
    assert refunds(payments) == 1


async def test_keys_are_scoped_per_agent(client, payments):
    await rpc(client, "tools/call", REFUND, idem_key="k", agent="tester")
    resp = await rpc(client, "tools/call", REFUND, idem_key="k", agent="limited-bot")
    assert "result" in resp  # another agent's key never returns tester's result
    assert refunds(payments) == 2


async def test_concurrent_requests_with_same_key_run_once(client, payments):
    payments.fault = {"mode": "slow", "delay_s": 0.1}  # first call is still running when the second arrives
    first, second = await asyncio.gather(
        rpc(client, "tools/call", REFUND, idem_key="k"),
        rpc(client, "tools/call", REFUND, idem_key="k"),
    )
    codes = sorted([("result" in first), ("result" in second)])
    assert codes == [False, True]
    loser = first if "error" in first else second
    assert loser["error"]["code"] == IDEMPOTENCY_IN_PROGRESS
    assert refunds(payments) == 1


async def test_outcome_unknown_is_saved_so_a_retry_cannot_refund_twice(client, payments):
    await rpc(client, "tools/list")  # list while healthy, so the slow fault hits the call itself
    payments.fault = {"mode": "slow", "delay_s": 1.0}  # refunds, then answers after the 0.2 s timeout
    first = await rpc(client, "tools/call", REFUND, idem_key="k")
    assert first["error"]["code"] == UPSTREAM_OUTCOME_UNKNOWN
    payments.fault = {"mode": "ok", "delay_s": 0.0}
    retry = await rpc(client, "tools/call", REFUND, idem_key="k")
    assert retry["error"] == first["error"]  # same answer, and no second refund
    assert refunds(payments) == 1


async def test_call_that_never_arrived_is_released_so_a_retry_runs(client, transport, payments):
    transport.down.add("payments")
    first = await rpc(client, "tools/call", REFUND, idem_key="k")
    assert first["error"]["code"] == UPSTREAM_UNAVAILABLE
    transport.down.clear()
    retry = await rpc(client, "tools/call", REFUND, idem_key="k")
    assert "result" in retry
    assert refunds(payments) == 1


async def test_saved_response_expires_after_ttl(client, redis):
    await rpc(client, "tools/call", REFUND, idem_key="k")
    ttl = await redis.ttl("tollgate:idem:tester:k")
    assert 86000 < ttl <= 86400  # default: 24 hours


async def test_key_length_is_checked(client):
    resp = await rpc(client, "tools/call", REFUND, idem_key="x" * 256)
    assert resp["error"]["code"] == INVALID_REQUEST


async def test_redis_down_fails_closed(transport, payments):
    server = fakeredis.FakeServer()
    redis = aioredis.FakeRedis(server=server)
    app = create_app(make_config(), SECRET, client=httpx.AsyncClient(transport=transport), redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate") as client:
        server.connected = False
        resp = await post_rpc(client, "tools/call", REFUND, idem_key="k")
        assert resp.json()["error"]["code"] == STATE_STORE_UNAVAILABLE
    assert refunds(payments) == 0
