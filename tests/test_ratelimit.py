from __future__ import annotations

import pytest

from tollgate.jsonrpc import RATE_LIMITED
from tollgate.ratelimit import TokenBucket

from .conftest import post_rpc

LOOKUP = {"name": "orders__lookup_order", "arguments": {"order_id": 9281}}


def test_bucket_allows_burst_then_reports_wait():
    bucket = TokenBucket(rate_per_s=1.0, burst=2, now=0.0)
    assert bucket.take(0.0) == 0
    assert bucket.take(0.0) == 0
    assert bucket.take(0.0) == pytest.approx(1.0)  # empty: one token takes 1 s at 1/s


def test_bucket_refills_but_never_above_burst():
    bucket = TokenBucket(rate_per_s=1.0, burst=2, now=0.0)
    bucket.take(0.0)
    bucket.take(0.0)
    assert bucket.take(0.5) == pytest.approx(0.5)  # half a token back, half to go
    assert bucket.take(100.0) == 0                 # long idle: refilled, capped at 2
    assert bucket.take(100.0) == 0
    assert bucket.take(100.0) > 0


async def test_over_limit_gets_429_with_retry_after(gateway_client, clock):
    # limited-bot: 60 per minute (1 per second), burst 2.
    for _ in range(2):
        assert (await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")).status_code == 200
    resp = await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")
    assert resp.status_code == 429
    assert resp.headers["Retry-After"] == "1"
    assert resp.json()["error"]["code"] == RATE_LIMITED

    clock.now += 1.0  # one token refills
    assert (await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")).status_code == 200


async def test_rate_limited_call_never_reaches_upstream(gateway_client, mocks):
    refund = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 5}}
    statuses = [(await post_rpc(gateway_client, "tools/call", refund, agent="limited-bot")).status_code
                for _ in range(3)]
    assert statuses == [200, 200, 429]
    assert len(mocks["payments"].state["refunds"]) == 2


async def test_one_agents_limit_does_not_affect_another(gateway_client):
    for _ in range(3):
        await post_rpc(gateway_client, "tools/call", LOOKUP, agent="limited-bot")
    resp = await post_rpc(gateway_client, "tools/call", LOOKUP, agent="tester")  # no limit configured
    assert resp.status_code == 200


async def test_tools_list_is_not_rate_limited(gateway_client):
    for _ in range(5):
        assert (await post_rpc(gateway_client, "tools/list", agent="limited-bot")).status_code == 200
