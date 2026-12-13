"""The same Redis code against a real Redis (docker compose up -d redis).

Skipped when no Redis is reachable at 127.0.0.1:6379. Uses database 15 and
empties it, so it never touches data in the default database.
"""

from __future__ import annotations

import httpx
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from tollgate.app import create_app

from .conftest import SECRET, FakeClock, RoutingTransport, make_config, post_rpc, rpc
from .fakes import FakeAuditSink, FakePinStore

REDIS_URL = "redis://127.0.0.1:6379/15"
REFUND = {"name": "payments__refund_order", "arguments": {"order_id": 9281, "amount": 49.99}}


@pytest.fixture
async def real_redis():
    r = Redis.from_url(REDIS_URL)
    try:
        await r.ping()
    except (RedisConnectionError, OSError):
        await r.aclose()
        pytest.skip("no Redis at 127.0.0.1:6379 (run: docker compose up -d redis)")
    await r.flushdb()
    yield r
    await r.flushdb()
    await r.aclose()


@pytest.fixture
async def client(real_redis, upstream_apps):
    upstream_http = httpx.AsyncClient(transport=RoutingTransport(upstream_apps))
    app = create_app(make_config(), SECRET, client=upstream_http, clock=FakeClock(), redis=real_redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate") as c:
        yield c
    await upstream_http.aclose()


async def test_idempotency_on_real_redis(client, mocks):
    first = await rpc(client, "tools/call", REFUND, idem_key="k")
    second = await rpc(client, "tools/call", REFUND, idem_key="k")
    assert first["result"] == second["result"]
    assert len(mocks["payments"].state["refunds"]) == 1


async def test_rate_limit_lua_on_real_redis(client):
    lookup = {"name": "orders__lookup_order", "arguments": {"order_id": 9281}}
    statuses = [(await post_rpc(client, "tools/call", lookup, agent="limited-bot")).status_code for _ in range(3)]
    assert statuses == [200, 200, 429]
