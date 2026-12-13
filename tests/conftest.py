"""In-process test wiring: the gateway and mock upstreams run as ASGI apps,
connected through a routing transport, so tests need no network or ports."""

from __future__ import annotations

import asyncio
from collections import Counter
from typing import Any

import fakeredis
import httpx
import pytest
from fakeredis import aioredis

from mock_servers.server import create_mock_app, orders_server, payments_server
from tollgate.app import create_app
from tollgate.config import GatewayConfig
from .fakes import FakeAuditSink, FakePinStore
from tollgate.tokens import mint

SECRET = "test-secret-that-is-at-least-32-bytes-long"


class RoutingTransport(httpx.AsyncBaseTransport):
    """Dispatches requests to ASGI apps by hostname.

    Unknown hosts, and hosts added to `down`, refuse connections. Read timeouts
    are enforced (httpx's ASGI transport ignores them), `requests` counts the
    requests each host received, and `headers` keeps their headers.
    """

    def __init__(self, apps: dict[str, Any]):
        self.transports = {host: httpx.ASGITransport(app=app) for host, app in apps.items()}
        self.down: set[str] = set()
        self.requests: Counter[str] = Counter()
        self.headers: dict[str, list[httpx.Headers]] = {}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        transport = self.transports.get(host)
        if transport is None or host in self.down:
            raise httpx.ConnectError("connection refused", request=request)
        self.requests[host] += 1
        self.headers.setdefault(host, []).append(request.headers)
        timeout = request.extensions.get("timeout", {}).get("read")
        try:
            async with asyncio.timeout(timeout):  # not wait_for: see the note in tollgate/audit.py
                return await transport.handle_async_request(request)
        except TimeoutError:
            raise httpx.ReadTimeout("read timed out", request=request) from None


class FakeClock:
    """A clock tests move by hand, so circuit-breaker tests never sleep."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make_config(**overrides: Any) -> GatewayConfig:
    data = {
        "upstreams": [
            {"name": "orders", "urls": ["http://orders/mcp"]},
            {"name": "payments", "urls": ["http://payments/mcp"]},
        ],
        "agents": {
            "tester": {"allow": ["*"]},
            "readonly-bot": {"allow": ["orders__*"]},
            "limited-bot": {"allow": ["*"], "rate_limit": {"per_minute": 600, "burst": 2}},  # 10/s
        },
    }
    data.update(overrides)
    return GatewayConfig.model_validate(data)


def token(agent: str = "tester", **overrides: Any) -> str:
    args = {"secret": SECRET, "issuer": "tollgate-dev", "audience": "tollgate"} | overrides
    return mint(agent=agent, **args)


def auth_header(agent: str = "tester") -> dict[str, str]:
    return {"Authorization": f"Bearer {token(agent)}"}


@pytest.fixture
def mocks():
    return {"orders": orders_server(), "payments": payments_server()}


@pytest.fixture
def upstream_apps(mocks):
    return {name: create_mock_app(srv) for name, srv in mocks.items()}


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
async def redis():
    """An in-memory Redis (with Lua), private to one test."""
    r = aioredis.FakeRedis(server=fakeredis.FakeServer())
    yield r
    await r.aclose()


@pytest.fixture
async def gateway_client(upstream_apps, clock, redis):
    upstream_http = httpx.AsyncClient(transport=RoutingTransport(upstream_apps))
    app = create_app(make_config(), SECRET, client=upstream_http, clock=clock, redis=redis, pin_store=FakePinStore(), audit_sink=FakeAuditSink())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate") as client:
        yield client
    await upstream_http.aclose()


async def post_rpc(client: httpx.AsyncClient, method: str, params: dict | None = None,
                   agent: str = "tester", req_id: int = 1, idem_key: str | None = None) -> httpx.Response:
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        body["params"] = params
    headers = auth_header(agent)
    if idem_key is not None:
        headers["Idempotency-Key"] = idem_key
    return await client.post("/mcp", json=body, headers=headers)


async def rpc(client: httpx.AsyncClient, method: str, params: dict | None = None,
              agent: str = "tester", req_id: int = 1, idem_key: str | None = None) -> dict:
    resp = await post_rpc(client, method, params, agent, req_id, idem_key)
    assert resp.status_code == 200, resp.text
    return resp.json()
