"""In-process test wiring: the gateway and mock upstreams run as ASGI apps,
connected through a routing transport, so tests need no network or ports."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from mock_servers.server import create_mock_app, orders_server, payments_server
from tollgate.app import create_app
from tollgate.config import GatewayConfig


class RoutingTransport(httpx.AsyncBaseTransport):
    """Dispatches requests to ASGI apps by hostname; unknown hosts are 'down'."""

    def __init__(self, apps: dict[str, Any]):
        self.transports = {host: httpx.ASGITransport(app=app) for host, app in apps.items()}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        transport = self.transports.get(request.url.host)
        if transport is None:
            raise httpx.ConnectError("connection refused", request=request)
        return await transport.handle_async_request(request)


def make_config(**overrides: Any) -> GatewayConfig:
    data = {
        "upstreams": [
            {"name": "orders", "urls": ["http://orders/mcp"]},
            {"name": "payments", "urls": ["http://payments/mcp"]},
        ]
    }
    data.update(overrides)
    return GatewayConfig.model_validate(data)


@pytest.fixture
def mocks():
    return {"orders": orders_server(), "payments": payments_server()}


@pytest.fixture
def upstream_apps(mocks):
    return {name: create_mock_app(srv) for name, srv in mocks.items()}


@pytest.fixture
async def gateway_client(upstream_apps):
    upstream_http = httpx.AsyncClient(transport=RoutingTransport(upstream_apps))
    app = create_app(make_config(), client=upstream_http)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://tollgate") as client:
        yield client
    await upstream_http.aclose()


async def rpc(client: httpx.AsyncClient, method: str, params: dict | None = None, req_id: int = 1) -> dict:
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        body["params"] = params
    resp = await client.post("/mcp", json=body)
    assert resp.status_code == 200, resp.text
    return resp.json()
