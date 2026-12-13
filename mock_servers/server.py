"""A minimal stateless MCP server over Streamable HTTP (JSON responses).

Each mock keeps deterministic in-memory state so experiments have ground
truth: e.g. the payments mock records every refund it executes, which is how
duplicate side effects are counted later.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Callable

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

Handler = Callable[[dict[str, Any]], dict[str, Any]]


@dataclass
class Tool:
    name: str
    description: str
    input_schema: dict[str, Any]
    handler: Handler

    def definition(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description, "inputSchema": self.input_schema}


@dataclass
class MockServer:
    name: str
    tools: dict[str, Tool] = field(default_factory=dict)
    state: dict[str, Any] = field(default_factory=dict)

    def add(self, tool: Tool) -> None:
        self.tools[tool.name] = tool


def text_result(payload: Any, is_error: bool = False) -> dict[str, Any]:
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return {"content": [{"type": "text", "text": text}], "isError": is_error}


def create_mock_app(server: MockServer) -> FastAPI:
    app = FastAPI(title=f"mock-{server.name}")
    app.state.server = server

    def rpc_error(req_id: Any, code: int, message: str) -> JSONResponse:
        return JSONResponse({"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}})

    @app.get("/_state")
    async def get_state() -> dict[str, Any]:
        return server.state

    @app.post("/mcp")
    async def mcp(request: Request) -> Response:
        body = await request.json()
        req_id = body.get("id")
        if req_id is None:
            return Response(status_code=202)
        method = body.get("method")
        params = body.get("params") or {}
        if method == "ping":
            result: dict[str, Any] = {}
        elif method == "tools/list":
            result = {"tools": [t.definition() for t in server.tools.values()]}
        elif method == "tools/call":
            tool = server.tools.get(params.get("name"))
            if tool is None:
                return rpc_error(req_id, -32602, f"Unknown tool: {params.get('name')}")
            result = tool.handler(params.get("arguments") or {})
        else:
            return rpc_error(req_id, -32601, f"Method not found: {method}")
        return JSONResponse({"jsonrpc": "2.0", "id": req_id, "result": result})

    return app


# ── The two mocks used throughout the project ────────────────────────────────

ORDERS = {
    9281: {"order_id": 9281, "customer": "C-104", "amount": 49.99, "status": "charged_twice"},
    9282: {"order_id": 9282, "customer": "C-221", "amount": 120.00, "status": "delivered"},
}


def orders_server() -> MockServer:
    srv = MockServer("orders")

    def lookup_order(args: dict[str, Any]) -> dict[str, Any]:
        order = ORDERS.get(args.get("order_id"))
        if order is None:
            return text_result(f"order {args.get('order_id')} not found", is_error=True)
        return text_result(order)

    srv.add(Tool(
        "lookup_order",
        "Look up an order by id.",
        {"type": "object", "properties": {"order_id": {"type": "integer"}}, "required": ["order_id"]},
        lookup_order,
    ))
    return srv


def payments_server() -> MockServer:
    srv = MockServer("payments", state={"refunds": []})

    def refund_order(args: dict[str, Any]) -> dict[str, Any]:
        order_id, amount = args.get("order_id"), args.get("amount")
        if not isinstance(order_id, int) or not isinstance(amount, (int, float)) or amount <= 0:
            return text_result("order_id (int) and positive amount are required", is_error=True)
        srv.state["refunds"].append({"order_id": order_id, "amount": amount})
        return text_result(f"Refund of ${amount:.2f} issued for order {order_id}")

    srv.add(Tool(
        "refund_order",
        "Refund an amount on an order. Side-effecting: every call issues a refund.",
        {
            "type": "object",
            "properties": {"order_id": {"type": "integer"}, "amount": {"type": "number"}},
            "required": ["order_id", "amount"],
        },
        refund_order,
    ))
    return srv


SERVERS = {"orders": orders_server, "payments": payments_server}
