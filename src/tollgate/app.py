"""The gateway's HTTP app: one MCP endpoint in front of many servers."""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from . import __version__
from .config import GatewayConfig
from .jsonrpc import (
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    RpcError,
    error_response,
    result_response,
)
from .registry import ToolRegistry
from .upstream import Upstream, UpstreamError, unavailable

log = logging.getLogger(__name__)


class Gateway:
    def __init__(self, config: GatewayConfig, client: httpx.AsyncClient):
        self.config = config
        self.client = client
        upstreams = [Upstream(u, client, config.protocol_version) for u in config.upstreams]
        self.registry = ToolRegistry(upstreams, config.separator)

    async def handle(self, method: str, params: dict[str, Any]) -> Any:
        if method == "ping":
            return {}
        if method == "initialize":
            # Kept for clients on pre-2026-07-28 revisions, which still handshake.
            return {
                "protocolVersion": params.get("protocolVersion", self.config.protocol_version),
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "tollgate", "version": __version__},
            }
        if method == "tools/list":
            tools, failed = await self.registry.list_tools()
            result: dict[str, Any] = {"tools": tools}
            if failed:
                result["_meta"] = {"tollgate/unavailableUpstreams": failed}
            return result
        if method == "tools/call":
            name = params.get("name")
            if not isinstance(name, str):
                raise RpcError(INVALID_PARAMS, "tools/call requires a string 'name'")
            upstream, tool = self.registry.resolve(name)
            forwarded = {**params, "name": tool}
            try:
                return await upstream.rpc("tools/call", forwarded)
            except UpstreamError as exc:
                log.warning("tools/call %s failed: %s", name, exc)
                raise unavailable(exc) from exc
        raise RpcError(METHOD_NOT_FOUND, f"Method not found: {method}")


def create_app(config: GatewayConfig, client: httpx.AsyncClient | None = None) -> FastAPI:
    owns_client = client is None
    http = client or httpx.AsyncClient(limits=httpx.Limits(max_connections=200, max_keepalive_connections=50))
    gateway = Gateway(config, http)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        if owns_client:
            await http.aclose()

    app = FastAPI(title="Tollgate", version=__version__, lifespan=lifespan)
    app.state.gateway = gateway

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/mcp")
    async def mcp(request: Request) -> Response:
        try:
            body = json.loads(await request.body())
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JSONResponse(error_response(None, RpcError(PARSE_ERROR, "Parse error")))

        if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or not isinstance(body.get("method"), str):
            return JSONResponse(error_response(None, RpcError(INVALID_REQUEST, "Invalid Request")))

        if "id" not in body:  # notification: acknowledge, nothing to return
            return Response(status_code=202)

        req_id = body["id"]
        params = body.get("params") or {}
        if not isinstance(params, dict):
            return JSONResponse(error_response(req_id, RpcError(INVALID_PARAMS, "params must be an object")))

        try:
            result = await gateway.handle(body["method"], params)
        except RpcError as err:
            return JSONResponse(error_response(req_id, err))
        except Exception:  # never leak a stack trace to the agent
            log.exception("unhandled error for %s", body["method"])
            return JSONResponse(error_response(req_id, RpcError(-32603, "Internal error")))
        return JSONResponse(result_response(req_id, result))

    return app
