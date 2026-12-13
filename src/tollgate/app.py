"""The gateway's HTTP app: one MCP endpoint in front of many servers."""

from __future__ import annotations

import json
import logging
import math
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError

from . import __version__
from .auth import AuthError, Authenticator
from .breaker import Clock
from .config import GatewayConfig
from .db import DB_ERRORS, PostgresPinStore
from .jsonrpc import (
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    STATE_STORE_UNAVAILABLE,
    UNAUTHENTICATED,
    RpcError,
    error_response,
    result_response,
)
from .idempotency import IdempotencyStore, fingerprint, replay
from .pins import PinChecker, PinStore
from .policy import Policy
from .ratelimit import RateLimited, RateLimiter
from .registry import ToolRegistry
from .upstream import Upstream, UpstreamError, to_rpc_error

log = logging.getLogger(__name__)

LOCK_MARGIN_S = 5  # extra time on an idempotency key's in-progress marker
MAX_IDEMPOTENCY_KEY_LEN = 255


class Gateway:
    def __init__(self, config: GatewayConfig, client: httpx.AsyncClient, jwt_secret: str, clock: Clock,
                 redis: Redis, pin_store: PinStore):
        self.config = config
        self.client = client
        upstreams = [Upstream(u, client, config.protocol_version, clock) for u in config.upstreams]
        self.registry = ToolRegistry(upstreams, config.separator, PinChecker(pin_store))
        self.auth = Authenticator(jwt_secret, config.auth.issuer, config.auth.audience)
        self.policy = Policy({name: a.allow for name, a in config.agents.items()})
        limits = {name: a.rate_limit for name, a in config.agents.items() if a.rate_limit}
        self.limiter = RateLimiter(redis, limits)
        self.idempotency = IdempotencyStore(redis, config.idempotency_ttl_s)

    async def handle(self, agent: str, method: str, params: dict[str, Any], idem_key: str | None = None) -> Any:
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
            result: dict[str, Any] = {"tools": self.policy.filter_tools(agent, tools)}
            if failed:
                result["_meta"] = {"tollgate/unavailableUpstreams": failed}
            return result
        if method == "tools/call":
            return await self.call_tool(agent, params, idem_key)
        raise RpcError(METHOD_NOT_FOUND, f"Method not found: {method}")

    async def call_tool(self, agent: str, params: dict[str, Any], idem_key: str | None) -> Any:
        name = params.get("name")
        if not isinstance(name, str):
            raise RpcError(INVALID_PARAMS, "tools/call requires a string 'name'")
        if not self.policy.is_allowed(agent, name):
            # Same error as a tool that doesn't exist, so agents can't probe
            # for hidden tools. The real reason goes to the log.
            log.warning("agent %s denied %s by policy", agent, name)
            raise RpcError(INVALID_PARAMS, f"Unknown tool: {name}")
        await self.limiter.check(agent)  # raises RateLimited
        upstream, tool = self.registry.resolve(name)
        await self.registry.check_callable(upstream, tool)  # listed, and its pin matches

        if idem_key is None:
            try:
                return await self._forward(upstream, tool, params)
            except UpstreamError as exc:
                raise to_rpc_error(exc) from exc

        fp = fingerprint(name, params.get("arguments"))
        lock_ttl_s = math.ceil(upstream.cfg.timeout_s * len(upstream.replicas)) + LOCK_MARGIN_S
        saved = await self.idempotency.claim(agent, idem_key, fp, lock_ttl_s)
        if saved is not None:
            log.info("agent %s: replayed saved response for Idempotency-Key %s", agent, idem_key)
            return replay(saved)

        try:
            result = await self._forward(upstream, tool, params)
        except UpstreamError as exc:
            err = to_rpc_error(exc)
            if exc.maybe_executed:  # may have run: never let a retry run it again
                await self.idempotency.save(agent, idem_key, fp, {"error": err.to_dict()})
            else:                   # certainly didn't run: let a retry try again
                await self.idempotency.release(agent, idem_key)
            raise err from exc
        except RpcError as err:     # the server answered with an error: save it like a result
            await self.idempotency.save(agent, idem_key, fp, {"error": err.to_dict()})
            raise
        await self.idempotency.save(agent, idem_key, fp, {"result": result})
        return result

    async def _forward(self, upstream: Upstream, tool: str, params: dict[str, Any]) -> Any:
        retry_safe = self.registry.is_retry_safe(upstream, tool)
        try:
            return await upstream.rpc("tools/call", {**params, "name": tool}, retry_safe=retry_safe)
        except UpstreamError as exc:
            log.warning("tools/call %s__%s failed: %s", upstream.name, tool, exc)
            raise


def create_app(
    config: GatewayConfig,
    jwt_secret: str,
    client: httpx.AsyncClient | None = None,
    clock: Clock = time.monotonic,
    redis: Redis | None = None,
    pin_store: PinStore | None = None,
) -> FastAPI:
    """Build the app. Tests pass in their own client, clock and stores;
    otherwise the real ones are created from the config."""
    owns_client = client is None
    http = client or httpx.AsyncClient(limits=httpx.Limits(max_connections=200, max_keepalive_connections=50))
    owns_redis = redis is None
    store = redis or Redis.from_url(config.redis_url)
    owns_pins = pin_store is None
    pins = pin_store or PostgresPinStore(config.postgres_dsn)
    gateway = Gateway(config, http, jwt_secret, clock, store, pins)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        # Fail at startup, not on the first tool call.
        if owns_redis:
            await store.ping()
        if owns_pins:
            await pins.start()
        yield
        if owns_client:
            await http.aclose()
        if owns_redis:
            await store.aclose()
        if owns_pins:
            await pins.close()

    app = FastAPI(title="Tollgate", version=__version__, lifespan=lifespan)
    app.state.gateway = gateway

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/mcp")
    async def mcp(request: Request) -> Response:
        # Authenticate before reading the body: unknown callers get nothing.
        try:
            agent = gateway.auth.agent_id(request.headers.get("authorization"))
        except AuthError as exc:
            log.info("rejected request: %s", exc)
            return JSONResponse(
                error_response(None, RpcError(UNAUTHENTICATED, "Unauthorized")),
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )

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

        idem_key = request.headers.get("idempotency-key")
        if idem_key is not None and not 0 < len(idem_key) <= MAX_IDEMPOTENCY_KEY_LEN:
            return JSONResponse(error_response(req_id, RpcError(
                INVALID_REQUEST, f"Idempotency-Key must be 1-{MAX_IDEMPOTENCY_KEY_LEN} characters")))

        try:
            result = await gateway.handle(agent, body["method"], params, idem_key)
        except RateLimited as err:
            return JSONResponse(
                error_response(req_id, err),
                status_code=429,
                headers={"Retry-After": str(err.retry_after_s)},
            )
        except RpcError as err:
            return JSONResponse(error_response(req_id, err))
        except (RedisError, *DB_ERRORS):  # fail closed: limits, idempotency and pins can't be checked
            log.exception("state store unavailable for %s", body["method"])
            return JSONResponse(error_response(req_id, RpcError(STATE_STORE_UNAVAILABLE, "Gateway state store unavailable")))
        except Exception:  # never leak a stack trace to the agent
            log.exception("unhandled error for %s", body["method"])
            return JSONResponse(error_response(req_id, RpcError(-32603, "Internal error")))
        return JSONResponse(result_response(req_id, result))

    return app
