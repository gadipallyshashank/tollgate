"""The gateway's HTTP app: one MCP endpoint in front of many servers."""

from __future__ import annotations

import json
import logging
import math
import time
from contextlib import asynccontextmanager
from typing import Any, Callable

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from redis.asyncio import Redis
from redis.exceptions import RedisError

from . import __version__, tracing
from .audit import AuditEvent, AuditLog, AuditSink, outcome_for_error
from .auth import AuthError, Authenticator
from .breaker import Clock
from .config import GatewayConfig
from .db import DB_ERRORS, Database, PostgresAuditSink, PostgresPinStore
from .idempotency import IdempotencyStore, fingerprint, replay
from .jsonrpc import (
    INTERNAL_ERROR,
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
from .pins import PinChecker, PinStore
from .policy import Policy
from .ratelimit import RateLimited, RateLimiter
from .registry import ToolRegistry
from .upstream import ClientSet, HttpClient, Upstream, UpstreamError, to_rpc_error

log = logging.getLogger(__name__)

LOCK_MARGIN_S = 5  # extra time on an idempotency key's in-progress marker
MAX_IDEMPOTENCY_KEY_LEN = 255


class Gateway:
    def __init__(self, config: GatewayConfig, client_for: Callable[[str], HttpClient], jwt_secret: str, clock: Clock,
                 redis: Redis, pin_store: PinStore, audit_sink: AuditSink, tracer: trace.Tracer):
        self.config = config
        self.tracer = tracer
        upstreams = [Upstream(u, client_for, config.protocol_version, clock, tracer) for u in config.upstreams]
        self.registry = ToolRegistry(upstreams, config.separator, PinChecker(pin_store))
        self.auth = Authenticator(jwt_secret, config.auth.issuer, config.auth.audience)
        self.policy = Policy({name: a.allow for name, a in config.agents.items()})
        limits = {name: a.rate_limit for name, a in config.agents.items() if a.rate_limit}
        self.limiter = RateLimiter(redis, limits)
        self.idempotency = IdempotencyStore(redis, config.idempotency_ttl_s)
        self.audit = AuditLog(audit_sink)

    async def handle(self, agent: str, method: str, params: dict[str, Any], idem_key: str | None,
                     event: AuditEvent) -> Any:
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
            return await self.call_tool(agent, params, idem_key, event)
        raise RpcError(METHOD_NOT_FOUND, f"Method not found: {method}")

    async def call_tool(self, agent: str, params: dict[str, Any], idem_key: str | None,
                        event: AuditEvent) -> Any:
        name = params.get("name")
        if not isinstance(name, str):
            raise RpcError(INVALID_PARAMS, "tools/call requires a string 'name'")
        event.tool, event.arguments, event.idempotency_key = name, params.get("arguments"), idem_key
        if not self.policy.is_allowed(agent, name):
            # Same error as a tool that doesn't exist, so agents can't probe
            # for hidden tools. The audit log records the real reason.
            event.outcome = "denied"
            raise RpcError(INVALID_PARAMS, f"Unknown tool: {name}")
        with self.tracer.start_as_current_span("tollgate.rate_limit"):
            await self.limiter.check(agent)  # raises RateLimited
        upstream, tool = self.registry.resolve(name)
        event.upstream = upstream.name
        with self.tracer.start_as_current_span("tollgate.pin_check"):
            await self.registry.check_callable(upstream, tool)  # listed, and its pin matches

        if idem_key is None:
            try:
                return await self._forward(upstream, tool, params, event)
            except UpstreamError as exc:
                raise to_rpc_error(exc) from exc

        fp = fingerprint(name, params.get("arguments"))
        lock_ttl_s = math.ceil(upstream.cfg.timeout_s * len(upstream.replicas)) + LOCK_MARGIN_S
        with self.tracer.start_as_current_span("tollgate.idempotency_claim"):
            saved = await self.idempotency.claim(agent, idem_key, fp, lock_ttl_s)
        if saved is not None:
            log.info("agent %s: replayed saved response for Idempotency-Key %s", agent, idem_key)
            event.outcome = "replayed"
            return replay(saved)

        try:
            result = await self._forward(upstream, tool, params, event)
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

    async def _forward(self, upstream: Upstream, tool: str, params: dict[str, Any], event: AuditEvent) -> Any:
        retry_safe = self.registry.is_retry_safe(upstream, tool)
        try:
            result, event.replica = await upstream.rpc("tools/call", {**params, "name": tool}, retry_safe=retry_safe)
        except UpstreamError as exc:
            log.warning("tools/call %s__%s failed: %s", upstream.name, tool, exc)
            raise
        return result


def create_app(
    config: GatewayConfig,
    jwt_secret: str,
    client: httpx.AsyncClient | None = None,
    clock: Clock = time.monotonic,
    redis: Redis | None = None,
    pin_store: PinStore | None = None,
    audit_sink: AuditSink | None = None,
    tracer_provider: TracerProvider | None = None,
) -> FastAPI:
    """Build the app. Tests pass in their own client, clock, stores and tracer
    provider; otherwise the real ones are created from the config."""
    owns_provider = tracer_provider is None
    provider = tracer_provider or tracing.provider_from_config(config.otel)
    # Each replica URL gets its own connection pool (a bulkhead). With one pool
    # for all replicas, requests stuck connecting to a dead replica used up every
    # connection, and failover requests to the healthy replica queued behind them.
    pools: dict[str, ClientSet] = {}
    per_client = math.ceil(config.upstream_connections / config.http_clients)
    limits = httpx.Limits(max_connections=per_client, max_keepalive_connections=per_client)

    def client_for(url: str) -> HttpClient:
        if client is not None:  # tests: one client for everything
            return client
        if url not in pools:
            pools[url] = ClientSet([httpx.AsyncClient(limits=limits) for _ in range(config.http_clients)])
            if provider is not None:
                for c in pools[url].clients:
                    HTTPXClientInstrumentor.instrument_client(c, tracer_provider=provider)  # also forwards traceparent
        return pools[url]

    if client is not None and provider is not None:
        HTTPXClientInstrumentor.instrument_client(client, tracer_provider=provider)
    if provider is not None and owns_provider:  # Redis instrumentation patches the library globally: only for the real app
        from opentelemetry.instrumentation.redis import RedisInstrumentor
        RedisInstrumentor().instrument(tracer_provider=provider)
    owns_redis = redis is None
    store = redis or Redis.from_url(config.redis_url)
    db = Database(config.postgres_dsn) if pin_store is None or audit_sink is None else None
    pins = pin_store or PostgresPinStore(db)
    sink = audit_sink or PostgresAuditSink(db)
    gateway = Gateway(config, client_for, jwt_secret, clock, store, pins, sink, tracing.tracer_for(provider))

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        # Fail at startup, not on the first tool call.
        if owns_redis:
            await store.ping()
        if db is not None:
            await db.start()
        yield
        await gateway.audit.stop()  # write what's queued before the pool closes
        for pool in pools.values():
            await pool.aclose()
        if owns_redis:
            await store.aclose()
        if db is not None:
            await db.close()
        if provider is not None and owns_provider:
            provider.shutdown()  # export the spans still buffered

    app = FastAPI(title="Tollgate", version=__version__, lifespan=lifespan)
    app.state.gateway = gateway
    if provider is not None:
        FastAPIInstrumentor.instrument_app(app, tracer_provider=provider, excluded_urls="healthz")

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/mcp")
    async def mcp(request: Request) -> Response:
        started = time.perf_counter()
        event = AuditEvent()
        response = await handle_mcp(request, event)
        event.latency_ms = (time.perf_counter() - started) * 1000
        gateway.audit.record(event)
        response.headers["X-Request-Id"] = str(event.request_id)
        # Put the audit fields on the request's server span, so a trace and
        # its audit row can be matched by request id.
        span = trace.get_current_span()
        for key, value in ((tracing.REQUEST_ID, str(event.request_id)), (tracing.AGENT, event.agent),
                           (tracing.TOOL, event.tool), (tracing.OUTCOME, event.outcome)):
            if value is not None:
                span.set_attribute(key, value)
        return response

    def error(event: AuditEvent, req_id: Any, err: RpcError, outcome: str | None = None,
              status_code: int = 200, headers: dict[str, str] | None = None) -> JSONResponse:
        # An outcome set earlier (e.g. "denied", "replayed") is the real reason: keep it.
        event.outcome = event.outcome or outcome or outcome_for_error(err.code)
        event.error_code = err.code
        return JSONResponse(error_response(req_id, err), status_code=status_code, headers=headers)

    async def handle_mcp(request: Request, event: AuditEvent) -> Response:
        # Authenticate before reading the body: unknown callers get nothing.
        try:
            agent = gateway.auth.agent_id(request.headers.get("authorization"))
        except AuthError as exc:
            log.info("rejected request: %s", exc)
            return error(event, None, RpcError(UNAUTHENTICATED, "Unauthorized"), "unauthenticated",
                         401, {"WWW-Authenticate": "Bearer"})
        event.agent = agent

        try:
            body = json.loads(await request.body())
        except (json.JSONDecodeError, UnicodeDecodeError):
            return error(event, None, RpcError(PARSE_ERROR, "Parse error"), "invalid_request")

        if not isinstance(body, dict) or body.get("jsonrpc") != "2.0" or not isinstance(body.get("method"), str):
            return error(event, None, RpcError(INVALID_REQUEST, "Invalid Request"), "invalid_request")
        event.method = body["method"]

        if "id" not in body:  # notification: acknowledge, nothing to return
            event.outcome = "notification"
            return Response(status_code=202)

        req_id = body["id"]
        params = body.get("params") or {}
        if not isinstance(params, dict):
            return error(event, req_id, RpcError(INVALID_PARAMS, "params must be an object"), "invalid_request")

        idem_key = request.headers.get("idempotency-key")
        if idem_key is not None and not 0 < len(idem_key) <= MAX_IDEMPOTENCY_KEY_LEN:
            return error(event, req_id, RpcError(
                INVALID_REQUEST, f"Idempotency-Key must be 1-{MAX_IDEMPOTENCY_KEY_LEN} characters"), "invalid_request")

        try:
            result = await gateway.handle(agent, body["method"], params, idem_key, event)
        except RateLimited as err:
            return error(event, req_id, err, status_code=429, headers={"Retry-After": str(err.retry_after_s)})
        except RpcError as err:
            return error(event, req_id, err)
        except (RedisError, *DB_ERRORS):  # fail closed: limits, idempotency and pins can't be checked
            log.exception("state store unavailable for %s", body["method"])
            return error(event, req_id, RpcError(STATE_STORE_UNAVAILABLE, "Gateway state store unavailable"))
        except Exception:  # never leak a stack trace to the agent
            log.exception("unhandled error for %s", body["method"])
            return error(event, req_id, RpcError(INTERNAL_ERROR, "Internal error"), "internal_error")

        is_tool_error = isinstance(result, dict) and result.get("isError") is True
        event.outcome = event.outcome or ("tool_error" if is_tool_error else "ok")
        return JSONResponse(result_response(req_id, result))

    return app
