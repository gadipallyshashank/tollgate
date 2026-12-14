"""Client for one upstream MCP server (one or more replicas) over Streamable HTTP."""

from __future__ import annotations

import itertools
import json
import logging
from typing import Any, Callable

import httpx
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode

from . import tracing
from .breaker import CircuitBreaker
from .config import UpstreamConfig
from .jsonrpc import UPSTREAM_OUTCOME_UNKNOWN, UPSTREAM_UNAVAILABLE, RpcError

log = logging.getLogger(__name__)

# Only these prove the request never reached the server: no connection was made.
NOT_DELIVERED = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)


class UpstreamError(Exception):
    """No usable response from the upstream.

    `maybe_executed` is False only when we know the request never arrived, so
    the tool did not run. After a timeout or a 5xx it may have run.
    """

    def __init__(self, message: str, maybe_executed: bool):
        super().__init__(message)
        self.maybe_executed = maybe_executed


class ClientSet:
    """Several httpx clients, used in turn, in place of one shared client.

    Benchmarks showed one httpx client slowing down as more requests wait on
    its connection pool at once: at 64 concurrent requests one client managed
    about a third of the throughput of the same load spread over 16 clients.
    """

    def __init__(self, clients: list[httpx.AsyncClient]):
        self.clients = clients
        self._next = itertools.cycle(clients)

    async def post(self, *args: Any, **kwargs: Any) -> httpx.Response:
        return await next(self._next).post(*args, **kwargs)

    async def aclose(self) -> None:
        for client in self.clients:
            await client.aclose()


HttpClient = httpx.AsyncClient | ClientSet


class Replica:
    def __init__(self, url: str, breaker: CircuitBreaker, client: HttpClient):
        self.url = url
        self.breaker = breaker
        self.client = client  # its own connection pool (see create_app)


class Upstream:
    """Sends JSON-RPC requests to one MCP server, failing over between replicas."""

    _ids = itertools.count(1)

    def __init__(self, cfg: UpstreamConfig, client_for: Callable[[str], HttpClient], protocol_version: str,
                 clock: Callable[[], float], tracer: trace.Tracer):
        """`client_for(url)` gives the HTTP client to use for a replica's URL."""
        self.cfg = cfg
        self.name = cfg.name
        self._protocol_version = protocol_version
        self._tracer = tracer
        b = cfg.breaker
        self.replicas = [Replica(url, CircuitBreaker(b.failure_threshold, b.reset_timeout_s, clock), client_for(url))
                         for url in cfg.urls]

    async def rpc(self, method: str, params: dict[str, Any] | None = None,
                  retry_safe: bool = False) -> tuple[dict[str, Any], int]:
        """Send a request, trying replicas in order. Returns (JSON-RPC `result`,
        index of the replica that served it).

        A replica whose breaker is open is skipped. After a failed connection we
        always try the next replica, since the request never arrived. After a
        timeout or 5xx the tool may already have run, so we only try the next
        replica if the call is `retry_safe` (read-only or idempotent).

        Raises RpcError if a replica answered with a JSON-RPC error (passed
        through to the caller), or UpstreamError if no replica gave a result.
        """
        with self._tracer.start_as_current_span(f"tollgate.upstream {method}") as span:
            span.set_attribute(tracing.UPSTREAM, self.name)
            errors: list[str] = []
            maybe_executed = False
            for i, replica in enumerate(self.replicas):
                label = f"{self.name}[{i}]"  # replica index, not URL: errors reach agents
                if not replica.breaker.allow():
                    errors.append(f"{label}: circuit open")
                    span.add_event("replica skipped: circuit open", {tracing.REPLICA: i})
                    continue
                with self._tracer.start_as_current_span(f"tollgate.attempt {label}") as attempt:
                    attempt.set_attribute(tracing.REPLICA, i)
                    attempt.set_attribute(tracing.BREAKER_STATE, replica.breaker.state)
                    try:
                        result = await self._send(replica, label, method, params)
                    except UpstreamError as exc:
                        replica.breaker.record_failure()
                        log.warning("%s %s failed on %s: %s", method, self.name, replica.url, exc)
                        attempt.set_status(Status(StatusCode.ERROR, str(exc)))
                        attempt.set_attribute(tracing.MAYBE_EXECUTED, exc.maybe_executed)
                        errors.append(str(exc))
                        maybe_executed = maybe_executed or exc.maybe_executed
                        if exc.maybe_executed and not retry_safe:
                            break  # another replica could run a side effect a second time
                        continue
                    except RpcError:
                        replica.breaker.record_success()  # it answered, so it is healthy
                        raise
                replica.breaker.record_success()
                if i > 0:
                    log.info("%s %s served by replica %d after failover", method, self.name, i)
                span.set_attribute(tracing.REPLICA, i)
                return result, i
            span.set_status(Status(StatusCode.ERROR, "; ".join(errors)))
            raise UpstreamError("; ".join(errors), maybe_executed)

    async def _send(self, replica: Replica, label: str, method: str, params: dict[str, Any] | None) -> dict[str, Any]:
        req_id = next(self._ids)
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params
        try:
            resp = await replica.client.post(
                replica.url,
                json=payload,
                headers={
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": self._protocol_version,
                },
                timeout=httpx.Timeout(self.cfg.timeout_s, connect=min(self.cfg.connect_timeout_s, self.cfg.timeout_s)),
            )
        except NOT_DELIVERED as exc:
            raise UpstreamError(f"{label}: {type(exc).__name__}", maybe_executed=False) from exc
        except httpx.HTTPError as exc:  # read timeout, dropped connection, ...
            raise UpstreamError(f"{label}: {type(exc).__name__}", maybe_executed=True) from exc

        if resp.status_code >= 500:
            raise UpstreamError(f"{label}: HTTP {resp.status_code}", maybe_executed=True)

        message = _parse_body(resp, req_id)
        if message is None:
            raise UpstreamError(f"{label}: HTTP {resp.status_code} with no JSON-RPC response", maybe_executed=True)
        if "error" in message:
            err = message["error"]
            raise RpcError(err.get("code", -32603), err.get("message", "upstream error"), err.get("data"))
        if "result" not in message:
            raise UpstreamError(f"{label}: response has neither result nor error", maybe_executed=True)
        return message["result"]


def _parse_body(resp: httpx.Response, req_id: int) -> dict[str, Any] | None:
    ctype = resp.headers.get("content-type", "")
    try:
        if ctype.startswith("text/event-stream"):
            return _parse_sse(resp.text, req_id)
        body = resp.json()
    except (json.JSONDecodeError, ValueError):
        return None
    return body if isinstance(body, dict) else None


def _parse_sse(text: str, req_id: int) -> dict[str, Any] | None:
    """Return the JSON-RPC response with our id from an SSE stream."""
    data_lines: list[str] = []
    for line in text.splitlines() + [""]:
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
        elif line == "" and data_lines:
            try:
                msg = json.loads("\n".join(data_lines))
            except json.JSONDecodeError:
                msg = None
            data_lines = []
            if isinstance(msg, dict) and msg.get("id") == req_id and ("result" in msg or "error" in msg):
                return msg
    return None


def to_rpc_error(exc: UpstreamError) -> RpcError:
    if exc.maybe_executed:
        return RpcError(UPSTREAM_OUTCOME_UNKNOWN,
                        "upstream failed after the request was sent; the tool may or may not have run",
                        {"detail": str(exc)})
    return RpcError(UPSTREAM_UNAVAILABLE, "upstream unavailable", {"detail": str(exc)})
