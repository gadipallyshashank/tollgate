"""Client for one upstream MCP server over Streamable HTTP."""

from __future__ import annotations

import itertools
import json
from typing import Any

import httpx

from .config import UpstreamConfig
from .jsonrpc import UPSTREAM_UNAVAILABLE, RpcError


class UpstreamError(Exception):
    """The upstream could not be reached or returned an unusable response."""


class Upstream:
    """Sends JSON-RPC requests to one MCP server.

    Milestone 1 uses only the primary URL. Replica failover and circuit
    breaking arrive in Milestone 3, so this version is the experiment's baseline.
    """

    _ids = itertools.count(1)

    def __init__(self, cfg: UpstreamConfig, client: httpx.AsyncClient, protocol_version: str):
        self.cfg = cfg
        self.name = cfg.name
        self._client = client
        self._protocol_version = protocol_version

    async def rpc(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Send a request and return its JSON-RPC `result`.

        Raises RpcError if the upstream answered with a JSON-RPC error (passed
        through to the caller), or UpstreamError if it could not be reached.
        """
        req_id = next(self._ids)
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params
        url = self.cfg.urls[0]
        try:
            resp = await self._client.post(
                url,
                json=payload,
                headers={
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": self._protocol_version,
                },
                timeout=self.cfg.timeout_s,
            )
        except httpx.HTTPError as exc:
            raise UpstreamError(f"{self.name}: {type(exc).__name__}: {exc}") from exc

        if resp.status_code >= 500:
            raise UpstreamError(f"{self.name}: HTTP {resp.status_code}")

        message = _parse_body(resp, req_id)
        if message is None:
            raise UpstreamError(f"{self.name}: HTTP {resp.status_code} with no JSON-RPC response")
        if "error" in message:
            err = message["error"]
            raise RpcError(err.get("code", -32603), err.get("message", "upstream error"), err.get("data"))
        if "result" not in message:
            raise UpstreamError(f"{self.name}: response has neither result nor error")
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


def unavailable(exc: UpstreamError) -> RpcError:
    return RpcError(UPSTREAM_UNAVAILABLE, "upstream unavailable", {"detail": str(exc)})
