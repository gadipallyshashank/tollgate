"""Aggregates tools from all upstreams under namespaced names."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from .jsonrpc import INVALID_PARAMS, TOOL_BLOCKED, UPSTREAM_UNAVAILABLE, RpcError
from .pins import PinChecker
from .upstream import Upstream, UpstreamError

log = logging.getLogger(__name__)

MAX_PAGES = 50


class ToolRegistry:
    def __init__(self, upstreams: list[Upstream], separator: str, pins: PinChecker):
        self._upstreams = {u.name: u for u in upstreams}
        self._sep = separator
        self._pins = pins
        # From each upstream's last tools/list: the tools that passed the pin
        # check (name -> definition), and the names that were blocked.
        self._known: dict[str, dict[str, dict[str, Any]]] = {}
        self._blocked: dict[str, set[str]] = {}

    def public_name(self, upstream: str, tool: str) -> str:
        return f"{upstream}{self._sep}{tool}"

    async def list_tools(self) -> tuple[list[dict[str, Any]], list[str]]:
        """Fetch every upstream's tools concurrently.

        Returns (tools, failed_upstreams). One failing upstream does not hide
        the others' tools.
        """
        names = list(self._upstreams)
        results = await asyncio.gather(
            *(self._refresh(self._upstreams[n]) for n in names), return_exceptions=True
        )
        tools: list[dict[str, Any]] = []
        failed: list[str] = []
        for name, res in zip(names, results):
            if isinstance(res, BaseException):  # server down, or pins can't be checked: hide its tools
                log.warning("tools/list failed for %s: %s", name, res)
                failed.append(name)
                continue
            for tool in res:
                tools.append({**tool, "name": self.public_name(name, tool["name"])})
        return tools, failed

    async def _refresh(self, upstream: Upstream) -> list[dict[str, Any]]:
        """List one upstream's tools, check their pins, and remember the result."""
        listed = await self._list_one(upstream)
        blocked = await self._pins.check(upstream.name, listed)
        allowed = [t for t in listed if t["name"] not in blocked]
        self._known[upstream.name] = {t["name"]: t for t in allowed}
        self._blocked[upstream.name] = blocked
        return allowed

    async def check_callable(self, upstream: Upstream, tool: str) -> None:
        """Refuse a call unless the tool was listed and passed the pin check.

        If this upstream hasn't been listed since startup, list it now, so a
        call can never skip the check.
        """
        if upstream.name not in self._known:
            try:
                await self._refresh(upstream)
            except UpstreamError as exc:
                # Only the listing failed; the call itself was never sent, so
                # this is "unavailable" (safe to retry), not "outcome unknown".
                raise RpcError(UPSTREAM_UNAVAILABLE, "upstream unavailable",
                               {"detail": f"tools/list failed: {exc}"}) from exc
        if tool in self._blocked[upstream.name]:
            raise RpcError(TOOL_BLOCKED, "Tool definition changed since it was approved; "
                                         "blocked until an admin reviews it")
        if tool not in self._known[upstream.name]:
            raise RpcError(INVALID_PARAMS, f"Unknown tool: {self.public_name(upstream.name, tool)}")

    def is_retry_safe(self, upstream: Upstream, tool: str) -> bool:
        """May a call to this tool that timed out be sent to another replica?

        The config's override wins, then the server's declared hints. The hints
        come from a definition that passed the pin check, so a server can't
        flip readOnlyHint later to make the gateway retry a side effect.
        """
        override = upstream.cfg.retry_safe.get(tool)
        if override is not None:
            return override
        definition = self._known.get(upstream.name, {}).get(tool)
        return definition is not None and _declares_retry_safe(definition)

    async def _list_one(self, upstream: Upstream) -> list[dict[str, Any]]:
        tools: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(MAX_PAGES):
            result, _ = await upstream.rpc("tools/list", {"cursor": cursor} if cursor else {}, retry_safe=True)
            tools.extend(result.get("tools", []))
            cursor = result.get("nextCursor")
            if not cursor:
                return tools
        raise UpstreamError(f"{upstream.name}: tools/list exceeded {MAX_PAGES} pages", maybe_executed=False)

    def resolve(self, public_name: str) -> tuple[Upstream, str]:
        """Map 'payments__refund_order' to (payments upstream, 'refund_order')."""
        ns, sep, tool = public_name.partition(self._sep)
        upstream = self._upstreams.get(ns)
        if not sep or not tool or upstream is None:
            raise RpcError(INVALID_PARAMS, f"Unknown tool: {public_name}")
        return upstream, tool


def _declares_retry_safe(tool: dict[str, Any]) -> bool:
    """MCP tool annotations: read-only and idempotent tools are safe to retry."""
    ann = tool.get("annotations") or {}
    return bool(ann.get("readOnlyHint") or ann.get("idempotentHint"))
