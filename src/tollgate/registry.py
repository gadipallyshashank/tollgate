"""Aggregates tools from all upstreams under namespaced names."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from .jsonrpc import INVALID_PARAMS, RpcError
from .upstream import Upstream, UpstreamError

log = logging.getLogger(__name__)

MAX_PAGES = 50


class ToolRegistry:
    def __init__(self, upstreams: list[Upstream], separator: str):
        self._upstreams = {u.name: u for u in upstreams}
        self._sep = separator
        # upstream -> tool -> declared readOnlyHint/idempotentHint, from the last tools/list
        self._hints: dict[str, dict[str, bool]] = {}

    def public_name(self, upstream: str, tool: str) -> str:
        return f"{upstream}{self._sep}{tool}"

    async def list_tools(self) -> tuple[list[dict[str, Any]], list[str]]:
        """Fetch every upstream's tools concurrently.

        Returns (tools, failed_upstreams). One failing upstream does not hide
        the others' tools.
        """
        names = list(self._upstreams)
        results = await asyncio.gather(
            *(self._list_one(self._upstreams[n]) for n in names), return_exceptions=True
        )
        tools: list[dict[str, Any]] = []
        failed: list[str] = []
        for name, res in zip(names, results):
            if isinstance(res, BaseException):
                log.warning("tools/list failed for %s: %s", name, res)
                failed.append(name)
                continue
            self._hints[name] = {t["name"]: _declares_retry_safe(t) for t in res}
            for tool in res:
                tools.append({**tool, "name": self.public_name(name, tool["name"])})
        return tools, failed

    def is_retry_safe(self, upstream: Upstream, tool: str) -> bool:
        """May a call to this tool that timed out be sent to another replica?

        The config's override wins, then the server's declared hints. A tool we
        know nothing about (no tools/list seen yet) is treated as unsafe.
        """
        override = upstream.cfg.retry_safe.get(tool)
        if override is not None:
            return override
        return self._hints.get(upstream.name, {}).get(tool, False)

    async def _list_one(self, upstream: Upstream) -> list[dict[str, Any]]:
        tools: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(MAX_PAGES):
            result = await upstream.rpc("tools/list", {"cursor": cursor} if cursor else {}, retry_safe=True)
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
