"""Audit log: one row per /mcp request, written in batches off the request path.

Requests put events on an in-memory queue and never wait for the database. A
background task writes them in batches (every `flush_interval_s` or
`batch_size` events). If the database is down, the batch is dropped and
counted, and tool calls keep working: an audit outage doesn't become an
outage of the gateway. A compliance setup that must never lose a row would
fail closed instead, or spool to local disk.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol

from .jsonrpc import (
    IDEMPOTENCY_IN_PROGRESS,
    IDEMPOTENCY_KEY_REUSED,
    RATE_LIMITED,
    STATE_STORE_UNAVAILABLE,
    TOOL_BLOCKED,
    UPSTREAM_OUTCOME_UNKNOWN,
    UPSTREAM_UNAVAILABLE,
)

log = logging.getLogger(__name__)

# JSON-RPC error code -> audit outcome. Codes not listed are "error".
OUTCOME_BY_CODE = {
    RATE_LIMITED: "rate_limited",
    TOOL_BLOCKED: "blocked",
    UPSTREAM_OUTCOME_UNKNOWN: "outcome_unknown",
    UPSTREAM_UNAVAILABLE: "unavailable",
    STATE_STORE_UNAVAILABLE: "store_unavailable",
    IDEMPOTENCY_IN_PROGRESS: "idempotency_conflict",
    IDEMPOTENCY_KEY_REUSED: "idempotency_conflict",
}


@dataclass
class AuditEvent:
    """Filled in as the request goes through the gateway."""

    request_id: uuid.UUID = field(default_factory=uuid.uuid4)
    ts: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    agent: str | None = None
    method: str | None = None
    tool: str | None = None          # public name, e.g. payments__refund_order
    arguments: Any = None
    idempotency_key: str | None = None
    outcome: str | None = None       # ok, tool_error, replayed, denied, rate_limited, blocked, ...
    error_code: int | None = None
    upstream: str | None = None
    replica: int | None = None       # which replica served it (0 = primary)
    latency_ms: float = 0.0


class AuditSink(Protocol):
    """Where events are written. Postgres in production (db.py); a list in tests."""

    async def write(self, events: list[AuditEvent]) -> None: ...


class AuditLog:
    def __init__(self, sink: AuditSink, max_queue: int = 10_000, batch_size: int = 100,
                 flush_interval_s: float = 0.1):
        self._sink = sink
        self._queue: asyncio.Queue[AuditEvent | None] = asyncio.Queue(maxsize=max_queue)
        self._batch_size = batch_size
        self._flush_interval_s = flush_interval_s
        self._task: asyncio.Task | None = None
        self.dropped = 0  # events lost because the queue was full or the database failed

    def record(self, event: AuditEvent) -> None:
        """Queue an event. Never waits, never raises."""
        if self._task is None:  # start the writer on first use
            self._task = asyncio.get_running_loop().create_task(self._run())
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            self._drop(1, "audit queue full")

    async def flush(self) -> None:
        """Wait until every queued event has been written (or dropped)."""
        await self._queue.join()

    async def stop(self) -> None:
        """Write what's queued, then stop the writer. Called at shutdown."""
        if self._task is not None:
            await self._queue.put(None)  # tells the writer to finish
            await self._task
            self._task = None

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            first = await self._queue.get()
            if first is None:
                self._queue.task_done()
                return
            batch, stopping = [first], False
            deadline = loop.time() + self._flush_interval_s
            while len(batch) < self._batch_size:  # gather more until full or the interval ends
                timeout = deadline - loop.time()
                if timeout <= 0:
                    break
                try:
                    # asyncio.timeout, not wait_for: on Python 3.11 wait_for can
                    # swallow a cancellation, and the writer would never stop.
                    async with asyncio.timeout(timeout):
                        item = await self._queue.get()
                except TimeoutError:
                    break
                if item is None:
                    self._queue.task_done()
                    stopping = True
                    break
                batch.append(item)
            await self._write(batch)
            for _ in batch:
                self._queue.task_done()
            if stopping:
                return

    async def _write(self, batch: list[AuditEvent]) -> None:
        try:
            await self._sink.write(batch)
        except Exception as exc:  # keep the writer alive whatever the database does
            self._drop(len(batch), f"audit write failed: {type(exc).__name__}: {exc}")

    def _drop(self, n: int, reason: str) -> None:
        before = self.dropped
        self.dropped += n
        # Log the first drop, then once per 1000, so an outage can't flood the log.
        if before == 0 or before // 1000 != self.dropped // 1000:
            log.error("dropped %d audit event(s), %d in total: %s", n, self.dropped, reason)


def outcome_for_error(code: int) -> str:
    return OUTCOME_BY_CODE.get(code, "error")
