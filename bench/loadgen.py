"""A small load generator for JSON-RPC over HTTP.

Two ways to send load:

closed loop  `concurrency` workers, each sends its next request when the last
             one returns. With concurrency 1 this measures pure per-request
             latency; with more it finds maximum throughput.

open loop    requests are *scheduled* at a fixed rate, whether or not earlier
             ones have returned. Latency is measured from the scheduled time,
             not the moment the request actually went out. Otherwise a stall
             hides itself: a closed-loop client simply stops sending while
             the server is stuck, and the slow period barely shows up in the
             numbers ("coordinated omission"). Used for the failover test.
"""

from __future__ import annotations

import asyncio
import itertools
import math
import sys
import time
from dataclasses import dataclass
from typing import Any, Callable

import httpx


@dataclass
class Sample:
    start: float        # when it was scheduled (open loop) or sent (closed loop), perf_counter seconds
    latency_ms: float
    ok: bool            # HTTP 200 with a JSON-RPC result
    error: str | None = None


def windows_timer_resolution() -> None:
    """Windows sleeps in ~15.6 ms steps by default, which would make an
    open-loop client send in bursts. Ask for 1 ms steps."""
    if sys.platform == "win32":
        import ctypes
        ctypes.windll.winmm.timeBeginPeriod(1)


async def _one(client: httpx.AsyncClient, url: str, body: dict[str, Any], headers: dict[str, str],
               t0: float) -> Sample:
    try:
        resp = await client.post(url, json=body, headers=headers)
        ok = resp.status_code == 200 and "result" in resp.json()
        error = None if ok else f"HTTP {resp.status_code}: {resp.text[:120]}"
    except httpx.HTTPError as exc:
        ok, error = False, type(exc).__name__
    return Sample(t0, (time.perf_counter() - t0) * 1000, ok, error)


def make_client(max_connections: int) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=max_connections,
                                                             max_keepalive_connections=max_connections))


async def closed_loop(url: str, body_for: Callable[[int], dict[str, Any]], headers_for: Callable[[int], dict[str, str]],
                      concurrency: int, requests: int, warmup: int) -> tuple[list[Sample], float]:
    """Send `warmup` + `requests` requests from `concurrency` workers.
    Warmup should be at least `concurrency`, so every connection is open before measuring.
    Returns the measured samples and the measured phase's wall time in seconds."""
    counter = itertools.count()
    total = warmup + requests
    samples: list[Sample] = []
    measured_start: list[float] = []

    # One client (one connection) per worker, like separate agents. A single
    # shared httpx pool slows down badly under contention: at 64 workers it
    # dropped to a quarter of the throughput, measuring the client, not the server.
    clients = [make_client(1) for _ in range(concurrency)]

    async def worker(client: httpx.AsyncClient) -> None:
        while (i := next(counter)) < total:
            if i == warmup:
                measured_start.append(time.perf_counter())
            sample = await _one(client, url, body_for(i), headers_for(i), time.perf_counter())
            if i >= warmup:
                samples.append(sample)

    try:
        await asyncio.gather(*(worker(c) for c in clients))
    finally:
        for c in clients:
            await c.aclose()
    wall = time.perf_counter() - (measured_start[0] if measured_start else time.perf_counter())
    return samples, wall


async def open_loop(url: str, body_for: Callable[[int], dict[str, Any]], headers_for: Callable[[int], dict[str, str]],
                    rate: float, duration_s: float,
                    at: dict[float, Callable[[], None]] | None = None) -> tuple[list[Sample], float]:
    """Schedule `rate` requests per second for `duration_s`. `at` maps seconds
    from the start to an action to run then (e.g. killing a server).
    Returns the samples and the start time (perf_counter)."""
    windows_timer_resolution()
    actions = sorted((at or {}).items())
    tasks: list[asyncio.Task] = []
    # Many small clients used in turn, not one shared client: when a stall
    # leaves hundreds of requests in flight, one httpx pool with that many
    # waiters slows down by itself, and the client would be measuring itself.
    clients = [make_client(4) for _ in range(256)]
    next_client = itertools.cycle(clients)
    try:
        start = time.perf_counter()
        for i in range(int(rate * duration_s)):
            scheduled = start + i / rate
            while actions and actions[0][0] <= scheduled - start:
                actions.pop(0)[1]()
            # Windows can wake a sleep a few ms early; never send before the scheduled time.
            while (delay := scheduled - time.perf_counter()) > 0:
                await asyncio.sleep(delay)
            tasks.append(asyncio.create_task(_one(next(next_client), url, body_for(i), headers_for(i), scheduled)))
        samples = list(await asyncio.gather(*tasks))
    finally:
        for client in clients:
            await client.aclose()
    return samples, start


def percentile(sorted_values: list[float], p: float) -> float:
    """Nearest-rank percentile: the smallest value with at least p% of values at or below it."""
    if not sorted_values:
        return math.nan
    rank = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


def summarize(samples: list[Sample]) -> dict[str, Any]:
    ok = sorted(s.latency_ms for s in samples if s.ok)
    errors: dict[str, int] = {}
    for s in samples:
        if not s.ok:
            errors[s.error or "?"] = errors.get(s.error or "?", 0) + 1
    return {
        "requests": len(samples),
        "ok": len(ok),
        "errors": errors,
        "mean_ms": sum(ok) / len(ok) if ok else math.nan,
        "p50_ms": percentile(ok, 50),
        "p90_ms": percentile(ok, 90),
        "p99_ms": percentile(ok, 99),
        "max_ms": ok[-1] if ok else math.nan,
    }
