"""Per-agent rate limiting with token buckets (in memory, per gateway instance).

Each gateway instance keeps its own buckets, so with N instances an agent can
make up to N times its limit. Milestone 3 moves the buckets to Redis.
"""

from __future__ import annotations

import math
import time
from typing import Callable

from .config import RateLimitConfig
from .jsonrpc import RATE_LIMITED, RpcError

Clock = Callable[[], float]


class RateLimited(RpcError):
    def __init__(self, retry_after_s: float):
        self.retry_after_s = math.ceil(retry_after_s)  # Retry-After is whole seconds
        super().__init__(RATE_LIMITED, "Rate limit exceeded", {"retryAfterSeconds": self.retry_after_s})


class TokenBucket:
    """Holds up to `burst` tokens and refills at `rate_per_s`. Each call takes one."""

    def __init__(self, rate_per_s: float, burst: int, now: float):
        self.rate = rate_per_s
        self.capacity = burst
        self.tokens = float(burst)  # start full, so an agent can burst right away
        self.updated = now

    def take(self, now: float) -> float:
        """Take one token. Return 0 if allowed, else the seconds until one is free."""
        elapsed = now - self.updated
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        self.updated = now
        if self.tokens >= 1:
            self.tokens -= 1
            return 0.0
        return (1 - self.tokens) / self.rate


class RateLimiter:
    def __init__(self, limits: dict[str, RateLimitConfig], clock: Clock = time.monotonic):
        """`limits` maps agent id -> its limit. Agents without one are not limited."""
        self._limits = limits
        self._clock = clock  # injectable, so tests can move time forward
        self._buckets: dict[str, TokenBucket] = {}  # only configured agents: bounded memory

    def check(self, agent: str) -> None:
        """Raise RateLimited if the agent is over its limit.

        No lock is needed: this runs on the event loop and never awaits, so two
        requests cannot interleave inside it.
        """
        limit = self._limits.get(agent)
        if limit is None:
            return
        now = self._clock()
        bucket = self._buckets.get(agent)
        if bucket is None:
            bucket = self._buckets[agent] = TokenBucket(limit.per_minute / 60, limit.burst, now)
        wait = bucket.take(now)
        if wait > 0:
            raise RateLimited(wait)
