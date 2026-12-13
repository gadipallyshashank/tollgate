"""Per-agent rate limiting with token buckets stored in Redis.

Every gateway instance shares the same buckets, so an agent's limit holds no
matter how many instances run. The bucket update runs as one Lua script, so
Redis executes it atomically: two instances can't both take the last token.
"""

from __future__ import annotations

import math

from redis.asyncio import Redis

from .config import RateLimitConfig
from .jsonrpc import RATE_LIMITED, RpcError

# KEYS[1] = bucket key, ARGV[1] = refill rate (tokens/s), ARGV[2] = burst.
# Returns the seconds to wait as a string ("0" = allowed): Lua numbers that
# Redis returns are cut to integers, which would turn 0.5 s into 0.
TOKEN_BUCKET = """
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local t = redis.call('TIME')                       -- Redis's clock, shared by all instances
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local saved = redis.call('HMGET', KEYS[1], 'tokens', 'updated')
local tokens = tonumber(saved[1]) or burst         -- a new bucket starts full
local updated = tonumber(saved[2]) or now

tokens = math.min(burst, tokens + (now - updated) * rate)
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = (1 - tokens) / rate
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'updated', now)
redis.call('EXPIRE', KEYS[1], math.ceil(burst / rate) + 1)  -- a full bucket needs no key
return tostring(wait)
"""


class RateLimited(RpcError):
    def __init__(self, retry_after_s: float):
        self.retry_after_s = math.ceil(retry_after_s)  # Retry-After is whole seconds
        super().__init__(RATE_LIMITED, "Rate limit exceeded", {"retryAfterSeconds": self.retry_after_s})


class RateLimiter:
    def __init__(self, redis: Redis, limits: dict[str, RateLimitConfig]):
        """`limits` maps agent id -> its limit. Agents without one are not limited."""
        self._limits = limits
        self._script = redis.register_script(TOKEN_BUCKET)

    async def check(self, agent: str) -> None:
        """Raise RateLimited if the agent is over its limit."""
        limit = self._limits.get(agent)
        if limit is None:
            return
        wait = float(await self._script(keys=[f"tollgate:ratelimit:{agent}"],
                                        args=[limit.per_minute / 60, limit.burst]))
        if wait > 0:
            raise RateLimited(wait)
