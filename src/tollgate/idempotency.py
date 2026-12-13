"""Idempotency keys: a retried tools/call with the same key runs at most once.

The agent sends `Idempotency-Key: <key>`. The first request claims the key
with SET NX (only one request can win it), runs the call, and saves the
response. A retry with the same key gets the saved response instead of
running the tool again.

Keys are stored per agent, so one agent can never read another's results.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from redis.asyncio import Redis

from .jsonrpc import IDEMPOTENCY_IN_PROGRESS, IDEMPOTENCY_KEY_REUSED, RpcError

IN_PROGRESS = "in-progress"
DONE = "done"


def fingerprint(tool: str, arguments: Any) -> str:
    """Identifies the call, so a key reused for a different call is caught."""
    canonical = json.dumps({"tool": tool, "arguments": arguments}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


class IdempotencyStore:
    def __init__(self, redis: Redis, ttl_s: int):
        self._redis = redis
        self._ttl_s = ttl_s  # how long a saved response is kept

    @staticmethod
    def _key(agent: str, key: str) -> str:
        return f"tollgate:idem:{agent}:{key}"

    async def claim(self, agent: str, key: str, fp: str, lock_ttl_s: int) -> dict[str, Any] | None:
        """Claim the key for this call.

        Returns None if this request now owns the key and should run the call.
        Returns the saved response if the call already finished. Raises if the
        call is still running, or if the key was used for a different call.

        `lock_ttl_s` bounds the in-progress marker, so a gateway that crashes
        mid-call can't lock the key forever. It must be longer than the call
        can take (the caller passes timeout x replicas + a margin).
        """
        claimed = await self._redis.set(self._key(agent, key), json.dumps({"state": IN_PROGRESS, "fp": fp}),
                                        nx=True, ex=lock_ttl_s)
        if claimed:
            return None
        raw = await self._redis.get(self._key(agent, key))
        if raw is None:  # the marker expired between SET and GET: just as busy
            raise RpcError(IDEMPOTENCY_IN_PROGRESS, "A request with this Idempotency-Key is in progress")
        entry = json.loads(raw)
        if entry["fp"] != fp:
            raise RpcError(IDEMPOTENCY_KEY_REUSED, "Idempotency-Key was already used for a different call")
        if entry["state"] == IN_PROGRESS:
            raise RpcError(IDEMPOTENCY_IN_PROGRESS, "A request with this Idempotency-Key is in progress")
        return entry["response"]

    async def save(self, agent: str, key: str, fp: str, response: dict[str, Any]) -> None:
        """Save the call's response: {"result": ...} or {"error": {...}}."""
        entry = {"state": DONE, "fp": fp, "response": response}
        await self._redis.set(self._key(agent, key), json.dumps(entry), ex=self._ttl_s)

    async def release(self, agent: str, key: str) -> None:
        """Forget the key. Only for calls known not to have run, so a retry can run them."""
        await self._redis.delete(self._key(agent, key))


def replay(response: dict[str, Any]) -> Any:
    """Turn a saved response back into a result, or raise its saved error."""
    if "error" in response:
        err = response["error"]
        raise RpcError(err["code"], err["message"], err.get("data"))
    return response["result"]
