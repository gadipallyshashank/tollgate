"""JSON-RPC 2.0 helpers and error codes used by the gateway."""

from __future__ import annotations

from typing import Any

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602  # MCP also uses this for unknown tools
INTERNAL_ERROR = -32603

# Gateway-specific (implementation-defined range -32000..-32099)
UPSTREAM_UNAVAILABLE = -32001
UNAUTHENTICATED = -32002
RATE_LIMITED = -32003
UPSTREAM_OUTCOME_UNKNOWN = -32004  # failed after sending: the tool may have run
STATE_STORE_UNAVAILABLE = -32005   # Redis or Postgres is down: fail closed
IDEMPOTENCY_IN_PROGRESS = -32006
IDEMPOTENCY_KEY_REUSED = -32007
TOOL_BLOCKED = -32008             # definition changed since approval


class RpcError(Exception):
    def __init__(self, code: int, message: str, data: Any = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data

    def to_dict(self) -> dict[str, Any]:
        err: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.data is not None:
            err["data"] = self.data
        return err


def result_response(req_id: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def error_response(req_id: Any, error: RpcError | dict[str, Any]) -> dict[str, Any]:
    body = error.to_dict() if isinstance(error, RpcError) else error
    return {"jsonrpc": "2.0", "id": req_id, "error": body}
