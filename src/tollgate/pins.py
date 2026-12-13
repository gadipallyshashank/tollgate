"""Tool-definition pinning: catch tools whose definition changed after approval.

Each tool's definition is hashed. The first time a tool is seen, its hash is
pinned (trust on first use, like SSH host keys). If a later tools/list shows a
different hash, the tool is blocked: hidden from tools/list and refused in
tools/call, until an admin approves the new definition. This catches tool
poisoning and "rug pulls" (a server changing a tool after it was trusted).

Admin commands:
    python -m tollgate.pins list
    python -m tollgate.pins diff <upstream> <tool>
    python -m tollgate.pins approve <upstream> <tool>
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from typing import Any, Protocol

log = logging.getLogger(__name__)

# What a model reads (description, schemas) and what the gateway trusts
# (annotations: readOnlyHint decides whether a timed-out call may fail over).
PINNED_FIELDS = ("name", "title", "description", "inputSchema", "outputSchema", "annotations")


def definition_hash(tool: dict[str, Any]) -> str:
    pinned = {field: tool.get(field) for field in PINNED_FIELDS}
    canonical = json.dumps(pinned, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


@dataclass
class Pin:
    hash: str                  # the approved definition's hash
    pending_hash: str | None   # a changed definition waiting for review, if any


class PinStore(Protocol):
    """Where pins live. Postgres in production (db.py); a dict in tests."""

    async def add_new(self, upstream: str, tools: list[tuple[str, str, dict[str, Any]]]) -> None:
        """Pin (name, hash, definition) for tools that have no pin yet. Never overwrites."""

    async def get(self, upstream: str) -> dict[str, Pin]: ...

    async def set_pending(self, upstream: str, tool: str, hash: str, definition: dict[str, Any]) -> None: ...

    async def clear_pending(self, upstream: str, tool: str) -> None: ...


class PinChecker:
    def __init__(self, store: PinStore):
        self._store = store

    async def check(self, upstream: str, tools: list[dict[str, Any]]) -> set[str]:
        """Pin new tools and return the names of tools that must be blocked."""
        hashes = {t["name"]: definition_hash(t) for t in tools}
        # Insert first, then read back: if two gateways pin a new tool at the
        # same moment, both compare against whichever pin won.
        await self._store.add_new(upstream, [(t["name"], hashes[t["name"]], t) for t in tools])
        pins = await self._store.get(upstream)

        blocked: set[str] = set()
        for tool in tools:
            name, current = tool["name"], hashes[tool["name"]]
            pin = pins[name]
            if current == pin.hash:
                if pin.pending_hash is not None:  # the server went back to the approved definition
                    await self._store.clear_pending(upstream, name)
                continue
            blocked.add(name)
            if pin.pending_hash != current:  # alert once per new definition, not on every list
                log.warning("ALERT: tool %s__%s changed since it was approved; blocked until reviewed "
                            "(python -m tollgate.pins diff %s %s)", upstream, name, upstream, name)
                await self._store.set_pending(upstream, name, current, tool)
        return blocked


def main() -> None:
    import argparse
    import asyncio
    import difflib
    import getpass

    from .config import load_config
    from .db import Database, PostgresPinStore

    parser = argparse.ArgumentParser(prog="python -m tollgate.pins")
    parser.add_argument("--config", default="config/gateway.yaml")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="show every pin")
    for name in ("diff", "approve"):
        p = sub.add_parser(name, help=f"{name} a changed tool definition")
        p.add_argument("upstream")
        p.add_argument("tool")
    args = parser.parse_args()

    async def run() -> int:
        db = Database(load_config(args.config).postgres_dsn)
        await db.start()
        store = PostgresPinStore(db)
        try:
            if args.command == "list":
                for row in await store.list_all():
                    state = "BLOCKED (changed, run diff)" if row["pending_hash"] else "ok"
                    print(f"{row['upstream']}__{row['tool']:30} {row['hash'][:12]}  {state:28} "
                          f"approved {row['approved_at']:%Y-%m-%d %H:%M %Z} by {row['approved_by']}")
                return 0
            row = await store.get_one(args.upstream, args.tool)
            if row is None or row["pending_hash"] is None:
                print(f"{args.upstream}__{args.tool} has no changed definition waiting for review")
                return 1
            if args.command == "diff":
                old = json.dumps(row["definition"], indent=2, sort_keys=True).splitlines()
                new = json.dumps(row["pending_definition"], indent=2, sort_keys=True).splitlines()
                print("\n".join(difflib.unified_diff(old, new, "approved", "changed", lineterm="")))
                return 0
            await store.approve(args.upstream, args.tool, getpass.getuser())
            print(f"approved the new definition of {args.upstream}__{args.tool}")
            return 0
        finally:
            await db.close()

    raise SystemExit(asyncio.run(run()))


if __name__ == "__main__":
    main()
