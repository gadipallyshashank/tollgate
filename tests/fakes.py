"""In-memory stand-ins for the Postgres stores, so most tests need no database.
They only store and fetch; the logic under test lives in the real code."""

from __future__ import annotations

from typing import Any

from tollgate.pins import Pin


class FakePinStore:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], dict[str, Any]] = {}
        self.down = False  # set True to simulate the database being unreachable

    def _check_up(self) -> None:
        if self.down:
            raise ConnectionRefusedError("fake database is down")

    async def add_new(self, upstream: str, tools: list[tuple[str, str, dict[str, Any]]]) -> None:
        self._check_up()
        for name, h, definition in tools:
            self.rows.setdefault((upstream, name), {"hash": h, "definition": definition,
                                                    "pending_hash": None, "pending_definition": None})

    async def get(self, upstream: str) -> dict[str, Pin]:
        self._check_up()
        return {name: Pin(r["hash"], r["pending_hash"]) for (u, name), r in self.rows.items() if u == upstream}

    async def set_pending(self, upstream: str, tool: str, hash: str, definition: dict[str, Any]) -> None:
        self._check_up()
        self.rows[(upstream, tool)].update(pending_hash=hash, pending_definition=definition)

    async def clear_pending(self, upstream: str, tool: str) -> None:
        self._check_up()
        self.rows[(upstream, tool)].update(pending_hash=None, pending_definition=None)

    async def approve(self, upstream: str, tool: str, approved_by: str) -> None:
        row = self.rows[(upstream, tool)]
        if row["pending_hash"] is not None:
            row.update(hash=row["pending_hash"], definition=row["pending_definition"],
                       pending_hash=None, pending_definition=None)


class FakeAuditSink:
    def __init__(self) -> None:
        self.events: list = []
        self.down = False  # set True to make writes fail

    async def write(self, events: list) -> None:
        if self.down:
            raise ConnectionRefusedError("fake database is down")
        self.events.extend(events)
