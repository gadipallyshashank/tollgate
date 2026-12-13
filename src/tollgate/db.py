"""Postgres: the schema, the pin store and the audit log. Plain SQL with asyncpg."""

from __future__ import annotations

import json
from typing import Any

import asyncpg

from .audit import AuditEvent
from .pins import Pin

# Errors that mean "the database can't be reached or used right now".
DB_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError)

SCHEMA = """
CREATE TABLE IF NOT EXISTS tool_pins (
    upstream            text        NOT NULL,
    tool                text        NOT NULL,
    hash                text        NOT NULL,  -- approved definition
    definition          jsonb       NOT NULL,
    pending_hash        text,                  -- changed definition waiting for review
    pending_definition  jsonb,
    first_seen          timestamptz NOT NULL DEFAULT now(),
    approved_at         timestamptz NOT NULL DEFAULT now(),
    approved_by         text        NOT NULL DEFAULT 'first use',
    PRIMARY KEY (upstream, tool)
);

CREATE TABLE IF NOT EXISTS audit_log (
    id               bigserial   PRIMARY KEY,
    ts               timestamptz NOT NULL,
    request_id       uuid        NOT NULL,
    agent            text,
    method           text,
    tool             text,
    arguments        jsonb,
    idempotency_key  text,
    outcome          text        NOT NULL,
    error_code       integer,
    upstream         text,
    replica          integer,
    latency_ms       double precision NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_log_ts       ON audit_log (ts);
CREATE INDEX IF NOT EXISTS audit_log_agent_ts ON audit_log (agent, ts);
CREATE INDEX IF NOT EXISTS audit_log_tool_ts  ON audit_log (tool, ts);
"""

SCHEMA_LOCK_ID = 7_311_712  # any fixed number: serializes schema setup across gateways


async def _init_connection(conn: asyncpg.Connection) -> None:
    # Let jsonb columns take and return plain Python dicts.
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str) -> asyncpg.Pool:
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=10, init=_init_connection)
    async with pool.acquire() as conn, conn.transaction():
        # Two gateways starting at once could both run CREATE TABLE IF NOT
        # EXISTS and collide; an advisory lock makes them take turns.
        await conn.execute("SELECT pg_advisory_xact_lock($1)", SCHEMA_LOCK_ID)
        await conn.execute(SCHEMA)
    return pool


class Database:
    """One connection pool, shared by the pin store and the audit log."""

    def __init__(self, dsn: str):
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def start(self) -> None:
        self._pool = await create_pool(self._dsn)

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Database.start() was not called")
        return self._pool


class PostgresPinStore:
    def __init__(self, db: Database):
        self._db = db

    @property
    def pool(self) -> asyncpg.Pool:
        return self._db.pool

    async def add_new(self, upstream: str, tools: list[tuple[str, str, dict[str, Any]]]) -> None:
        await self.pool.executemany(
            "INSERT INTO tool_pins (upstream, tool, hash, definition) VALUES ($1, $2, $3, $4) "
            "ON CONFLICT (upstream, tool) DO NOTHING",
            [(upstream, name, h, definition) for name, h, definition in tools],
        )

    async def get(self, upstream: str) -> dict[str, Pin]:
        rows = await self.pool.fetch("SELECT tool, hash, pending_hash FROM tool_pins WHERE upstream = $1", upstream)
        return {r["tool"]: Pin(r["hash"], r["pending_hash"]) for r in rows}

    async def set_pending(self, upstream: str, tool: str, hash: str, definition: dict[str, Any]) -> None:
        await self.pool.execute(
            "UPDATE tool_pins SET pending_hash = $3, pending_definition = $4 WHERE upstream = $1 AND tool = $2",
            upstream, tool, hash, definition,
        )

    async def clear_pending(self, upstream: str, tool: str) -> None:
        await self.pool.execute(
            "UPDATE tool_pins SET pending_hash = NULL, pending_definition = NULL WHERE upstream = $1 AND tool = $2",
            upstream, tool,
        )

    # ── used by the admin commands ──────────────────────────────────────────

    async def list_all(self) -> list[asyncpg.Record]:
        return await self.pool.fetch("SELECT * FROM tool_pins ORDER BY upstream, tool")

    async def get_one(self, upstream: str, tool: str) -> asyncpg.Record | None:
        return await self.pool.fetchrow("SELECT * FROM tool_pins WHERE upstream = $1 AND tool = $2", upstream, tool)

    async def approve(self, upstream: str, tool: str, approved_by: str) -> None:
        """Make the pending definition the approved one."""
        await self.pool.execute(
            "UPDATE tool_pins SET hash = pending_hash, definition = pending_definition, "
            "pending_hash = NULL, pending_definition = NULL, approved_at = now(), approved_by = $3 "
            "WHERE upstream = $1 AND tool = $2 AND pending_hash IS NOT NULL",
            upstream, tool, approved_by,
        )


class PostgresAuditSink:
    def __init__(self, db: Database):
        self._db = db

    async def write(self, events: list[AuditEvent]) -> None:
        await self._db.pool.executemany(
            "INSERT INTO audit_log (ts, request_id, agent, method, tool, arguments, idempotency_key, "
            "outcome, error_code, upstream, replica, latency_ms) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            [(e.ts, e.request_id, e.agent, e.method, e.tool, e.arguments, e.idempotency_key,
              e.outcome, e.error_code, e.upstream, e.replica, e.latency_ms) for e in events],
        )
