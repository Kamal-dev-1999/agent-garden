"""MESI-MCP storage layer: Redis Hot Plane + SQLite Cold Plane."""

from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

import redis.asyncio as redis


class BusStore:
    """Encapsulates Redis Hot Plane and SQLite Cold Plane operations."""

    def __init__(
        self,
        redis_url: str = "redis://127.0.0.1:6379",
        sqlite_path: str = ".mesi_wal.db",
    ) -> None:
        self.redis_url = redis_url
        self.sqlite_path = sqlite_path
        self._redis: redis.Redis | None = None
        self._sqlite: sqlite3.Connection | None = None

    async def connect(self) -> None:
        """Open Redis and SQLite connections."""
        self._redis = redis.from_url(self.redis_url, decode_responses=True, protocol=2)
        await self._redis.ping()
        self._sqlite = sqlite3.connect(self.sqlite_path)
        self._sqlite.execute("PRAGMA journal_mode=WAL")
        self._sqlite.execute(
            """
            CREATE TABLE IF NOT EXISTS wal_facts (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL,
                author TEXT,
                ts REAL
            )
            """
        )
        self._sqlite.execute(
            """
            CREATE TABLE IF NOT EXISTS tombstones (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                summary TEXT,
                error_sig TEXT,
                ts REAL
            )
            """
        )
        self._sqlite.commit()

    async def close(self) -> None:
        """Close Redis and SQLite connections."""
        if self._redis is not None:
            await self._redis.close()
        if self._sqlite is not None:
            self._sqlite.close()

    @property
    def redis(self) -> redis.Redis:
        if self._redis is None:
            raise RuntimeError("BusStore not connected; call connect() first")
        return self._redis

    @property
    def sqlite(self) -> sqlite3.Connection:
        if self._sqlite is None:
            raise RuntimeError("BusStore not connected; call connect() first")
        return self._sqlite

    # ------------------------------------------------------------------
    # Redis Hot Plane: leases
    # ------------------------------------------------------------------
    async def acquire_lease(self, rel_path: str, symbol: str, agent_id: str, ttl_ms: int = 30000) -> bool:
        """Atomically acquire an exclusive write lease via SET NX PX.

        Supports re-entrancy: if the same agent already holds the lease,
        refresh the TTL and grant it.
        """
        key = f"mesi:lease:{rel_path}:{symbol}"
        current = await self.redis.get(key)
        if current == agent_id:
            # Re-entrant: refresh TTL and grant.
            await self.redis.pexpire(key, ttl_ms)
            return True
        result = await self.redis.set(key, agent_id, px=ttl_ms, nx=True)
        return result is True

    async def release_lease(self, rel_path: str, symbol: str, agent_id: str) -> None:
        """Release a lease only if held by the given agent."""
        key = f"mesi:lease:{rel_path}:{symbol}"
        script = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """
        await self.redis.eval(script, 1, key, agent_id)

    # ------------------------------------------------------------------
    # Redis Hot Plane: event stream
    # ------------------------------------------------------------------
    async def publish_event(self, event_type: str, payload: dict[str, Any], maxlen: int = 1000) -> str:
        """Publish an event to the bounded bus stream."""
        fields = {"type": event_type, "payload": json.dumps(payload, separators=(",", ":"))}
        return await self.redis.xadd("stream:bus:events", fields, maxlen=maxlen, approximate=True)

    # ------------------------------------------------------------------
    # Redis Hot Plane: MESI symbol state & invalidation
    # ------------------------------------------------------------------
    async def read_symbol(self, rel_path: str, symbol: str) -> dict[str, str] | None:
        key = f"mesi:sym:{rel_path}:{symbol}"
        return await self.redis.hgetall(key)

    async def write_symbol(self, rel_path: str, symbol: str, sig_hash: str, signature: str) -> None:
        key = f"mesi:sym:{rel_path}:{symbol}"
        await self.redis.hset(
            key,
            mapping={
                "sig_hash": sig_hash,
                "signature": signature,
                "updated_at": str(time.time()),
            },
        )

    async def add_reader(self, rel_path: str, agent_id: str) -> None:
        key = f"mesi:readers:{rel_path}"
        await self.redis.sadd(key, agent_id)

    async def get_readers(self, rel_path: str) -> set[str]:
        key = f"mesi:readers:{rel_path}"
        return set(await self.redis.smembers(key))

    async def invalidate_peer(self, agent_id: str, rel_path: str, symbol: str, old_sig: str, new_sig: str) -> None:
        key = f"mesi:invalid:{agent_id}"
        field = f"{rel_path}:{symbol}"
        await self.redis.hset(key, field, f"{old_sig} -> {new_sig}")

    async def drain_invalidations(self, agent_id: str) -> list[tuple[str, str]]:
        """Drain and clear all invalidation entries for an agent."""
        key = f"mesi:invalid:{agent_id}"
        entries = await self.redis.hgetall(key)
        await self.redis.delete(key)
        return list(entries.items())

    async def get_cursor(self, agent_id: str) -> str:
        key = f"mesi:cursor:{agent_id}"
        val = await self.redis.get(key)
        return val or "0-0"

    async def set_cursor(self, agent_id: str, cursor: str) -> None:
        key = f"mesi:cursor:{agent_id}"
        await self.redis.set(key, cursor)

    # ------------------------------------------------------------------
    # Redis Hot Plane: delta draining
    # ------------------------------------------------------------------
    async def drain_delta(self, agent_id: str) -> str:
        """Return compact [BUS_DELTA] text for unread events + invalidations.

        Filters out self-authored events and events targeted at other agents.
        Advances the agent's stream cursor.
        """
        parts: list[str] = []

        # Drain invalidations first.
        invalidations = await self.drain_invalidations(agent_id)
        for field, diff in invalidations:
            rel_path, symbol = field.split(":", 1)
            parts.append(f"[MESI_INVALIDATE] {rel_path}:{symbol} {diff}")

        # Drain unread stream events (non-blocking; only entries already
        # after the cursor are returned).
        cursor = await self.get_cursor(agent_id)
        events = await self.redis.xread(
            {"stream:bus:events": cursor}, count=50
        )
        new_cursor = cursor
        for _stream, entries in events:
            for entry_id, fields in entries:
                new_cursor = entry_id
                payload_raw = fields.get("payload", "{}")
                try:
                    payload = json.loads(payload_raw)
                except json.JSONDecodeError:
                    payload = {}
                # Filter self-authored events.
                if payload.get("agent_id") == agent_id:
                    continue
                # Filter events targeted at other agents.
                target = payload.get("target")
                if target is not None and target != agent_id:
                    continue
                event_type = fields.get("type", payload.get("type", "event"))
                parts.append(f"[BUS_EVENT] {event_type}: {payload}")

        if new_cursor != cursor:
            await self.set_cursor(agent_id, new_cursor)

        if not parts:
            return ""
        return "[BUS_DELTA]\n" + "\n".join(parts)

    # ------------------------------------------------------------------
    # SQLite Cold Plane: facts & tombstones
    # ------------------------------------------------------------------
    def upsert_fact(self, key: str, value: str, author: str | None = None) -> None:
        self.sqlite.execute(
            "INSERT OR REPLACE INTO wal_facts (k, v, author, ts) VALUES (?, ?, ?, ?)",
            (key, value, author, time.time()),
        )
        self.sqlite.commit()

    def add_tombstone(self, summary: str, error_sig: str) -> None:
        self.sqlite.execute(
            "INSERT INTO tombstones (summary, error_sig, ts) VALUES (?, ?, ?)",
            (summary, error_sig, time.time()),
        )
        self.sqlite.commit()

    def get_latest_facts(self, limit: int = 15) -> list[dict[str, str]]:
        rows = self.sqlite.execute(
            "SELECT k, v, author, ts FROM wal_facts ORDER BY ts DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [{"k": r[0], "v": r[1], "author": r[2], "ts": str(r[3])} for r in rows]

    def get_latest_tombstones(self, limit: int = 8) -> list[dict[str, str]]:
        rows = self.sqlite.execute(
            "SELECT summary, error_sig, ts FROM tombstones ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [{"summary": r[0], "error_sig": r[1], "ts": str(r[2])} for r in rows]

    # ------------------------------------------------------------------
    # Cold-Start Register Dump
    # ------------------------------------------------------------------
    def build_register_dump(self, agent_id: str) -> str:
        """Compile a token-budgeted summary for cold-start hydration."""
        facts = self.get_latest_facts(15)
        tombstones = self.get_latest_tombstones(8)
        lines: list[str] = ["[COLD_START_REGISTER_DUMP]"]
        if facts:
            lines.append("WAL_INVARIANTS:")
            for f in facts:
                lines.append(f"  {f['k']} = {f['v']} (author={f['author']})")
        if tombstones:
            lines.append("TOMBSTONES:")
            for t in tombstones:
                lines.append(f"  {t['summary']} (error_sig={t['error_sig']})")
        lines.append("[/COLD_START_REGISTER_DUMP]")
        return "\n".join(lines)
