"""MESI-MCP storage layer: Redis Hot Plane (or SQLite WAL fallback) + SQLite Cold Plane."""

from __future__ import annotations

from collections.abc import Iterable
from fnmatch import fnmatch
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import threading
import time
from typing import Any

import redis.asyncio as redis


def compute_repo_hash(repo_root: str | Path | None) -> str:
    """Return an 8-char deterministic SHA-1 namespace hash for a repository root."""
    if not repo_root:
        return ""
    resolved = str(Path(repo_root).resolve()).replace("\\", "/").rstrip("/").lower()
    if not resolved:
        return ""
    return hashlib.sha1(resolved.encode("utf-8")).hexdigest()[:8]


def _ensure_gitignore_entry(repo_root: Path, entry: str = ".mesi/") -> None:
    """Best-effort addition of `.mesi/` to `<repo_root>/.gitignore` so state stays untracked."""
    try:
        if not repo_root.is_dir():
            return
        gi = repo_root / ".gitignore"
        if gi.exists():
            content = gi.read_text(encoding="utf-8", errors="replace")
            lines = {ln.strip() for ln in content.splitlines()}
            if entry in lines or entry.rstrip("/") in lines:
                return
            prefix = "" if (not content or content.endswith("\n")) else "\n"
            gi.write_text(f"{content}{prefix}{entry}\n", encoding="utf-8")
        elif (repo_root / ".git").exists():
            gi.write_text(f"{entry}\n", encoding="utf-8")
    except OSError:
        pass


def resolve_state_db_path(
    repo_root: str | Path | None = None,
    sqlite_path: str | Path | None = None,
) -> str:
    """Resolve SQLite WAL state DB path: explicit > env > <repo>/.mesi/state.db > legacy."""
    if sqlite_path is not None and str(sqlite_path).strip():
        p = Path(sqlite_path)
        if p.parent and str(p.parent) not in ("", "."):
            p.parent.mkdir(parents=True, exist_ok=True)
        return str(p)

    env_path = os.getenv("MESI_SQLITE_PATH", "").strip()
    if env_path:
        p = Path(env_path)
        if p.parent and str(p.parent) not in ("", "."):
            p.parent.mkdir(parents=True, exist_ok=True)
        return str(p)

    if repo_root is not None and str(repo_root).strip():
        resolved_root = Path(repo_root).resolve()
        _ensure_gitignore_entry(resolved_root, ".mesi/")
        state_dir = resolved_root / ".mesi"
        state_dir.mkdir(parents=True, exist_ok=True)
        return str(state_dir / "state.db")

    legacy = Path(".mesi_wal.db")
    if legacy.exists():
        return str(legacy)
    state_dir = Path(".mesi")
    state_dir.mkdir(parents=True, exist_ok=True)
    return str(state_dir / "state.db")


class _StubConnectionPool:
    """Minimal compatibility shim for `store.redis.connection_pool.connection_kwargs`."""

    def __init__(self, protocol: int = 2) -> None:
        self.connection_kwargs = {"protocol": protocol}


class EmbeddedSqliteBusBackend:
    """Async Redis-compatible hot-plane fallback backed by SQLite WAL.

    Allows multiple local MCP proxy, watcher, and dashboard processes to coordinate
    cleanly without a running Redis server.
    """

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.connection_pool = _StubConnectionPool(protocol=2)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, timeout=5.0, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bus_kv (
                    k TEXT PRIMARY KEY,
                    v TEXT NOT NULL,
                    expires_at REAL
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bus_hashes (
                    k TEXT NOT NULL,
                    field TEXT NOT NULL,
                    v TEXT NOT NULL,
                    PRIMARY KEY (k, field)
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bus_sets (
                    k TEXT NOT NULL,
                    member TEXT NOT NULL,
                    PRIMARY KEY (k, member)
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bus_stream (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    stream TEXT NOT NULL,
                    entry_id TEXT NOT NULL,
                    type TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_bus_stream_lookup ON bus_stream(stream, seq)"
            )
            self._conn.commit()

    def _purge_expired(self, key: str | None = None) -> None:
        now = time.time()
        if key is None:
            self._conn.execute(
                "DELETE FROM bus_kv WHERE expires_at IS NOT NULL AND expires_at <= ?",
                (now,),
            )
        else:
            self._conn.execute(
                "DELETE FROM bus_kv WHERE k = ? AND expires_at IS NOT NULL AND expires_at <= ?",
                (key, now),
            )

    @staticmethod
    def _parse_cursor(cursor: str) -> int:
        if not cursor or cursor in ("0", "0-0"):
            return 0
        if cursor == "$":
            return -1
        try:
            return int(str(cursor).split("-", 1)[0])
        except ValueError:
            return 0

    async def ping(self) -> bool:
        return True

    async def close(self) -> None:
        with self._lock:
            self._conn.close()

    async def aclose(self) -> None:
        await self.close()

    async def get(self, key: str) -> str | None:
        with self._lock:
            self._purge_expired(key)
            row = self._conn.execute("SELECT v FROM bus_kv WHERE k = ?", (key,)).fetchone()
            self._conn.commit()
            return row[0] if row else None

    async def set(
        self,
        key: str,
        value: str,
        px: int | None = None,
        nx: bool = False,
    ) -> bool | None:
        expires_at = (time.time() + (px / 1000.0)) if px is not None else None
        with self._lock:
            self._purge_expired(key)
            if nx:
                existing = self._conn.execute("SELECT 1 FROM bus_kv WHERE k = ?", (key,)).fetchone()
                if existing:
                    self._conn.commit()
                    return None
            self._conn.execute(
                "INSERT OR REPLACE INTO bus_kv (k, v, expires_at) VALUES (?, ?, ?)",
                (key, str(value), expires_at),
            )
            self._conn.commit()
            return True

    async def pexpire(self, key: str, ttl_ms: int) -> int:
        expires_at = time.time() + (ttl_ms / 1000.0)
        with self._lock:
            self._purge_expired(key)
            cur = self._conn.execute(
                "UPDATE bus_kv SET expires_at = ? WHERE k = ?",
                (expires_at, key),
            )
            self._conn.commit()
            return 1 if cur.rowcount else 0

    async def pttl(self, key: str) -> int:
        with self._lock:
            self._purge_expired(key)
            row = self._conn.execute(
                "SELECT expires_at FROM bus_kv WHERE k = ?", (key,)
            ).fetchone()
            self._conn.commit()
            if not row:
                return -2
            if row[0] is None:
                return -1
            return max(0, int((float(row[0]) - time.time()) * 1000))

    async def delete(self, *keys: str) -> int:
        if not keys:
            return 0
        with self._lock:
            removed = 0
            for key in keys:
                c1 = self._conn.execute("DELETE FROM bus_kv WHERE k = ?", (key,)).rowcount
                c2 = self._conn.execute("DELETE FROM bus_hashes WHERE k = ?", (key,)).rowcount
                c3 = self._conn.execute("DELETE FROM bus_sets WHERE k = ?", (key,)).rowcount
                c4 = self._conn.execute("DELETE FROM bus_stream WHERE stream = ?", (key,)).rowcount
                if c1 or c2 or c3 or c4:
                    removed += 1
            self._conn.commit()
            return removed

    async def eval(self, _script: str, numkeys: int, *args: str) -> int:
        """Execute atomic compare-and-delete lease release matching Redis Lua semantics."""
        if numkeys == 1 and len(args) >= 2:
            key, expected = args[0], args[1]
            with self._lock:
                self._purge_expired(key)
                row = self._conn.execute("SELECT v FROM bus_kv WHERE k = ?", (key,)).fetchone()
                if row and row[0] == expected:
                    self._conn.execute("DELETE FROM bus_kv WHERE k = ?", (key,))
                    self._conn.commit()
                    return 1
                self._conn.commit()
        return 0

    async def keys(self, pattern: str = "*") -> list[str]:
        with self._lock:
            self._purge_expired()
            candidates: set[str] = set()
            for tbl in ("bus_kv", "bus_hashes", "bus_sets"):
                for (k,) in self._conn.execute(f"SELECT DISTINCT k FROM {tbl}").fetchall():
                    if fnmatch(k, pattern):
                        candidates.add(k)
            self._conn.commit()
            return sorted(candidates)

    async def hset(
        self,
        key: str,
        field: str | None = None,
        value: str | None = None,
        mapping: dict[str, Any] | None = None,
    ) -> int:
        pairs: list[tuple[str, str]] = []
        if field is not None and value is not None:
            pairs.append((str(field), str(value)))
        if mapping:
            for fk, fv in mapping.items():
                pairs.append((str(fk), str(fv)))
        if not pairs:
            return 0
        with self._lock:
            for fk, fv in pairs:
                self._conn.execute(
                    "INSERT OR REPLACE INTO bus_hashes (k, field, v) VALUES (?, ?, ?)",
                    (key, fk, fv),
                )
            self._conn.commit()
            return len(pairs)

    async def hget(self, key: str, field: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT v FROM bus_hashes WHERE k = ? AND field = ?", (key, field)
            ).fetchone()
            return row[0] if row else None

    async def hgetall(self, key: str) -> dict[str, str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT field, v FROM bus_hashes WHERE k = ?", (key,)
            ).fetchall()
            return {r[0]: r[1] for r in rows}

    async def hdel(self, key: str, *fields: str) -> int:
        if not fields:
            return 0
        with self._lock:
            removed = 0
            for f in fields:
                cur = self._conn.execute(
                    "DELETE FROM bus_hashes WHERE k = ? AND field = ?", (key, f)
                )
                removed += cur.rowcount
            self._conn.commit()
            return removed

    async def sadd(self, key: str, *members: str) -> int:
        if not members:
            return 0
        with self._lock:
            added = 0
            for m in members:
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO bus_sets (k, member) VALUES (?, ?)",
                    (key, str(m)),
                )
                added += cur.rowcount
            self._conn.commit()
            return added

    async def smembers(self, key: str) -> set[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT member FROM bus_sets WHERE k = ?", (key,)
            ).fetchall()
            return {r[0] for r in rows}

    def acquire_lease_sync(
        self, prefix: str, rel_path: str, symbol: str, agent_id: str, ttl_ms: int
    ) -> bool:
        """Atomically check wildcard/symbol lease conflicts and acquire/renew under lock."""
        exact_key = f"{prefix}{rel_path}:{symbol}"
        wild_key = f"{prefix}{rel_path}:*"
        prefix_scan = f"{prefix}{rel_path}:"
        expires_at = time.time() + (ttl_ms / 1000.0)
        with self._lock:
            self._purge_expired()
            rows = self._conn.execute(
                "SELECT k, v FROM bus_kv WHERE k >= ? AND k < ?",
                (prefix_scan, prefix_scan[:-1] + chr(ord(prefix_scan[-1]) + 1)),
            ).fetchall()
            for k, holder in rows:
                if not holder or holder == agent_id:
                    continue
                sym = k[len(prefix_scan) :]
                if symbol == "*" or sym == "*" or sym == symbol:
                    self._conn.commit()
                    return False
            self._conn.execute(
                "INSERT OR REPLACE INTO bus_kv (k, v, expires_at) VALUES (?, ?, ?)",
                (exact_key, str(agent_id), expires_at),
            )
            self._conn.commit()
            return True

    async def xadd(
        self,
        stream: str,
        fields: dict[str, Any],
        maxlen: int | None = 1000,
        approximate: bool = True,
    ) -> str:
        ev_type = str(fields.get("type", "EVENT"))
        payload = str(fields.get("payload", "{}"))
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO bus_stream (stream, entry_id, type, payload) VALUES (?, '', ?, ?)",
                (stream, ev_type, payload),
            )
            seq = cur.lastrowid
            entry_id = f"{seq}-0"
            self._conn.execute(
                "UPDATE bus_stream SET entry_id = ? WHERE seq = ?",
                (entry_id, seq),
            )
            if maxlen and maxlen > 0:
                self._conn.execute(
                    """
                    DELETE FROM bus_stream WHERE stream = ? AND seq NOT IN (
                        SELECT seq FROM bus_stream WHERE stream = ? ORDER BY seq DESC LIMIT ?
                    )
                    """,
                    (stream, stream, int(maxlen)),
                )
            self._conn.commit()
            return entry_id

    async def xread(
        self,
        streams: dict[str, str],
        count: int = 50,
        block: int | None = None,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        import asyncio

        results: list[tuple[str, list[tuple[str, dict[str, str]]]]] = []
        parsed_cursors: dict[str, int] = {}
        with self._lock:
            for stream, cur_str in streams.items():
                if cur_str == "$":
                    row = self._conn.execute(
                        "SELECT COALESCE(MAX(seq), 0) FROM bus_stream WHERE stream = ?",
                        (stream,),
                    ).fetchone()
                    parsed_cursors[stream] = int(row[0]) if row else 0
                else:
                    parsed_cursors[stream] = self._parse_cursor(cur_str)

        deadline = time.monotonic() + (block / 1000.0) if (block and block > 0) else 0.0
        while True:
            results = []
            with self._lock:
                for stream, min_seq in parsed_cursors.items():
                    rows = self._conn.execute(
                        "SELECT entry_id, type, payload FROM bus_stream "
                        "WHERE stream = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
                        (stream, min_seq, int(count)),
                    ).fetchall()
                    if rows:
                        entries = [
                            (r[0], {"type": r[1], "payload": r[2]}) for r in rows
                        ]
                        results.append((stream, entries))
            if results or not block or time.monotonic() >= deadline:
                return results
            await asyncio.sleep(min(0.1, max(0.02, deadline - time.monotonic())))

    async def xrevrange(
        self,
        stream: str,
        max_id: str = "+",
        min_id: str = "-",
        count: int = 100,
    ) -> list[tuple[str, dict[str, str]]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT entry_id, type, payload FROM bus_stream "
                "WHERE stream = ? ORDER BY seq DESC LIMIT ?",
                (stream, int(count)),
            ).fetchall()
            return [(r[0], {"type": r[1], "payload": r[2]}) for r in rows]


_ACQUIRE_LEASE_LUA = """
local holder = redis.call('get', KEYS[1])
local wild = redis.call('get', KEYS[2])
if wild and wild ~= ARGV[1] then
    return 0
end
if holder == ARGV[1] then
    redis.call('pexpire', KEYS[1], tonumber(ARGV[2]))
    return 1
elseif not holder then
    redis.call('set', KEYS[1], ARGV[1], 'PX', tonumber(ARGV[2]))
    return 1
else
    return 0
end
"""


class BusStore:
    """Encapsulates Redis Hot Plane (with SQLite embedded fallback) and SQLite Cold Plane."""

    def __init__(
        self,
        redis_url: str | None = None,
        sqlite_path: str | None = None,
        repo_root: str | Path | None = None,
    ) -> None:
        self.repo_root = Path(repo_root).resolve() if repo_root else None
        self.repo_hash = compute_repo_hash(self.repo_root)
        env_redis = os.getenv("MESI_REDIS_URL", "").strip()
        self.redis_url = (
            redis_url
            if redis_url is not None
            else (env_redis or "redis://127.0.0.1:6379")
        )
        self.sqlite_path = resolve_state_db_path(
            repo_root=self.repo_root,
            sqlite_path=sqlite_path,
        )
        self._redis: Any | None = None
        self._sqlite: sqlite3.Connection | None = None
        self._using_embedded = False

    def key(self, category: str, *parts: str) -> str:
        """Build a workspace-namespaced MESI key."""
        prefix = f"mesi:{self.repo_hash}" if self.repo_hash else "mesi"
        if parts:
            suffix = ":".join(parts)
            return f"{prefix}:{category}:{suffix}"
        return f"{prefix}:{category}"

    def pattern(self, category: str) -> str:
        """Build a Redis/backend scan pattern scoped to this workspace namespace."""
        prefix = f"mesi:{self.repo_hash}" if self.repo_hash else "mesi"
        return f"{prefix}:{category}:*"

    @property
    def stream_key(self) -> str:
        return f"stream:bus:events:{self.repo_hash}" if self.repo_hash else "stream:bus:events"

    @property
    def using_embedded_backend(self) -> bool:
        return self._using_embedded

    async def connect(self) -> None:
        """Open SQLite WAL Cold Plane and Redis (or embedded SQLite fallback) Hot Plane."""
        self._sqlite = sqlite3.connect(
            self.sqlite_path, timeout=5.0, check_same_thread=False
        )
        self._sqlite.execute("PRAGMA journal_mode=WAL")
        self._sqlite.execute("PRAGMA busy_timeout=5000")
        self._init_cold_schema(self._sqlite)

        mode_hint = (self.redis_url or "").strip().lower()
        if mode_hint in ("none", "memory", "sqlite", "embedded", ""):
            self._redis = EmbeddedSqliteBusBackend(self.sqlite_path)
            self._using_embedded = True
            return

        client = redis.from_url(self.redis_url, decode_responses=True, protocol=2)
        try:
            await client.ping()
            self._redis = client
            self._using_embedded = False
        except Exception as exc:
            try:
                await client.aclose()
            except Exception:
                pass
            print(
                f"[mesi-bus] Redis unavailable ({exc}); falling back to embedded SQLite bus at {self.sqlite_path}",
                file=sys.stderr,
                flush=True,
            )
            self._redis = EmbeddedSqliteBusBackend(self.sqlite_path)
            self._using_embedded = True

    @staticmethod
    def _init_cold_schema(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS wal_facts (
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL,
                author TEXT,
                scope_glob TEXT DEFAULT '*',
                ts REAL
            )
            """
        )
        cols = {
            r[1] for r in conn.execute("PRAGMA table_info(wal_facts)").fetchall()
        }
        if "scope_glob" not in cols:
            conn.execute(
                "ALTER TABLE wal_facts ADD COLUMN scope_glob TEXT DEFAULT '*'"
            )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tombstones (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                summary TEXT,
                error_sig TEXT,
                rel_path TEXT DEFAULT '',
                ts REAL
            )
            """
        )
        t_cols = {
            r[1] for r in conn.execute("PRAGMA table_info(tombstones)").fetchall()
        }
        if "rel_path" not in t_cols:
            conn.execute(
                "ALTER TABLE tombstones ADD COLUMN rel_path TEXT DEFAULT ''"
            )

        conn.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS tombstones_fts USING fts5(
                tombstone_id UNINDEXED,
                summary,
                error_sig,
                rel_path
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS execution_capsules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                capsule_id TEXT UNIQUE NOT NULL,
                from_agent TEXT NOT NULL,
                target_agent TEXT,
                summary TEXT NOT NULL,
                next_step TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                ts REAL NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry_counters (
                k TEXT PRIMARY KEY,
                val INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.commit()

    async def close(self) -> None:
        """Close Hot Plane and SQLite connections."""
        if self._redis is not None:
            close_fn = getattr(self._redis, "aclose", None) or self._redis.close
            await close_fn()
            self._redis = None
        if self._sqlite is not None:
            self._sqlite.close()
            self._sqlite = None

    @property
    def redis(self) -> Any:
        if self._redis is None:
            raise RuntimeError("BusStore not connected; call connect() first")
        return self._redis

    @property
    def sqlite(self) -> sqlite3.Connection:
        if self._sqlite is None:
            raise RuntimeError("BusStore not connected; call connect() first")
        return self._sqlite

    # ------------------------------------------------------------------
    # Hot Plane: atomic leases & hard write-gate inspection
    # ------------------------------------------------------------------
    async def find_conflicting_lease(
        self, rel_path: str, agent_id: str, symbol: str | None = None
    ) -> tuple[str, str] | None:
        """Return (symbol, holder) if another agent holds a conflicting lease on `rel_path`."""
        prefix = self.key("lease", rel_path) + ":"
        lease_keys = sorted(await self.redis.keys(f"{prefix}*"))
        for lkey in lease_keys:
            sym = lkey[len(prefix) :]
            holder = await self.redis.get(lkey)
            if not holder or holder == agent_id:
                continue
            if symbol is None or symbol == "*" or sym == "*" or sym == symbol:
                return sym, holder
        return None

    async def acquire_lease(
        self, rel_path: str, symbol: str, agent_id: str, ttl_ms: int = 30000
    ) -> bool:
        """Atomically acquire or re-entrantly renew an exclusive write lease."""
        if self._using_embedded and isinstance(self._redis, EmbeddedSqliteBusBackend):
            lease_prefix = f"{self.key('lease')}:"
            return self._redis.acquire_lease_sync(
                lease_prefix, rel_path, symbol, agent_id, ttl_ms
            )
        if symbol == "*":
            conflict = await self.find_conflicting_lease(
                rel_path, agent_id, symbol=symbol
            )
            if conflict is not None:
                return False
        key = self.key("lease", rel_path, symbol)
        wild_key = self.key("lease", rel_path, "*")
        granted = await self.redis.eval(
            _ACQUIRE_LEASE_LUA, 2, key, wild_key, agent_id, str(ttl_ms)
        )
        return int(granted or 0) == 1

    async def release_lease(self, rel_path: str, symbol: str, agent_id: str) -> None:
        """Release a lease only if held by the given agent."""
        key = self.key("lease", rel_path, symbol)
        script = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """
        await self.redis.eval(script, 1, key, agent_id)

    async def list_agent_leases(self, agent_id: str) -> list[tuple[str, str]]:
        """List all (rel_path, symbol) leases currently held by `agent_id`."""
        prefix = self.key("lease") + ":"
        keys = sorted(await self.redis.keys(f"{prefix}*"))
        held: list[tuple[str, str]] = []
        for k in keys:
            holder = await self.redis.get(k)
            if holder == agent_id:
                rest = k[len(prefix) :]
                if ":" in rest:
                    rel_path, sym = rest.rsplit(":", 1)
                else:
                    rel_path, sym = rest, "*"
                held.append((rel_path, sym))
        return held

    # ------------------------------------------------------------------
    # Hot Plane: event stream
    # ------------------------------------------------------------------
    async def publish_event(
        self, event_type: str, payload: dict[str, Any], maxlen: int = 1000
    ) -> str:
        """Publish an event to the workspace-scoped bounded bus stream."""
        fields = {
            "type": event_type,
            "payload": json.dumps(payload, separators=(",", ":")),
        }
        return await self.redis.xadd(
            self.stream_key, fields, maxlen=maxlen, approximate=True
        )

    # ------------------------------------------------------------------
    # Hot Plane: MESI symbol state, readers & persistent write-gate invalidations
    # ------------------------------------------------------------------
    async def read_symbol(self, rel_path: str, symbol: str) -> dict[str, str] | None:
        return await self.redis.hgetall(self.key("sym", rel_path, symbol))

    async def write_symbol(
        self, rel_path: str, symbol: str, sig_hash: str, signature: str
    ) -> None:
        await self.redis.hset(
            self.key("sym", rel_path, symbol),
            mapping={
                "sig_hash": sig_hash,
                "signature": signature,
                "updated_at": str(time.time()),
            },
        )

    async def add_reader(self, rel_path: str, agent_id: str) -> None:
        await self.redis.sadd(self.key("readers", rel_path), agent_id)

    async def get_readers(self, rel_path: str) -> set[str]:
        return set(await self.redis.smembers(self.key("readers", rel_path)))

    async def invalidate_peer(
        self,
        agent_id: str,
        rel_path: str,
        symbol: str,
        old_sig: str,
        new_sig: str,
        reason: str = "",
        publish_notice: bool = True,
    ) -> None:
        """Record persistent write-gate invalidation for `agent_id` and emit a delta notice."""
        key = self.key("invalid", agent_id)
        field = f"{rel_path}:{symbol}"
        diff_val = f"{old_sig} -> {new_sig}" if not reason else f"{old_sig} -> {new_sig} ({reason})"
        await self.redis.hset(key, field, diff_val)
        self.incr_counter("blast_invalidations", 1)
        if publish_notice:
            await self.publish_event(
                "MESI_INVALIDATE",
                {
                    "agent_id": "watcher",
                    "target": agent_id,
                    "rel_path": rel_path,
                    "symbol": symbol,
                    "diff": diff_val,
                },
            )

    async def get_file_invalidations(
        self, agent_id: str, rel_path: str
    ) -> list[tuple[str, str]]:
        """Return persistent write-gate invalidations for `agent_id` matching `rel_path`."""
        entries = await self.redis.hgetall(self.key("invalid", agent_id))
        return [
            (field, diff)
            for field, diff in entries.items()
            if field.rsplit(":", 1)[0] == rel_path
        ]

    async def clear_file_invalidations(
        self, agent_id: str, rel_path: str
    ) -> list[tuple[str, str]]:
        """Clear ONLY invalidation fields for `rel_path` (e.g., on fresh read or conflict ack)."""
        key = self.key("invalid", agent_id)
        entries = await self.redis.hgetall(key)
        matching = [
            (field, diff)
            for field, diff in entries.items()
            if field.rsplit(":", 1)[0] == rel_path
        ]
        if matching:
            await self.redis.hdel(key, *[f for f, _ in matching])
        return matching

    async def get_cursor(self, agent_id: str) -> str:
        val = await self.redis.get(self.key("cursor", agent_id))
        return val or "0-0"

    async def set_cursor(self, agent_id: str, cursor: str) -> None:
        await self.redis.set(self.key("cursor", agent_id), cursor)

    # ------------------------------------------------------------------
    # Hot Plane: breakpoint pause flags (Phase 4 control plane)
    # ------------------------------------------------------------------
    async def set_agent_paused(self, agent_id: str, paused: bool) -> None:
        pkey = self.key("pause", agent_id)
        if paused:
            await self.redis.set(pkey, "1")
            await self.publish_event(
                "AGENT_PAUSED", {"agent_id": agent_id, "operator": "mission-control"}
            )
        else:
            await self.redis.delete(pkey)
            await self.publish_event(
                "AGENT_RESUMED", {"agent_id": agent_id, "operator": "mission-control"}
            )

    async def is_agent_paused(self, agent_id: str) -> bool:
        val = await self.redis.get(self.key("pause", agent_id))
        return val == "1"

    # ------------------------------------------------------------------
    # Hot Plane: delta draining (NEVER wipes mesi:invalid:{agent})
    # ------------------------------------------------------------------
    async def drain_delta(self, agent_id: str) -> str:
        """Return unread [BUS_DELTA] stream events without erasing write-gate invalidations."""
        parts: list[str] = []

        cursor = await self.get_cursor(agent_id)
        events = await self.redis.xread({self.stream_key: cursor}, count=50)
        new_cursor = cursor
        for _stream, entries in events:
            for entry_id, fields in entries:
                new_cursor = entry_id
                payload_raw = fields.get("payload", "{}")
                try:
                    payload = json.loads(payload_raw)
                except json.JSONDecodeError:
                    payload = {}
                if payload.get("agent_id") == agent_id:
                    continue
                target = payload.get("target")
                if target is not None and target != agent_id:
                    continue
                event_type = fields.get("type", payload.get("type", "event"))
                if event_type == "MESI_INVALIDATE":
                    rel = payload.get("rel_path", "")
                    sym = payload.get("symbol", "")
                    diff = payload.get("diff", "")
                    parts.append(f"[MESI_INVALIDATE] {rel}:{sym} {diff}")
                else:
                    parts.append(f"[BUS_EVENT] {event_type}: {payload}")

        if new_cursor != cursor:
            await self.set_cursor(agent_id, new_cursor)

        if not parts:
            return ""
        return "[BUS_DELTA]\n" + "\n".join(parts)

    # ------------------------------------------------------------------
    # Cold Plane: scoped WAL facts, FTS tombstones, handoff capsules, telemetry
    # ------------------------------------------------------------------
    def upsert_fact(
        self,
        key: str,
        value: str,
        author: str | None = None,
        scope_glob: str = "*",
    ) -> None:
        self.sqlite.execute(
            "INSERT OR REPLACE INTO wal_facts (k, v, author, scope_glob, ts) VALUES (?, ?, ?, ?, ?)",
            (key, value, author, scope_glob or "*", time.time()),
        )
        self.sqlite.commit()

    def get_latest_facts(
        self, limit: int = 15, scope_paths: Iterable[str] | None = None
    ) -> list[dict[str, str]]:
        rows = self.sqlite.execute(
            "SELECT k, v, author, COALESCE(scope_glob, '*'), ts "
            "FROM wal_facts ORDER BY ts DESC LIMIT ?",
            (limit * 3 if scope_paths else limit,),
        ).fetchall()
        paths = [str(p).replace("\\", "/") for p in (scope_paths or []) if p]
        items: list[dict[str, str]] = []
        for r in rows:
            glob_pat = r[3] or "*"
            if paths and glob_pat not in ("*", "**", "**/*"):
                patterns = [glob_pat, glob_pat.rstrip("/") + "/*"]
                if "/**/" in glob_pat:
                    patterns.append(glob_pat.replace("/**/", "/"))
                if not any(
                    fnmatch(fp, pat) for pat in patterns for fp in paths
                ):
                    continue
            items.append(
                {
                    "k": r[0],
                    "v": r[1],
                    "author": r[2],
                    "scope_glob": glob_pat,
                    "ts": str(r[4]),
                }
            )
            if len(items) >= limit:
                break
        return items

    def add_tombstone(
        self, summary: str, error_sig: str, rel_path: str = ""
    ) -> int:
        norm_rel = str(rel_path or "").replace("\\", "/").strip()
        cur = self.sqlite.execute(
            "INSERT INTO tombstones (summary, error_sig, rel_path, ts) VALUES (?, ?, ?, ?)",
            (summary, error_sig, norm_rel, time.time()),
        )
        tid = int(cur.lastrowid or 0)
        try:
            self.sqlite.execute(
                "INSERT INTO tombstones_fts (tombstone_id, summary, error_sig, rel_path) VALUES (?, ?, ?, ?)",
                (tid, summary, error_sig, norm_rel),
            )
        except sqlite3.Error:
            pass
        self.sqlite.commit()
        return tid

    def get_latest_tombstones(self, limit: int = 8) -> list[dict[str, str]]:
        rows = self.sqlite.execute(
            "SELECT summary, error_sig, COALESCE(rel_path, ''), ts "
            "FROM tombstones ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [
            {
                "summary": r[0],
                "error_sig": r[1],
                "rel_path": r[2],
                "ts": str(r[3]),
            }
            for r in rows
        ]

    def match_tombstones(
        self, error_text: str = "", rel_path: str = "", limit: int = 3
    ) -> list[dict[str, str]]:
        """Match recorded failure tombstones via rel_path or SQLite FTS5 tokens."""
        results: list[dict[str, str]] = []
        seen: set[tuple[str, str]] = set()
        norm_rel = str(rel_path or "").replace("\\", "/").strip()

        if norm_rel:
            rows = self.sqlite.execute(
                "SELECT summary, error_sig, COALESCE(rel_path, ''), ts "
                "FROM tombstones WHERE rel_path = ? ORDER BY id DESC LIMIT ?",
                (norm_rel, limit),
            ).fetchall()
            for r in rows:
                sig_key = (r[0], r[1])
                if sig_key not in seen:
                    seen.add(sig_key)
                    results.append(
                        {"summary": r[0], "error_sig": r[1], "rel_path": r[2], "ts": str(r[3])}
                    )

        tokens = [
            tok
            for tok in re.findall(r"[A-Za-z0-9_]{3,32}", error_text or "")
            if tok.upper() not in {"AND", "OR", "NOT", "NEAR", "ERROR", "FILE"}
        ][:8]
        if tokens and len(results) < limit:
            fts_expr = " OR ".join(tokens)
            try:
                rows = self.sqlite.execute(
                    """
                    SELECT t.summary, t.error_sig, COALESCE(t.rel_path, ''), t.ts
                    FROM tombstones_fts f
                    JOIN tombstones t ON t.id = f.tombstone_id
                    WHERE tombstones_fts MATCH ?
                    ORDER BY bm25(tombstones_fts), t.id DESC
                    LIMIT ?
                    """,
                    (fts_expr, limit),
                ).fetchall()
                for r in rows:
                    sig_key = (r[0], r[1])
                    if sig_key not in seen:
                        seen.add(sig_key)
                        results.append(
                            {
                                "summary": r[0],
                                "error_sig": r[1],
                                "rel_path": r[2],
                                "ts": str(r[3]),
                            }
                        )
            except sqlite3.Error:
                pass

        return results[:limit]

    def save_capsule(
        self,
        capsule_id: str,
        from_agent: str,
        target_agent: str | None,
        summary: str,
        next_step: str,
        payload: dict[str, Any],
    ) -> None:
        self.sqlite.execute(
            """
            INSERT OR REPLACE INTO execution_capsules
            (capsule_id, from_agent, target_agent, summary, next_step, payload_json, ts)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                capsule_id,
                from_agent,
                target_agent or "",
                summary,
                next_step,
                json.dumps(payload, separators=(",", ":")),
                time.time(),
            ),
        )
        self.sqlite.commit()

    def get_latest_capsules(
        self, agent_id: str | None = None, limit: int = 3
    ) -> list[dict[str, Any]]:
        if agent_id:
            rows = self.sqlite.execute(
                """
                SELECT capsule_id, from_agent, target_agent, summary, next_step, payload_json, ts
                FROM execution_capsules
                WHERE target_agent = ? OR target_agent = '' OR target_agent IS NULL
                ORDER BY id DESC LIMIT ?
                """,
                (agent_id, limit),
            ).fetchall()
        else:
            rows = self.sqlite.execute(
                "SELECT capsule_id, from_agent, target_agent, summary, next_step, payload_json, ts "
                "FROM execution_capsules ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                payload = json.loads(r[5])
            except json.JSONDecodeError:
                payload = {}
            out.append(
                {
                    "capsule_id": r[0],
                    "from_agent": r[1],
                    "target_agent": r[2],
                    "summary": r[3],
                    "next_step": r[4],
                    "payload": payload,
                    "ts": r[6],
                }
            )
        return out

    def incr_counter(self, name: str, delta: int = 1) -> int:
        if delta == 0:
            return self.get_counters().get(name, 0)
        self.sqlite.execute(
            """
            INSERT INTO telemetry_counters (k, val) VALUES (?, ?)
            ON CONFLICT(k) DO UPDATE SET val = val + excluded.val
            """,
            (name, int(delta)),
        )
        self.sqlite.commit()
        row = self.sqlite.execute(
            "SELECT val FROM telemetry_counters WHERE k = ?", (name,)
        ).fetchone()
        return int(row[0]) if row else 0

    def get_counters(self) -> dict[str, int]:
        rows = self.sqlite.execute(
            "SELECT k, val FROM telemetry_counters"
        ).fetchall()
        return {r[0]: int(r[1]) for r in rows}

    # ------------------------------------------------------------------
    # Cold-Start Register Dump
    # ------------------------------------------------------------------
    def build_register_dump(
        self, agent_id: str, scope_paths: Iterable[str] | None = None
    ) -> str:
        """Compile a token-budgeted summary (WAL invariants, tombstones, handoffs)."""
        facts = self.get_latest_facts(15, scope_paths=scope_paths)
        tombstones = self.get_latest_tombstones(8)
        capsules = self.get_latest_capsules(agent_id=agent_id, limit=2)
        lines: list[str] = ["[COLD_START_REGISTER_DUMP]"]
        if facts:
            lines.append("WAL_INVARIANTS:")
            for f in facts:
                scope_tag = (
                    f" [scope={f['scope_glob']}]"
                    if f.get("scope_glob") not in (None, "", "*")
                    else ""
                )
                lines.append(
                    f"  {f['k']} = {f['v']} (author={f['author']}{scope_tag})"
                )
        if tombstones:
            lines.append("TOMBSTONES:")
            for t in tombstones:
                rp = f" file={t['rel_path']}" if t.get("rel_path") else ""
                lines.append(f"  {t['summary']} (error_sig={t['error_sig']}{rp})")
        if capsules:
            lines.append("HANDOFF_CAPSULES:")
            for c in capsules:
                lines.append(
                    f"  [{c['capsule_id']} from={c['from_agent']}] {c['summary']} | next: {c['next_step']}"
                )
        lines.append("[/COLD_START_REGISTER_DUMP]")
        return "\n".join(lines)
