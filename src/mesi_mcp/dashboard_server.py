"""FastAPI + WebSocket Mission Control telemetry & orchestration server for MESI-Bus."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import redis.asyncio as redis
from starlette.middleware.base import BaseHTTPMiddleware
import uvicorn

from mesi_mcp.graph import CodePropertyGraph
from mesi_mcp.orchestrator import AGENT_ID_RE, AgentOrchestrator
from mesi_mcp.store import (
    BusStore,
    EmbeddedSqliteBusBackend,
    compute_repo_hash,
    resolve_state_db_path,
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
UI_DIR = Path(__file__).resolve().parent / "ui"
MESI_SQLITE_PATH = os.getenv("MESI_SQLITE_PATH", str(REPO_ROOT / ".mesi" / "state.db"))
REDIS_URL = os.getenv("MESI_REDIS_URL", "redis://127.0.0.1:6379")


class CacheControlMiddleware(BaseHTTPMiddleware):
    """Disable browser caching on Studio static UI assets."""

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        response = await call_next(request)
        path = request.url.path
        if (
            path in ("/", "/styles.css", "/bus_canvas.js", "/app.js")
            or path.startswith("/static/")
        ):
            response.headers["Cache-Control"] = "no-store"
        return response


# ---------------------------------------------------------------------------
# Telemetry Store
# ---------------------------------------------------------------------------


class TelemetryStore:
    """Read-safe Redis/Embedded Hot Plane + SQLite Cold Plane inspector for Mission Control."""

    def __init__(
        self,
        redis_url: str = REDIS_URL,
        sqlite_path: str = MESI_SQLITE_PATH,
    ) -> None:
        self.redis_url = redis_url
        self.sqlite_path = sqlite_path
        self._sqlite_overridden = bool(os.getenv("MESI_SQLITE_PATH"))
        self._redis: Any | None = None
        self._using_embedded = False
        self._embedded_backends: dict[str, EmbeddedSqliteBusBackend] = {}
        self._active_embedded_db: str = ""
        self._symbols_cache_key: tuple[Any, ...] | None = None
        self._symbols_cache: list[dict[str, Any]] = []

    def active_repo_dir(self, orchestrator: Any | None = None) -> str:
        if orchestrator is not None:
            active_repo = (
                getattr(orchestrator, "active_repo_dir", "")
                or (orchestrator.get_watcher_info().get("repo_dir") or "")
            )
            if active_repo:
                return str(active_repo)
        return os.getenv("MESI_DEFAULT_REPO", "").strip()

    def active_repo_hash(self, orchestrator: Any | None = None) -> str:
        repo_dir = self.active_repo_dir(orchestrator)
        return compute_repo_hash(repo_dir) if repo_dir else ""

    def active_stream_key(self, orchestrator: Any | None = None) -> str:
        rh = self.active_repo_hash(orchestrator)
        return f"stream:bus:events:{rh}" if rh else "stream:bus:events"

    def active_key_prefix(self, orchestrator: Any | None = None) -> str:
        rh = self.active_repo_hash(orchestrator)
        return f"mesi:{rh}" if rh else "mesi"

    def pattern(self, category: str, orchestrator: Any | None = None) -> str:
        return f"{self.active_key_prefix(orchestrator)}:{category}:*"

    @property
    def stream_key(self) -> str:
        return self.active_stream_key()

    def active_sqlite_path(self, orchestrator: Any | None = None) -> str:
        """Follow user-selected workspace WAL when MESI_SQLITE_PATH env is not pinned."""
        if not self._sqlite_overridden:
            active_repo = self.active_repo_dir(orchestrator)
            if active_repo:
                base = Path(active_repo)
                v2_db = base / ".mesi" / "state.db"
                legacy_db = base / ".mesi_wal.db"
                if v2_db.exists():
                    return str(v2_db)
                if legacy_db.exists():
                    return str(legacy_db)
                return str(v2_db)
        return self.sqlite_path

    def _get_embedded_backend(self, db_path: str) -> EmbeddedSqliteBusBackend:
        resolved_key = str(Path(resolve_state_db_path(sqlite_path=db_path)).resolve())
        backend = self._embedded_backends.get(resolved_key)
        if backend is None:
            backend = EmbeddedSqliteBusBackend(resolved_key)
            self._embedded_backends[resolved_key] = backend
        return backend

    def ensure_backend(self, orchestrator: Any | None = None) -> Any:
        """Keep embedded SQLite hot-plane aligned with the active workspace DB."""
        if not self._using_embedded:
            return self._redis
        target_db = resolve_state_db_path(
            sqlite_path=self.active_sqlite_path(orchestrator=orchestrator)
        )
        norm_key = str(Path(target_db).resolve())
        if norm_key != self._active_embedded_db or self._redis is None:
            self._redis = self._get_embedded_backend(norm_key)
            self._active_embedded_db = norm_key
        return self._redis

    async def connect(self) -> None:
        hint = (self.redis_url or "").strip().lower()
        if hint in ("none", "memory", "sqlite", "embedded", ""):
            self._using_embedded = True
            self.ensure_backend()
            return
        client = redis.from_url(
            self.redis_url,
            decode_responses=True,
            protocol=2,
        )
        try:
            await client.ping()
            self._redis = client
            self._using_embedded = False
        except Exception:
            try:
                await client.aclose()
            except Exception:
                pass
            self._using_embedded = True
            self.ensure_backend()

    async def close(self) -> None:
        closed_ids: set[int] = set()
        if self._redis is not None:
            closed_ids.add(id(self._redis))
            close_fn = getattr(self._redis, "aclose", None) or self._redis.close
            await close_fn()
            self._redis = None
        for backend in self._embedded_backends.values():
            if id(backend) not in closed_ids:
                closed_ids.add(id(backend))
                await backend.close()
        self._embedded_backends.clear()
        self._active_embedded_db = ""

    @property
    def redis(self) -> Any:
        if self._redis is None:
            raise RuntimeError("TelemetryStore not connected")
        return self._redis

    def _read_sqlite(
        self, sqlite_path_override: str | None = None
    ) -> tuple[
        list[dict[str, Any]],
        list[dict[str, Any]],
        dict[str, int],
        dict[str, int],
        list[dict[str, Any]],
    ]:
        """Safely read wal_facts, tombstones, counters, graph stats, and capsules from SQLite WAL."""
        db_path = Path(sqlite_path_override or self.sqlite_path)
        empty_counters: dict[str, int] = {
            "conflicts_preempted": 0,
            "lease_conflicts_blocked": 0,
            "blast_invalidations": 0,
            "tokens_saved_est": 0,
            "tokens_raw_est": 0,
            "context_queries": 0,
        }
        empty_graph = {"nodes": 0, "edges": 0}
        if not db_path.exists():
            return [], [], empty_counters, empty_graph, []
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(str(db_path), timeout=5.0)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=5000")
            facts_rows: list[dict[str, Any]] = []
            tomb_rows: list[dict[str, Any]] = []
            capsule_rows: list[dict[str, Any]] = []
            counters = dict(empty_counters)
            graph_stats = dict(empty_graph)

            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            if "wal_facts" in tables:
                cols = {r[1] for r in conn.execute("PRAGMA table_info(wal_facts)").fetchall()}
                if "scope_glob" in cols:
                    facts_rows = [
                        {"k": r[0], "v": r[1], "author": r[2], "scope_glob": r[3], "ts": r[4]}
                        for r in conn.execute(
                            "SELECT k, v, author, COALESCE(scope_glob, '*'), ts FROM wal_facts ORDER BY ts DESC LIMIT 30"
                        ).fetchall()
                    ]
                else:
                    facts_rows = [
                        {"k": r[0], "v": r[1], "author": r[2], "scope_glob": "*", "ts": r[3]}
                        for r in conn.execute(
                            "SELECT k, v, author, ts FROM wal_facts ORDER BY ts DESC LIMIT 30"
                        ).fetchall()
                    ]
            if "tombstones" in tables:
                t_cols = {r[1] for r in conn.execute("PRAGMA table_info(tombstones)").fetchall()}
                if "rel_path" in t_cols:
                    tomb_rows = [
                        {"id": r[0], "summary": r[1], "error_sig": r[2], "rel_path": r[3], "ts": r[4]}
                        for r in conn.execute(
                            "SELECT id, summary, error_sig, COALESCE(rel_path, ''), ts FROM tombstones ORDER BY id DESC LIMIT 20"
                        ).fetchall()
                    ]
                else:
                    tomb_rows = [
                        {"id": r[0], "summary": r[1], "error_sig": r[2], "rel_path": "", "ts": r[3]}
                        for r in conn.execute(
                            "SELECT id, summary, error_sig, ts FROM tombstones ORDER BY id DESC LIMIT 20"
                        ).fetchall()
                    ]
            if "telemetry_counters" in tables:
                for ck, cv in conn.execute("SELECT k, val FROM telemetry_counters").fetchall():
                    counters[ck] = int(cv)
            if "graph_nodes" in tables and "graph_edges" in tables:
                nc = conn.execute("SELECT COUNT(*) FROM graph_nodes").fetchone()
                ec = conn.execute("SELECT COUNT(*) FROM graph_edges").fetchone()
                graph_stats = {"nodes": int(nc[0]) if nc else 0, "edges": int(ec[0]) if ec else 0}
            if "execution_capsules" in tables:
                for r in conn.execute(
                    "SELECT capsule_id, from_agent, target_agent, summary, next_step, ts "
                    "FROM execution_capsules ORDER BY id DESC LIMIT 8"
                ).fetchall():
                    capsule_rows.append(
                        {
                            "capsule_id": r[0],
                            "from_agent": r[1],
                            "target_agent": r[2],
                            "summary": r[3],
                            "next_step": r[4],
                            "ts": r[5],
                        }
                    )
            return facts_rows, tomb_rows, counters, graph_stats, capsule_rows
        except sqlite3.Error:
            return [], [], empty_counters, empty_graph, []
        finally:
            if conn is not None:
                conn.close()

    def _ensure_sqlite_conn(self, sqlite_path_override: str | None = None) -> sqlite3.Connection:
        target = Path(sqlite_path_override or self.sqlite_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(target), timeout=5.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        BusStore._init_cold_schema(conn)
        return conn

    def _write_sqlite_fact(
        self,
        key: str,
        value: str,
        author: str,
        scope_glob: str = "*",
        sqlite_path_override: str | None = None,
    ) -> None:
        conn = self._ensure_sqlite_conn(sqlite_path_override)
        try:
            conn.execute(
                "INSERT OR REPLACE INTO wal_facts (k, v, author, scope_glob, ts) VALUES (?, ?, ?, ?, ?)",
                (key, value, author, scope_glob or "*", time.time()),
            )
            conn.commit()
        finally:
            conn.close()

    def _write_sqlite_tombstone(
        self,
        summary: str,
        error_sig: str,
        rel_path: str = "",
        sqlite_path_override: str | None = None,
    ) -> None:
        conn = self._ensure_sqlite_conn(sqlite_path_override)
        try:
            cur = conn.execute(
                "INSERT INTO tombstones (summary, error_sig, rel_path, ts) VALUES (?, ?, ?, ?)",
                (summary, error_sig, rel_path, time.time()),
            )
            tid = int(cur.lastrowid or 0)
            try:
                conn.execute(
                    "INSERT INTO tombstones_fts (tombstone_id, summary, error_sig, rel_path) VALUES (?, ?, ?, ?)",
                    (tid, summary, error_sig, rel_path),
                )
            except sqlite3.Error:
                pass
            conn.commit()
        finally:
            conn.close()

    def _incr_sqlite_counter(
        self, name: str, delta: int = 1, sqlite_path_override: str | None = None
    ) -> None:
        conn = self._ensure_sqlite_conn(sqlite_path_override)
        try:
            conn.execute(
                """
                INSERT INTO telemetry_counters (k, val) VALUES (?, ?)
                ON CONFLICT(k) DO UPDATE SET val = val + excluded.val
                """,
                (name, int(delta)),
            )
            conn.commit()
        finally:
            conn.close()

    async def get_last_events(
        self,
        limit: int = 120,
        stream_key: str = "stream:bus:events",
    ) -> list[dict[str, Any]]:
        rev = await self.redis.xrevrange(stream_key, "+", "-", count=limit)
        events: list[dict[str, Any]] = []
        for entry_id, fields in rev:
            payload_raw = fields.get("payload", "{}")
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError:
                payload = {}
            events.append(
                {
                    "id": entry_id,
                    "type": fields.get("type", payload.get("type", "EVENT")),
                    "payload": payload,
                }
            )
        events.reverse()
        return events

    async def _collect_keys(
        self, category: str, prefix: str
    ) -> list[tuple[str, str]]:
        """Collect `(full_redis_key, remainder_after_category)` matching active prefix (+ legacy fallback)."""
        prefixes = [prefix]
        if prefix != "mesi":
            prefixes.append("mesi")
        out: list[tuple[str, str]] = []
        seen: set[str] = set()
        for pfx in prefixes:
            pat = f"{pfx}:{category}:*"
            cat_head = f"{pfx}:{category}:"
            for k in sorted(await self.redis.keys(pat)):
                if k in seen:
                    continue
                seen.add(k)
                out.append((k, k[len(cat_head) :]))
        return out

    async def build_snapshot(
        self, orchestrator: AgentOrchestrator | None = None
    ) -> dict[str, Any]:
        """Collect complete live Redis/Embedded + SQLite + CPG + Fleet runtime snapshot."""
        self.ensure_backend(orchestrator)
        prefix = self.active_key_prefix(orchestrator)
        stream_key = self.active_stream_key(orchestrator)
        active_db = self.active_sqlite_path(orchestrator=orchestrator)

        # 1. Leases
        leases: list[dict[str, Any]] = []
        for lkey, rest in await self._collect_keys("lease", prefix):
            if ":" in rest:
                rel_path, symbol = rest.rsplit(":", 1)
            else:
                rel_path, symbol = rest, ""
            holder = await self.redis.get(lkey)
            pttl = await self.redis.pttl(lkey)
            if holder:
                leases.append(
                    {
                        "key": f"{rel_path}:{symbol}",
                        "file": rel_path,
                        "symbol": symbol,
                        "holder": holder,
                        "pttl_ms": max(0, int(pttl)),
                    }
                )

        # 2. Readers
        readers: dict[str, list[str]] = {}
        for rkey, rel_path in await self._collect_keys("readers", prefix):
            members = sorted(await self.redis.smembers(rkey))
            if members:
                readers[rel_path] = members

        # 3. Invalidations
        invalidations: dict[str, dict[str, str]] = {}
        for ikey, agent_id in await self._collect_keys("invalid", prefix):
            entries = await self.redis.hgetall(ikey)
            if entries:
                invalidations.setdefault(agent_id, {}).update(entries)

        # 4. Paused Breakpoint Agents
        paused_set: set[str] = set()
        for pkey, agent_id in await self._collect_keys("pause", prefix):
            if await self.redis.get(pkey) == "1":
                paused_set.add(agent_id)

        # 5. Events (active workspace stream + legacy stream if different & active stream empty)
        events = await self.get_last_events(limit=120, stream_key=stream_key)
        if not events and stream_key != "stream:bus:events":
            events = await self.get_last_events(limit=120, stream_key="stream:bus:events")

        # 6. Symbols (cached across diffs unless symbol count, active files, or AST events change)
        sym_entries = await self._collect_keys("sym", prefix)
        symbol_count = len(sym_entries)
        active_files = set(readers.keys()) | {l["file"] for l in leases}
        for agent_invs in invalidations.values():
            for field in agent_invs:
                active_files.add(field.rsplit(":", 1)[0])

        last_ast_id = next(
            (ev["id"] for ev in reversed(events) if ev.get("type") == "AST_SIG_CHANGED"),
            "",
        )
        sym_cache_key = (
            prefix,
            symbol_count,
            last_ast_id,
            tuple(sorted(active_files)),
        )
        if self._symbols_cache_key == sym_cache_key:
            symbols = list(self._symbols_cache)
        else:
            symbols = []
            for skey, rest in sym_entries:
                if ":" in rest:
                    rel_path, symbol = rest.rsplit(":", 1)
                else:
                    rel_path, symbol = rest, ""
                if len(symbols) < 100 or rel_path in active_files:
                    data = await self.redis.hgetall(skey)
                    try:
                        updated_at = float(data.get("updated_at") or 0.0)
                    except ValueError:
                        updated_at = 0.0
                    symbols.append(
                        {
                            "file": rel_path,
                            "symbol": symbol,
                            "sig_hash": data.get("sig_hash", ""),
                            "signature": data.get("signature", ""),
                            "updated_at": updated_at,
                        }
                    )
            symbols.sort(
                key=lambda s: (s["file"] in active_files, s["updated_at"]),
                reverse=True,
            )
            symbols = symbols[:100]
            self._symbols_cache_key = sym_cache_key
            self._symbols_cache = list(symbols)

        # 7. Cursors & Agent Discovery
        cursors: dict[str, str] = {}
        for ckey, agent_id in await self._collect_keys("cursor", prefix):
            cursors[agent_id] = (await self.redis.get(ckey)) or "0-0"

        managed_agents = orchestrator.list_agents() if orchestrator else []
        managed_map = {a["id"]: a for a in managed_agents}
        for ma in managed_agents:
            ma["paused"] = ma["id"] in paused_set

        agent_ids: set[str] = (
            set(cursors.keys())
            | set(invalidations.keys())
            | set(managed_map.keys())
            | set(paused_set)
        )
        for l in leases:
            if l["holder"]:
                agent_ids.add(l["holder"])
        for members in readers.values():
            agent_ids.update(members)
        for ev in events:
            aid = ev.get("payload", {}).get("agent_id")
            if isinstance(aid, str) and aid and aid not in ("watcher", "human-operator"):
                agent_ids.add(aid)

        agents: list[dict[str, Any]] = []
        for aid in sorted(agent_ids):
            held_leases = [l for l in leases if l["holder"] == aid]
            read_files = [fp for fp, members in readers.items() if aid in members]
            inv_fields = invalidations.get(aid, {})
            if aid in paused_set:
                state = "paused"
            elif inv_fields:
                state = "invalid"
            elif held_leases:
                state = "exclusive"
            elif read_files:
                state = "shared"
            else:
                state = "idle"
            mgr = managed_map.get(aid)
            agents.append(
                {
                    "id": aid,
                    "cursor": cursors.get(aid, "0-0"),
                    "last_seen": time.time(),
                    "state": state,
                    "paused": aid in paused_set,
                    "leases": len(held_leases),
                    "readers": len(read_files),
                    "invalidations": len(inv_fields),
                    "process_status": mgr["status"] if mgr else "external",
                    "pid": mgr["pid"] if mgr else None,
                    "model": mgr["model"] if mgr else "",
                    "elapsed_s": mgr["elapsed_s"] if mgr else 0.0,
                    "retry_attempt": mgr["retry_attempt"] if mgr else 0,
                    "max_retries": mgr["max_retries"] if mgr else 0,
                    "rate_limited": mgr["rate_limited"] if mgr else False,
                    "rate_limit_hits": mgr["rate_limit_hits"] if mgr else 0,
                    "cooldown_until": mgr["cooldown_until"] if mgr else None,
                    "wait_reason": mgr["wait_reason"] if mgr else "",
                }
            )

        wal_facts, tombstones, counters, graph_stats, capsules = await asyncio.to_thread(
            self._read_sqlite, active_db
        )
        symbol_count = max(symbol_count, int(graph_stats.get("nodes") or 0))
        watcher_info = (
            orchestrator.get_watcher_info()
            if orchestrator
            else {"status": "stopped", "pid": None, "repo_dir": "", "managed": False}
        )
        rate_limits = (
            orchestrator.get_rate_limit_status()
            if orchestrator
            else {"providers": {}, "defaults": {}}
        )

        return {
            "ts": time.time(),
            "repo_hash": self.active_repo_hash(orchestrator),
            "agents": agents,
            "managed_agents": managed_agents,
            "paused_agents": sorted(paused_set),
            "watcher": watcher_info,
            "rate_limits": rate_limits,
            "telemetry": {
                **counters,
                "graph_nodes": graph_stats["nodes"],
                "graph_edges": graph_stats["edges"],
                "paused_agents": sorted(paused_set),
            },
            "leases": leases,
            "readers": readers,
            "invalidations": invalidations,
            "symbol_count": symbol_count,
            "symbols": symbols,
            "events": events,
            "wal_facts": wal_facts,
            "tombstones": tombstones,
            "capsules": capsules,
        }


def _state_signature(snapshot: dict[str, Any]) -> str:
    """Compute canonical string of mutable state fields (excluding volatile countdowns)."""
    providers_raw = (snapshot.get("rate_limits") or {}).get("providers", {})
    providers_stable = {
        k: {pk: pv for pk, pv in v.items() if pk != "cooldown_remaining_s"}
        for k, v in providers_raw.items()
    }
    stable = {
        "agents": [
            {k: v for k, v in a.items() if k not in ("last_seen", "elapsed_s")}
            for a in snapshot.get("agents", [])
        ],
        "managed_agents": [
            {
                k: v
                for k, v in m.items()
                if k not in ("elapsed_s", "cooldown_remaining_s")
            }
            for m in snapshot.get("managed_agents", [])
        ],
        "watcher": snapshot.get("watcher", {}),
        "rate_limits": providers_stable,
        "telemetry": snapshot.get("telemetry", {}),
        "paused_agents": snapshot.get("paused_agents", []),
        "leases": [
            {k: v for k, v in l.items() if k != "pttl_ms"}
            for l in snapshot.get("leases", [])
        ],
        "readers": snapshot.get("readers", {}),
        "invalidations": snapshot.get("invalidations", {}),
        "symbol_count": snapshot.get("symbol_count", 0),
        "wal_facts": snapshot.get("wal_facts", []),
        "tombstones": snapshot.get("tombstones", []),
    }
    return json.dumps(stable, sort_keys=True, separators=(",", ":"))


async def _parse_json_body(request: Request) -> dict[str, Any]:
    raw = await request.body()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise HTTPException(status_code=400, detail="JSON object expected")
        return parsed
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc


# ---------------------------------------------------------------------------
# FastAPI App
# ---------------------------------------------------------------------------


def create_app() -> FastAPI:
    orchestrator = AgentOrchestrator(repo_root=REPO_ROOT)
    store = TelemetryStore()
    ws_subscribers: set[asyncio.Queue[dict[str, Any]]] = set()

    async def _broadcast_state_loop() -> None:
        last_broadcast_sig: str | None = None
        while True:
            await asyncio.sleep(0.5)
            if not ws_subscribers:
                last_broadcast_sig = None
                continue
            try:
                current = await store.build_snapshot(orchestrator=orchestrator)
            except Exception:
                continue
            sig = _state_signature(current)
            if last_broadcast_sig is None or sig != last_broadcast_sig:
                last_broadcast_sig = sig
                msg = {"type": "STATE_UPDATE", "data": current}
                for q in list(ws_subscribers):
                    if q.full():
                        try:
                            q.get_nowait()
                        except asyncio.QueueEmpty:
                            pass
                    try:
                        q.put_nowait(msg)
                    except asyncio.QueueFull:
                        pass

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await store.connect()
        asyncio.create_task(asyncio.to_thread(orchestrator._discover_models))
        broadcaster_task = asyncio.create_task(_broadcast_state_loop())
        try:
            yield
        finally:
            broadcaster_task.cancel()
            try:
                await broadcaster_task
            except asyncio.CancelledError:
                pass
            await orchestrator.shutdown()
            await store.close()

    app = FastAPI(title="MESI-Bus Swarm Command Center", lifespan=lifespan)
    app.add_middleware(CacheControlMiddleware)

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(UI_DIR / "index.html")

    @app.get("/styles.css")
    async def styles_css() -> FileResponse:
        return FileResponse(UI_DIR / "styles.css")

    @app.get("/bus_canvas.js")
    async def bus_canvas_js() -> FileResponse:
        return FileResponse(UI_DIR / "bus_canvas.js")

    @app.get("/app.js")
    async def app_js() -> FileResponse:
        return FileResponse(UI_DIR / "app.js")

    app.mount("/static", StaticFiles(directory=str(UI_DIR)), name="static")

    # -- Configuration & Repo --
    @app.get("/api/config")
    async def api_config() -> dict[str, Any]:
        return orchestrator.get_config()

    @app.get("/api/repo/check")
    async def api_repo_check(path: str = "") -> dict[str, Any]:
        check = orchestrator.check_repo(path)
        if check.get("exists") and check.get("path"):
            orchestrator.active_repo_dir = check["path"]
            store.ensure_backend(orchestrator)
        return check

    @app.get("/api/fs/browse")
    async def api_fs_browse(path: str = "") -> dict[str, Any]:
        return orchestrator.browse_directories(path)

    # -- Code Property Graph --
    @app.get("/api/graph")
    async def api_graph(repo_dir: str = "", limit: int = 150) -> dict[str, Any]:
        target_repo = (repo_dir or "").strip() or store.active_repo_dir(orchestrator)
        db_path = store.active_sqlite_path(orchestrator=orchestrator)
        if not target_repo and not Path(db_path).exists():
            return {"nodes": [], "edges": [], "total_nodes": 0, "total_edges": 0}

        def _load_graph() -> dict[str, Any]:
            repo_path = Path(target_repo).resolve() if target_repo else REPO_ROOT
            cpg = CodePropertyGraph(repo_path, db_path=db_path)
            try:
                if not cpg.nodes and target_repo and repo_path.is_dir():
                    cpg.build_or_refresh()
                return cpg.snapshot_subgraph(limit=max(10, min(300, int(limit))))
            finally:
                cpg.close()

        return await asyncio.to_thread(_load_graph)

    # -- Fleet Control --
    @app.get("/api/agents")
    async def api_agents() -> dict[str, Any]:
        return {"agents": orchestrator.list_agents()}

    @app.get("/api/ratelimits")
    async def api_ratelimits() -> dict[str, Any]:
        return orchestrator.get_rate_limit_status()

    @app.post("/api/agents/launch")
    async def api_agents_launch(request: Request) -> dict[str, Any]:
        body = await _parse_json_body(request)
        try:
            kwargs: dict[str, Any] = {
                "repo_dir": str(body.get("repo_dir", "")),
                "count": int(body.get("count", 3)),
                "model": str(body.get("model", "")),
                "timeout_secs": int(body.get("timeout_secs", 300)),
                "shared_goal": str(body.get("shared_goal", "")),
                "auto_setup_config": bool(body.get("auto_setup_config", True)),
                "restart_watcher": bool(body.get("restart_watcher", False)),
                "agents": body.get("agents"),
                "store": store,
            }
            if "stagger_secs" in body and body["stagger_secs"] is not None:
                kwargs["stagger_secs"] = float(body["stagger_secs"])
            if (
                "max_concurrent_per_provider" in body
                and body["max_concurrent_per_provider"] is not None
            ):
                kwargs["max_concurrent_per_provider"] = int(
                    body["max_concurrent_per_provider"]
                )
            if "max_retries" in body and body["max_retries"] is not None:
                kwargs["max_retries"] = int(body["max_retries"])
            if "base_cooldown_secs" in body and body["base_cooldown_secs"] is not None:
                kwargs["base_cooldown_secs"] = float(body["base_cooldown_secs"])
            if (
                "rate_limit_grace_secs" in body
                and body["rate_limit_grace_secs"] is not None
            ):
                kwargs["rate_limit_grace_secs"] = float(body["rate_limit_grace_secs"])
            if (
                "rate_limit_abort_hits" in body
                and body["rate_limit_abort_hits"] is not None
            ):
                kwargs["rate_limit_abort_hits"] = int(body["rate_limit_abort_hits"])
            if "auto_fallback" in body and body["auto_fallback"] is not None:
                kwargs["auto_fallback"] = bool(body["auto_fallback"])
            if (
                "fallback_after_attempt" in body
                and body["fallback_after_attempt"] is not None
            ):
                kwargs["fallback_after_attempt"] = int(body["fallback_after_attempt"])
            if "fallback_models" in body and body["fallback_models"] is not None:
                kwargs["fallback_models"] = list(body["fallback_models"])
        except (TypeError, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail=f"Invalid numeric/type launch parameter: {exc}"
            ) from exc
        return await orchestrator.launch_fleet(**kwargs)

    @app.post("/api/agents/stop-all")
    async def api_agents_stop_all() -> dict[str, Any]:
        store.ensure_backend(orchestrator)
        return await orchestrator.stop_all(store=store)

    @app.post("/api/agents/{agent_id}/stop")
    async def api_agent_stop(agent_id: str) -> dict[str, Any]:
        store.ensure_backend(orchestrator)
        return await orchestrator.stop_agent(agent_id, store=store)

    @app.post("/api/agents/{agent_id}/pause")
    async def api_agent_pause(agent_id: str) -> dict[str, Any]:
        if not AGENT_ID_RE.match(agent_id):
            raise HTTPException(status_code=400, detail=f"Invalid agent id: {agent_id}")
        store.ensure_backend(orchestrator)
        prefix = store.active_key_prefix(orchestrator)
        stream_key = store.active_stream_key(orchestrator)
        await store.redis.set(f"{prefix}:pause:{agent_id}", "1")
        if prefix != "mesi":
            await store.redis.set(f"mesi:pause:{agent_id}", "1")
        if agent_id in orchestrator.agent_states:
            orchestrator.agent_states[agent_id]["paused"] = True
        await store.redis.xadd(
            stream_key,
            {
                "type": "AGENT_PAUSED",
                "payload": json.dumps(
                    {"agent_id": agent_id, "operator": "human-operator"},
                    separators=(",", ":"),
                ),
            },
            maxlen=1000,
            approximate=True,
        )
        return {"agent_id": agent_id, "paused": True}

    @app.post("/api/agents/{agent_id}/resume")
    async def api_agent_resume(agent_id: str) -> dict[str, Any]:
        if not AGENT_ID_RE.match(agent_id):
            raise HTTPException(status_code=400, detail=f"Invalid agent id: {agent_id}")
        store.ensure_backend(orchestrator)
        prefix = store.active_key_prefix(orchestrator)
        stream_key = store.active_stream_key(orchestrator)
        await store.redis.delete(f"{prefix}:pause:{agent_id}", f"mesi:pause:{agent_id}")
        if agent_id in orchestrator.agent_states:
            orchestrator.agent_states[agent_id]["paused"] = False
        await store.redis.xadd(
            stream_key,
            {
                "type": "AGENT_RESUMED",
                "payload": json.dumps(
                    {"agent_id": agent_id, "operator": "human-operator"},
                    separators=(",", ":"),
                ),
            },
            maxlen=1000,
            approximate=True,
        )
        return {"agent_id": agent_id, "paused": False}

    @app.post("/api/guide")
    async def api_guide(request: Request) -> dict[str, Any]:
        body = await _parse_json_body(request)
        msg = str(body.get("msg") or "").strip()
        if not msg:
            raise HTTPException(status_code=400, detail="msg is required")
        target_raw = str(body.get("target") or "").strip()
        target = None if target_raw in ("", "ALL") else target_raw
        fact_key = str(body.get("fact_key") or "").strip() or None
        fact_val = str(body.get("fact_val") or "").strip() or None
        scope_glob = str(body.get("scope_glob") or "*").strip() or "*"

        store.ensure_backend(orchestrator)
        active_db = store.active_sqlite_path(orchestrator=orchestrator)
        if fact_key and fact_val is not None:
            store._write_sqlite_fact(
                fact_key,
                fact_val,
                "human-operator",
                scope_glob=scope_glob,
                sqlite_path_override=active_db,
            )

        payload: dict[str, Any] = {
            "msg": msg,
            "target": target,
            "agent_id": "human-operator",
        }
        if fact_key:
            payload["fact_key"] = fact_key
            payload["fact_val"] = fact_val or ""
            payload["scope_glob"] = scope_glob

        stream_key = store.active_stream_key(orchestrator)
        entry_id = await store.redis.xadd(
            stream_key,
            {"type": "GUIDANCE", "payload": json.dumps(payload, separators=(",", ":"))},
            maxlen=1000,
            approximate=True,
        )
        if stream_key != "stream:bus:events":
            await store.redis.xadd(
                "stream:bus:events",
                {"type": "GUIDANCE", "payload": json.dumps(payload, separators=(",", ":"))},
                maxlen=1000,
                approximate=True,
            )
        return {"status": "published", "id": entry_id, "stream": stream_key}

    @app.get("/api/agents/{agent_id}/logs")
    async def api_agent_logs(agent_id: str, tail: int = 300) -> dict[str, Any]:
        return await orchestrator.get_logs(agent_id, tail=tail)

    # -- Watcher & Bus Reset --
    @app.get("/api/watcher")
    async def api_watcher() -> dict[str, Any]:
        return orchestrator.get_watcher_info()

    @app.post("/api/watcher/restart")
    async def api_watcher_restart(request: Request) -> dict[str, Any]:
        body = await _parse_json_body(request)
        watcher_repo = orchestrator.get_watcher_info().get("repo_dir", "")
        cfg = orchestrator.get_config()
        repo_dir = str(
            body.get("repo_dir")
            or watcher_repo
            or orchestrator.active_repo_dir
            or cfg.get("default_repo", "")
        ).strip()
        if not repo_dir:
            raise HTTPException(
                status_code=400,
                detail="Select a target workspace directory first before syncing watcher",
            )
        return await orchestrator.restart_watcher(repo_dir)

    @app.post("/api/bus/reset")
    async def api_bus_reset(request: Request) -> dict[str, Any]:
        body = await _parse_json_body(request)
        store.ensure_backend(orchestrator)
        return await orchestrator.reset_bus(
            store=store,
            keep_symbols=bool(body.get("keep_symbols", True)),
            clear_roster=bool(body.get("clear_roster", False)),
        )

    # -- Telemetry Snapshot & WebSocket --
    @app.get("/api/snapshot")
    async def api_snapshot() -> dict[str, Any]:
        return await store.build_snapshot(orchestrator=orchestrator)

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket) -> None:
        await websocket.accept()
        send_lock = asyncio.Lock()
        sub_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=32)
        ws_subscribers.add(sub_queue)

        snapshot = await store.build_snapshot(orchestrator=orchestrator)
        async with send_lock:
            await websocket.send_json({"type": "SNAPSHOT", "data": snapshot})

        watched_stream = store.active_stream_key(orchestrator)
        stream_tail = await store.get_last_events(limit=1, stream_key=watched_stream)
        last_id = stream_tail[-1]["id"] if stream_tail else "$"

        async def _send_json(payload: dict[str, Any]) -> None:
            async with send_lock:
                await websocket.send_json(payload)

        async def stream_events() -> None:
            nonlocal last_id, watched_stream
            while True:
                store.ensure_backend(orchestrator)
                cur_stream = store.active_stream_key(orchestrator)
                if cur_stream != watched_stream:
                    watched_stream = cur_stream
                    last_id = "0-0"
                res = await store.redis.xread(
                    {watched_stream: last_id},
                    count=50,
                    block=250,
                )
                for _stream, entries in res:
                    for entry_id, fields in entries:
                        last_id = entry_id
                        raw_payload = fields.get("payload", "{}")
                        try:
                            payload = json.loads(raw_payload)
                        except json.JSONDecodeError:
                            payload = {}
                        await _send_json(
                            {
                                "type": "BUS_EVENT",
                                "event": {
                                    "id": entry_id,
                                    "type": fields.get("type", "EVENT"),
                                    "payload": payload,
                                },
                            }
                        )

        async def forward_broadcasts() -> None:
            while True:
                msg = await sub_queue.get()
                await _send_json(msg)

        async def drain_rx() -> None:
            while True:
                await websocket.receive_text()

        tasks = [
            asyncio.create_task(stream_events()),
            asyncio.create_task(forward_broadcasts()),
            asyncio.create_task(drain_rx()),
        ]
        try:
            _done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        except WebSocketDisconnect:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            ws_subscribers.discard(sub_queue)

    @app.post("/api/simulate")
    async def api_simulate() -> dict[str, str]:
        store.ensure_backend(orchestrator)
        prefix = store.active_key_prefix(orchestrator)
        stream_key = store.active_stream_key(orchestrator)
        active_db = store.active_sqlite_path(orchestrator=orchestrator)

        async def _demo_sequence() -> None:
            rel_path = "src/demo_billing.py"
            dep_path = "src/demo_invoice.py"
            symbol = "compute_invoice"

            await store.redis.sadd(f"{prefix}:readers:{rel_path}", "sim-agent-a", "sim-worker-b")
            await store.redis.sadd(f"{prefix}:readers:{dep_path}", "sim-worker-b")
            await store.redis.set(f"{prefix}:cursor:sim-agent-a", "0-0")
            await store.redis.set(f"{prefix}:cursor:sim-worker-b", "0-0")

            store._incr_sqlite_counter("context_queries", 1, sqlite_path_override=active_db)
            store._incr_sqlite_counter("tokens_saved_est", 1840, sqlite_path_override=active_db)
            await store.redis.xadd(
                stream_key,
                {
                    "type": "CONTEXT",
                    "payload": json.dumps(
                        {
                            "agent_id": "sim-worker-b",
                            "query": "compute_invoice currency",
                            "tokens_used": 410,
                            "tokens_saved_est": 1840,
                            "files": [rel_path, dep_path],
                        },
                        separators=(",", ":"),
                    ),
                },
                maxlen=1000,
                approximate=True,
            )

            await asyncio.sleep(0.8)
            await store.redis.set(
                f"{prefix}:lease:{rel_path}:{symbol}",
                "sim-agent-a",
                px=30000,
            )
            await store.redis.xadd(
                stream_key,
                {
                    "type": "INTENT",
                    "payload": json.dumps(
                        {
                            "file": rel_path,
                            "symbol": symbol,
                            "plan": "Add currency parameter to compute_invoice",
                            "agent_id": "sim-agent-a",
                        },
                        separators=(",", ":"),
                    ),
                },
                maxlen=1000,
                approximate=True,
            )

            await asyncio.sleep(0.9)
            old_sig = "def compute_invoice(amount: float) -> float:"
            new_sig = "def compute_invoice(amount: float, currency: str = 'USD') -> float:"
            await store.redis.hset(
                f"{prefix}:sym:{rel_path}:{symbol}",
                mapping={
                    "sig_hash": "demo7f8e9a1b2c3d",
                    "signature": new_sig,
                    "updated_at": str(time.time()),
                },
            )
            await store.redis.hset(
                f"{prefix}:invalid:sim-worker-b",
                f"{dep_path}:{symbol}",
                f"{old_sig} -> {new_sig} (compute_invoice -> affects {dep_path})",
            )
            store._incr_sqlite_counter("blast_invalidations", 1, sqlite_path_override=active_db)
            await store.redis.xadd(
                stream_key,
                {
                    "type": "AST_SIG_CHANGED",
                    "payload": json.dumps(
                        {
                            "rel_path": rel_path,
                            "symbol": symbol,
                            "old_sig": old_sig,
                            "new_sig": new_sig,
                            "agent_id": "sim-agent-a",
                            "affected_files": [rel_path, dep_path],
                            "blast_paths": [f"{rel_path}:{symbol} -> affects {dep_path}"],
                        },
                        separators=(",", ":"),
                    ),
                },
                maxlen=1000,
                approximate=True,
            )

            await asyncio.sleep(0.9)
            store._write_sqlite_fact(
                "billing/currency_contract",
                "compute_invoice accepts optional currency='USD'",
                "sim-agent-a",
                scope_glob="src/**",
                sqlite_path_override=active_db,
            )
            await store.redis.xadd(
                stream_key,
                {
                    "type": "GUIDANCE",
                    "payload": json.dumps(
                        {
                            "msg": "Updated compute_invoice signature with optional currency='USD'; sim-worker-b please rebase.",
                            "target": "sim-worker-b",
                            "agent_id": "sim-agent-a",
                            "scope_glob": "src/**",
                        },
                        separators=(",", ":"),
                    ),
                },
                maxlen=1000,
                approximate=True,
            )

            await asyncio.sleep(0.9)
            store._incr_sqlite_counter("conflicts_preempted", 1, sqlite_path_override=active_db)
            store._write_sqlite_tombstone(
                "sim-worker-b attempted stale write before rebasing currency param",
                "SEMANTIC_CONFLICT: src/demo_billing.py:compute_invoice",
                rel_path=dep_path,
                sqlite_path_override=active_db,
            )
            await store.redis.xadd(
                stream_key,
                {
                    "type": "TOMBSTONE",
                    "payload": json.dumps(
                        {
                            "summary": "sim-worker-b rebased after SEMANTIC_CONFLICT",
                            "error_sig": "SEMANTIC_CONFLICT: src/demo_billing.py:compute_invoice",
                            "rel_path": dep_path,
                            "agent_id": "sim-worker-b",
                        },
                        separators=(",", ":"),
                    ),
                },
                maxlen=1000,
                approximate=True,
            )

        asyncio.create_task(_demo_sequence())
        return {"status": "started"}

    return app


app = create_app()


def main() -> None:
    parser = argparse.ArgumentParser(description="MESI-Bus Swarm Command Center")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--repo", default="", help="Optional initial target workspace directory")
    args = parser.parse_args()
    if args.repo:
        os.environ["MESI_DEFAULT_REPO"] = str(Path(args.repo).resolve())
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
