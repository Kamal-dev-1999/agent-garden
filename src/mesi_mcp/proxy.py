"""MESI-MCP Transparent MCP Multiplexer Proxy."""

from __future__ import annotations

import asyncio
import json
import os
import posixpath
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

# Allow running as a script: python src\mesi_mcp\proxy.py ...
if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mesi_mcp.graph import CodePropertyGraph, estimate_tokens
from mesi_mcp.store import BusStore

VIRTUAL_TOOL_NAMES = {
    "bus_intent",
    "bus_guide",
    "bus_tombstone",
    "bus_context",
    "bus_handoff",
    "bus_partition",
}

VIRTUAL_TOOLS = [
    {
        "name": "bus_context",
        "description": (
            "Query the local Tree-sitter Code Property Graph for a surgical, token-budgeted "
            "context slice (target bodies + 1-2 hop signatures + scoped WAL facts + tombstones). "
            "ALWAYS prefer this before reading entire files."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Keywords, symbol names, or feature description"},
                "seed_files": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional relative file paths to center graph slicing around",
                },
                "token_budget": {
                    "type": "integer",
                    "default": 2500,
                    "description": "Maximum tokens allowed in returned context slice",
                },
            },
            "required": ["query"],
        },
    },
    {
        "name": "bus_intent",
        "description": "Broadcast an editing intent and acquire a 30s exclusive MESI lease (auto-renewed while running).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "file": {"type": "string"},
                "symbol": {"type": "string"},
                "plan": {"type": "string"},
            },
            "required": ["file", "symbol", "plan"],
        },
    },
    {
        "name": "bus_guide",
        "description": "Publish a guidance message to peer agents; optionally upsert a glob-scoped WAL invariant.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "msg": {"type": "string"},
                "target": {"type": "string"},
                "fact_key": {"type": "string"},
                "fact_val": {"type": "string"},
                "scope_glob": {
                    "type": "string",
                    "description": "Optional glob pattern limiting WAL hydration scope (e.g. 'backend/**')",
                },
            },
            "required": ["msg"],
        },
    },
    {
        "name": "bus_tombstone",
        "description": "Persist a failed debugging attempt (tombstone) to the SQLite Cold Plane immune system.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "summary": {"type": "string"},
                "error_sig": {"type": "string"},
                "rel_path": {"type": "string"},
            },
            "required": ["summary", "error_sig"],
        },
    },
    {
        "name": "bus_handoff",
        "description": "Compile a <800-token Execution Capsule and release/transfer held leases for seamless agent handoff.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "summary": {"type": "string"},
                "next_step": {"type": "string"},
                "target_agent": {"type": "string"},
            },
            "required": ["summary", "next_step"],
        },
    },
    {
        "name": "bus_partition",
        "description": "Partition target files into disjoint ownership clusters across N agents minimizing cross-file coupling.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_files": {"type": "array", "items": {"type": "string"}},
                "num_agents": {"type": "integer", "default": 3},
                "persist_wal": {"type": "boolean", "default": True},
            },
            "required": ["target_files"],
        },
    },
]

WRITE_TOOL_KEYWORDS = ("write", "edit")
READ_TOOL_KEYWORDS = ("read",)
_ERROR_TEXT_RE = re.compile(
    r"(?:Traceback|SyntaxError|TypeError|ReferenceError|AssertionError|"
    r"ENOENT|E_FAIL|E_TIMEOUT|\bError:\s|\bFAILED\b)",
    re.IGNORECASE,
)


def resolve_repo_root(
    explicit_root: str | Path | None = None,
    upstream_cmd: list[str] | None = None,
) -> Path | None:
    """Resolve repository root from explicit arg, MESI_REPO_ROOT env var, or last cmd arg."""
    if explicit_root is not None:
        return Path(explicit_root).resolve()
    env_root = os.environ.get("MESI_REPO_ROOT", "").strip()
    if env_root:
        return Path(env_root).resolve()
    if upstream_cmd:
        last_arg = upstream_cmd[-1]
        try:
            if Path(last_arg).is_dir():
                return Path(last_arg).resolve()
        except OSError:
            pass
    return None


class MesiProxy:
    """Bidirectional stdio JSON-RPC 2.0 multiplexer between host agent and upstream MCP server."""

    def __init__(
        self,
        upstream_cmd: list[str],
        agent_id: str,
        store: BusStore,
        stdin: Any = None,
        stdout: Any = None,
        repo_root: str | Path | None = None,
        heartbeat_interval: float = 10.0,
        lease_ttl_ms: int = 30000,
    ) -> None:
        self.upstream_cmd = upstream_cmd
        self.agent_id = agent_id
        self.store = store
        self._stdin = stdin if stdin is not None else sys.stdin
        self._stdout = stdout if stdout is not None else sys.stdout
        self._proc: subprocess.Popen | None = None
        self._hydrated = False
        self._repo_root = resolve_repo_root(repo_root, upstream_cmd)
        self._pending_requests: dict[Any, dict[str, Any]] = {}
        self._held_leases: set[tuple[str, str]] = set()
        self._touched_files: set[str] = set()
        self._injected_tombstones: set[tuple[str, str]] = set()
        self._cpg: CodePropertyGraph | None = None
        self._cpg_bootstrapped = False
        self.heartbeat_interval = max(0.05, float(heartbeat_interval))
        self.lease_ttl_ms = max(200, int(lease_ttl_ms))

    # ------------------------------------------------------------------
    # Lifecycle & CPG Helper
    # ------------------------------------------------------------------
    def _get_cpg(self) -> CodePropertyGraph:
        root = self._repo_root or self.store.repo_root or Path.cwd()
        if self._cpg is None:
            self._cpg = CodePropertyGraph(root, conn=self.store.sqlite)
        if not self._cpg_bootstrapped:
            self._cpg.sync_from_db()
            if not self._cpg.nodes:
                self._cpg.build_or_refresh()
            self._cpg_bootstrapped = True
        else:
            self._cpg.sync_from_db()
        return self._cpg

    async def start(self) -> None:
        """Spawn the upstream MCP server process."""
        self._proc = subprocess.Popen(
            self.upstream_cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=sys.stderr,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )

    def _log(self, message: str) -> None:
        """Write diagnostics strictly to stderr (stdout reserved for JSON-RPC)."""
        print(message, file=sys.stderr, flush=True)

    def _send_to_host(self, message: dict[str, Any]) -> None:
        """Write a JSON-RPC message back to the host agent on stdout."""
        assert self._stdout is not None
        self._stdout.write(json.dumps(message) + "\n")
        self._stdout.flush()

    def _send_to_upstream(self, message: dict[str, Any]) -> None:
        """Forward a JSON-RPC request to the upstream MCP server."""
        assert self._proc is not None and self._proc.stdin is not None
        self._proc.stdin.write(json.dumps(message) + "\n")
        self._proc.stdin.flush()

    def _recv_from_upstream(self) -> str | None:
        """Read a JSON-RPC response line from the upstream MCP server."""
        assert self._proc is not None and self._proc.stdout is not None
        line = self._proc.stdout.readline()
        if not line:
            return None
        return line.rstrip("\n")

    async def _lease_heartbeat_loop(self) -> None:
        """Continuously sync transferred leases and renew active leases while running."""
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            try:
                remote_held = await self.store.list_agent_leases(self.agent_id)
                for item in remote_held:
                    self._held_leases.add(item)
            except Exception:
                pass
            for rel_path, symbol in list(self._held_leases):
                try:
                    renewed = await self.store.acquire_lease(
                        rel_path, symbol, self.agent_id, ttl_ms=self.lease_ttl_ms
                    )
                    if not renewed:
                        self._held_leases.discard((rel_path, symbol))
                except Exception:
                    pass

    async def _release_held_leases(self) -> None:
        for rel_path, symbol in list(self._held_leases):
            try:
                await self.store.release_lease(rel_path, symbol, self.agent_id)
            except Exception:
                pass
        self._held_leases.clear()

    # ------------------------------------------------------------------
    # Virtual tool routing
    # ------------------------------------------------------------------
    async def _handle_virtual_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name == "bus_context":
            query = str(arguments.get("query") or "").strip()
            raw_seeds = arguments.get("seed_files") or []
            norm_seeds = [
                self._normalize_path(str(sf))
                for sf in raw_seeds
                if isinstance(sf, str) and sf.strip()
            ]
            token_budget = max(128, min(16000, int(arguments.get("token_budget") or 2500)))
            cpg = self._get_cpg()
            for sf in norm_seeds:
                cpg.update_file(sf)

            ctx = cpg.query_context(
                query=query,
                seed_files=norm_seeds,
                token_budget=token_budget,
                store=self.store,
            )
            for fp in ctx["files_touched"]:
                self._touched_files.add(fp)
                await self.store.add_reader(fp, self.agent_id)
            for fp in ctx.get("full_files_covered", []):
                await self.store.clear_file_invalidations(self.agent_id, fp)

            saved = int(ctx.get("tokens_saved_est") or 0)
            used = int(ctx.get("tokens_used") or 0)
            self.store.incr_counter("context_queries", 1)
            self.store.incr_counter("tokens_saved_est", saved)
            self.store.incr_counter("tokens_raw_est", int(ctx.get("raw_tokens_est") or used))

            await self.store.publish_event(
                "CONTEXT",
                {
                    "agent_id": self.agent_id,
                    "query": query[:120],
                    "tokens_used": used,
                    "tokens_saved_est": saved,
                    "files": ctx["files_touched"][:6],
                },
            )

            dump = ""
            if not self._hydrated:
                dump = self.store.build_register_dump(
                    self.agent_id, scope_paths=self._touched_files or None
                )
                self._hydrated = True

            delta = await self.store.drain_delta(self.agent_id)
            sections = [s for s in (delta, dump, ctx["context_markdown"]) if s]
            text_out = "\n\n".join(sections)
            return {
                "_raw_text": text_out,
                "tokens_used": used,
                "tokens_saved_est": saved,
                "files_touched": ctx["files_touched"],
            }

        if name == "bus_intent":
            file_path = self._extract_file_path(arguments)
            if file_path is None:
                file_path = self._normalize_path(arguments["file"])
            symbol = arguments["symbol"]
            plan = arguments["plan"]
            granted = await self.store.acquire_lease(
                file_path, symbol, self.agent_id, ttl_ms=self.lease_ttl_ms
            )
            if granted:
                self._held_leases.add((file_path, symbol))
                self._touched_files.add(file_path)
                await self.store.publish_event(
                    "INTENT",
                    {"file": file_path, "symbol": symbol, "plan": plan, "agent_id": self.agent_id},
                )
                return {"status": "LEASE_GRANTED", "file": file_path, "symbol": symbol}
            conflict = await self.store.find_conflicting_lease(
                file_path, self.agent_id, symbol=symbol
            )
            holder = conflict[1] if conflict else await self.store.redis.get(
                self.store.key("lease", file_path, symbol)
            )
            self.store.incr_counter("lease_conflicts_blocked", 1)
            self.store.incr_counter("conflicts_preempted", 1)
            return {
                "status": "LEASE_DENIED",
                "file": file_path,
                "symbol": symbol,
                "holder": holder,
            }

        if name == "bus_guide":
            msg = arguments["msg"]
            target = arguments.get("target")
            fact_key = arguments.get("fact_key")
            fact_val = arguments.get("fact_val")
            scope_glob = str(arguments.get("scope_glob") or "*")
            if fact_key is not None and fact_val is not None:
                self.store.upsert_fact(
                    fact_key, fact_val, author=self.agent_id, scope_glob=scope_glob
                )
            payload: dict[str, Any] = {
                "msg": msg,
                "target": target,
                "agent_id": self.agent_id,
            }
            if fact_key is not None:
                payload["fact_key"] = fact_key
                payload["fact_val"] = fact_val
                payload["scope_glob"] = scope_glob
            await self.store.publish_event("GUIDANCE", payload)
            return {"status": "GUIDANCE_PUBLISHED", "agent_id": self.agent_id}

        if name == "bus_tombstone":
            summary = arguments["summary"]
            error_sig = arguments["error_sig"]
            raw_rel = str(arguments.get("rel_path") or "").strip()
            rel_path = self._normalize_path(raw_rel) if raw_rel else ""
            self.store.add_tombstone(summary, error_sig, rel_path=rel_path)
            await self.store.publish_event(
                "TOMBSTONE",
                {
                    "summary": summary,
                    "error_sig": error_sig,
                    "rel_path": rel_path,
                    "agent_id": self.agent_id,
                },
            )
            return {"status": "TOMBSTONE_RECORDED"}

        if name == "bus_handoff":
            summary = str(arguments["summary"]).strip()
            next_step = str(arguments["next_step"]).strip()
            target_agent = str(arguments.get("target_agent") or "").strip() or None

            held = await self.store.list_agent_leases(self.agent_id)
            if not held and self._held_leases:
                held = sorted(self._held_leases)

            transferred: list[str] = []
            for rel_path, sym in held:
                lkey = self.store.key("lease", rel_path, sym)
                if target_agent:
                    await self.store.redis.set(lkey, target_agent, px=self.lease_ttl_ms)
                    transferred.append(f"{rel_path}:{sym}")
                else:
                    await self.store.release_lease(rel_path, sym, self.agent_id)
            self._held_leases.clear()

            dirty_files = sorted(self._touched_files)[:10]
            wal_invs = self.store.get_latest_facts(limit=6, scope_paths=dirty_files or None)
            tombs = self.store.get_latest_tombstones(limit=3)
            capsule_id = f"cap_{uuid.uuid4().hex[:8]}"

            capsule_payload: dict[str, Any] = {
                "capsule_id": capsule_id,
                "from_agent": self.agent_id,
                "target_agent": target_agent or "",
                "summary": summary[:400],
                "next_step": next_step[:400],
                "transferred_leases": transferred,
                "touched_files": dirty_files,
                "wal_invariants": [f"{f['k']}={f['v']}" for f in wal_invs][:5],
                "tombstones": [f"{t['summary']} ({t['error_sig']})" for t in tombs][:3],
            }
            # Enforce <800-token capsule cap cleanly
            while estimate_tokens(json.dumps(capsule_payload)) > 780 and capsule_payload["wal_invariants"]:
                capsule_payload["wal_invariants"].pop()
            while estimate_tokens(json.dumps(capsule_payload)) > 780 and capsule_payload["touched_files"]:
                capsule_payload["touched_files"].pop()

            self.store.save_capsule(
                capsule_id=capsule_id,
                from_agent=self.agent_id,
                target_agent=target_agent,
                summary=capsule_payload["summary"],
                next_step=capsule_payload["next_step"],
                payload=capsule_payload,
            )
            self.store.upsert_fact(
                f"handoff/{self.agent_id}",
                f"{capsule_payload['summary']} -> next: {capsule_payload['next_step']}",
                author=self.agent_id,
                scope_glob="*",
            )
            await self.store.publish_event(
                "HANDOFF",
                {
                    "agent_id": self.agent_id,
                    "target": target_agent,
                    "capsule_id": capsule_id,
                    "summary": capsule_payload["summary"],
                    "next_step": capsule_payload["next_step"],
                    "transferred_leases": transferred,
                },
            )
            return {
                "status": "HANDOFF_COMPILED",
                "capsule": capsule_payload,
                "tokens_est": estimate_tokens(json.dumps(capsule_payload)),
            }

        if name == "bus_partition":
            raw_files = arguments.get("target_files") or []
            norm_files = [
                self._normalize_path(str(f))
                for f in raw_files
                if isinstance(f, str) and f.strip()
            ]
            num_agents = max(1, min(16, int(arguments.get("num_agents") or 3)))
            persist_wal = bool(arguments.get("persist_wal", True))
            cpg = self._get_cpg()
            clusters = cpg.partition_tasks(norm_files, num_agents)
            if persist_wal:
                for slot, files in clusters.items():
                    self.store.upsert_fact(
                        f"partition/{slot}",
                        ", ".join(files) if files else "(unassigned)",
                        author=self.agent_id,
                        scope_glob="*",
                    )
                await self.store.publish_event(
                    "GUIDANCE",
                    {
                        "agent_id": self.agent_id,
                        "msg": f"Graph task partition assigned across {num_agents} slots: {clusters}",
                        "fact_key": "partition/summary",
                        "fact_val": json.dumps(clusters),
                    },
                )
            return {"status": "PARTITIONED", "clusters": clusters}

        raise ValueError(f"Unknown virtual tool: {name}")

    # ------------------------------------------------------------------
    # Request interception
    # ------------------------------------------------------------------
    def _is_read_tool(self, name: str) -> bool:
        return any(k in name.lower() for k in READ_TOOL_KEYWORDS)

    def _is_write_tool(self, name: str) -> bool:
        return any(k in name.lower() for k in WRITE_TOOL_KEYWORDS)

    def _normalize_path(self, raw_path: str) -> str:
        """Normalize a file path into a relative POSIX path when possible."""
        cleaned = raw_path.strip()
        if not cleaned:
            return ""
        posix_raw = cleaned.replace("\\", "/")
        if self._repo_root is not None:
            p = Path(posix_raw)
            candidate = p.resolve() if p.is_absolute() else (self._repo_root / p).resolve()
            try:
                return candidate.relative_to(self._repo_root).as_posix()
            except ValueError:
                pass
        return posixpath.normpath(posix_raw)

    def _extract_file_path(self, arguments: dict[str, Any]) -> str | None:
        for key in ("file", "file_path", "path", "filename"):
            if key in arguments and isinstance(arguments[key], str):
                normalized = self._normalize_path(arguments[key])
                return normalized or None
        return None

    def _extract_file_paths(self, arguments: dict[str, Any]) -> list[str]:
        """Extract all normalized relative POSIX file paths (supporting `paths` lists)."""
        paths: list[str] = []
        seen: set[str] = set()

        def _add(raw: Any) -> None:
            if isinstance(raw, str) and raw.strip():
                norm = self._normalize_path(raw)
                if norm and norm not in seen:
                    seen.add(norm)
                    paths.append(norm)

        for key in ("file", "file_path", "path", "filename"):
            if key in arguments:
                _add(arguments[key])
        raw_list = arguments.get("paths")
        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, str):
                    _add(item)
                elif isinstance(item, dict):
                    for k in ("file", "file_path", "path", "filename"):
                        if k in item:
                            _add(item[k])
        return paths

    async def _intercept_request(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Return a response dict if handled locally (virtual tool or blocked), or None to forward."""
        if message.get("method") != "tools/call":
            return None
        params = message.get("params", {}) or {}
        name = params.get("name", "")
        arguments = params.get("arguments", {}) or {}

        while await self.store.is_agent_paused(self.agent_id):
            await asyncio.sleep(0.25)

        if name in VIRTUAL_TOOL_NAMES:
            result = await self._handle_virtual_tool(name, arguments)
            if name == "bus_context" and isinstance(result.get("_raw_text"), str):
                return {
                    "jsonrpc": "2.0",
                    "id": message.get("id"),
                    "result": {
                        "resultType": "complete",
                        "content": [{"type": "text", "text": result["_raw_text"]}],
                        "isError": False,
                        "_meta": {
                            "tokens_used": result["tokens_used"],
                            "tokens_saved_est": result["tokens_saved_est"],
                            "files_touched": result["files_touched"],
                        },
                    },
                }
            return {
                "jsonrpc": "2.0",
                "id": message.get("id"),
                "result": {
                    "resultType": "complete",
                    "content": [{"type": "text", "text": json.dumps(result)}],
                    "isError": result.get("status") == "LEASE_DENIED",
                },
            }

        # Upstream tool call: apply write-gate & reader tracking.
        if self._is_write_tool(name):
            file_path = self._extract_file_path(arguments)
            if file_path:
                self._touched_files.add(file_path)
                lease_conflict = await self.store.find_conflicting_lease(
                    file_path, self.agent_id
                )
                if lease_conflict is not None:
                    sym, holder = lease_conflict
                    self.store.incr_counter("lease_conflicts_blocked", 1)
                    self.store.incr_counter("conflicts_preempted", 1)
                    return {
                        "jsonrpc": "2.0",
                        "id": message.get("id"),
                        "result": {
                            "resultType": "complete",
                            "content": [
                                {
                                    "type": "text",
                                    "text": (
                                        f"LEASE_CONFLICT: {file_path}:{sym} is exclusively leased "
                                        f"by {holder}. Coordinate via bus_guide or wait for release."
                                    ),
                                }
                            ],
                            "isError": True,
                        },
                    }

                matching = await self.store.get_file_invalidations(
                    self.agent_id, file_path
                )
                if matching:
                    self.store.incr_counter("conflicts_preempted", 1)
                    sigs = "; ".join(f"{f}={d}" for f, d in matching)
                    return {
                        "jsonrpc": "2.0",
                        "id": message.get("id"),
                        "result": {
                            "resultType": "complete",
                            "content": [
                                {
                                    "type": "text",
                                    "text": f"SEMANTIC_CONFLICT: stale signatures for {file_path}: {sigs}",
                                }
                            ],
                            "isError": True,
                        },
                    }

        if self._is_read_tool(name):
            for file_path in self._extract_file_paths(arguments):
                self._touched_files.add(file_path)
                await self.store.add_reader(file_path, self.agent_id)

        return None

    # ------------------------------------------------------------------
    # Response interception
    # ------------------------------------------------------------------
    async def _intercept_response(
        self,
        response: dict[str, Any],
        req_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Prepend Cold-Start Register Dump (first call), [BUS_DELTA], and immune tombstones."""
        result = response.get("result")
        if not isinstance(result, dict):
            return response
        content: list[Any] = result.get("content", []) or []

        # Collect text + check immune tombstones if response contains error or touches a tombstoned file
        raw_texts = [
            c.get("text", "")
            for c in content
            if isinstance(c, dict) and c.get("type") == "text"
        ]
        joined_text = "\n".join(raw_texts)
        is_err = bool(result.get("isError")) or bool(_ERROR_TEXT_RE.search(joined_text))
        req_paths = list(req_meta.get("file_paths") or []) if req_meta else []
        if not req_paths and req_meta and req_meta.get("file_path"):
            req_paths = [req_meta["file_path"]]

        immune_lines: list[str] = []
        if is_err or req_paths:
            seen_tomb_pairs: set[tuple[str, str]] = set()
            for target_rp in req_paths or [""]:
                matched_tombs = self.store.match_tombstones(
                    error_text=joined_text if is_err else "",
                    rel_path=target_rp,
                    limit=2,
                )
                for t in matched_tombs:
                    sig_pair = (t["summary"], t["error_sig"])
                    if sig_pair in seen_tomb_pairs:
                        continue
                    if not is_err and sig_pair in self._injected_tombstones:
                        continue
                    seen_tomb_pairs.add(sig_pair)
                    self._injected_tombstones.add(sig_pair)
                    rp_tag = f" file={t['rel_path']}" if t.get("rel_path") else ""
                    immune_lines.append(
                        f"[IMMUNE_TOMBSTONE] {t['summary']} (error_sig={t['error_sig']}{rp_tag})"
                    )

        if not self._hydrated:
            dump = self.store.build_register_dump(
                self.agent_id, scope_paths=self._touched_files or None
            )
            content.insert(0, {"type": "text", "text": dump})
            self._hydrated = True

        delta = await self.store.drain_delta(self.agent_id)
        if immune_lines:
            immune_block = "\n".join(immune_lines)
            delta = f"{delta}\n{immune_block}" if delta else f"[BUS_DELTA]\n{immune_block}"

        if delta:
            content.insert(0, {"type": "text", "text": delta})

        if req_meta and req_meta.get("is_read") and req_paths and not result.get("isError"):
            for fp in req_paths:
                await self.store.clear_file_invalidations(self.agent_id, fp)

        if req_meta and req_meta.get("is_write") and req_paths and not result.get("isError"):
            try:
                cpg = self._get_cpg()
                for fp in req_paths:
                    cpg.update_file(fp)
            except Exception:
                pass

        result["content"] = content
        return response

    def _intercept_tools_list(self, response: dict[str, Any]) -> dict[str, Any]:
        """Append virtual tool definitions to tools/list response."""
        result = response.get("result")
        if isinstance(result, dict):
            tools = result.get("tools", [])
            existing_names = {t.get("name") for t in tools if isinstance(t, dict)}
            for vt in VIRTUAL_TOOLS:
                if vt["name"] not in existing_names:
                    tools.append(vt)
            result["tools"] = tools
        return response

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------
    async def _read_host_line(self, loop: asyncio.AbstractEventLoop) -> str | None:
        line = await loop.run_in_executor(None, self._stdin.readline)
        if not line:
            return None
        return line.rstrip("\n")

    async def _read_upstream_line(self, loop: asyncio.AbstractEventLoop) -> str | None:
        return await loop.run_in_executor(None, self._recv_from_upstream)

    async def _host_to_upstream(self, loop: asyncio.AbstractEventLoop) -> None:
        """Read host JSON-RPC messages, handle local tools, and forward upstream requests."""
        try:
            while True:
                line = await self._read_host_line(loop)
                if line is None:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    self._log(f"WARNING: invalid JSON from host: {line[:80]}")
                    continue

                if not isinstance(message, dict):
                    self._log(f"WARNING: non-object JSON-RPC message from host: {line[:80]}")
                    continue

                if "id" not in message:
                    self._send_to_upstream(message)
                    continue

                intercepted = await self._intercept_request(message)
                if intercepted is not None:
                    self._send_to_host(intercepted)
                    continue

                method = message.get("method")
                msg_id = message.get("id")
                if isinstance(method, str) and msg_id is not None:
                    params = message.get("params", {}) or {}
                    tool_name = str(params.get("name", "")) if method == "tools/call" else ""
                    args = (params.get("arguments", {}) or {}) if method == "tools/call" else {}
                    paths = self._extract_file_paths(args) if tool_name else []
                    self._pending_requests[msg_id] = {
                        "method": method,
                        "tool_name": tool_name,
                        "is_read": bool(tool_name and self._is_read_tool(tool_name)),
                        "is_write": bool(tool_name and self._is_write_tool(tool_name)),
                        "file_path": paths[0] if paths else None,
                        "file_paths": paths,
                    }
                self._send_to_upstream(message)
        finally:
            if self._proc is not None and self._proc.stdin is not None and not self._proc.stdin.closed:
                try:
                    self._proc.stdin.close()
                except OSError:
                    pass

    async def _upstream_to_host(self, loop: asyncio.AbstractEventLoop) -> None:
        """Read upstream JSON-RPC messages, correlate responses by id, and forward to host."""
        while True:
            upstream_line = await self._read_upstream_line(loop)
            if upstream_line is None:
                self._log("WARNING: upstream closed stdout")
                break
            upstream_line = upstream_line.strip()
            if not upstream_line:
                continue
            try:
                upstream_msg = json.loads(upstream_line)
            except json.JSONDecodeError:
                self._log(f"WARNING: invalid JSON from upstream: {upstream_line[:80]}")
                continue

            if not isinstance(upstream_msg, dict):
                self._log(f"WARNING: non-object JSON-RPC message from upstream: {upstream_line[:80]}")
                continue

            if "method" in upstream_msg:
                self._send_to_host(upstream_msg)
                continue

            resp_id = upstream_msg.get("id")
            meta = self._pending_requests.pop(resp_id, None) if resp_id is not None else None
            method = meta["method"] if meta else None
            if method == "tools/list":
                upstream_msg = self._intercept_tools_list(upstream_msg)
            elif method == "tools/call":
                upstream_msg = await self._intercept_response(upstream_msg, req_meta=meta)

            self._send_to_host(upstream_msg)

    async def run(self) -> None:
        """Run bidirectional host<->upstream tasks with id-based correlation and lease heartbeat."""
        await self.start()
        assert self._proc is not None
        assert self._proc.stdin is not None
        assert self._proc.stdout is not None

        loop = asyncio.get_event_loop()
        host_task = asyncio.create_task(self._host_to_upstream(loop))
        upstream_task = asyncio.create_task(self._upstream_to_host(loop))
        heartbeat_task = asyncio.create_task(self._lease_heartbeat_loop())

        try:
            done, _pending = await asyncio.wait(
                {host_task, upstream_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if upstream_task in done:
                if not host_task.done():
                    host_task.cancel()
                    try:
                        await host_task
                    except asyncio.CancelledError:
                        pass
            else:
                try:
                    await asyncio.wait_for(upstream_task, timeout=2.0)
                except asyncio.TimeoutError:
                    upstream_task.cancel()
                    try:
                        await upstream_task
                    except asyncio.CancelledError:
                        pass
        finally:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
            await self._release_held_leases()


def _resolve_agent_id(arg: str) -> str:
    """Resolve agent ID from CLI arg (treating '' and 'auto' as unset), MESI_AGENT_ID, or PID."""
    cleaned = arg.strip()
    if cleaned == "auto":
        cleaned = ""
    return cleaned or os.environ.get("MESI_AGENT_ID", "").strip() or f"agent-{os.getpid()}"


def main() -> None:
    """CLI entry point: python -m mesi_mcp.proxy <agent_id|auto> <upstream_cmd...>"""
    if len(sys.argv) < 3:
        print("usage: python -m mesi_mcp.proxy <agent_id|auto> <upstream_cmd> [args...]", file=sys.stderr)
        sys.exit(1)
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    agent_id = _resolve_agent_id(sys.argv[1])
    upstream_cmd = sys.argv[2:]
    repo_root = resolve_repo_root(upstream_cmd=upstream_cmd)
    store = BusStore(repo_root=repo_root)

    async def _run() -> None:
        await store.connect()
        proxy = MesiProxy(upstream_cmd, agent_id, store, repo_root=repo_root)
        try:
            await proxy.run()
        finally:
            await store.close()

    asyncio.run(_run())


if __name__ == "__main__":
    main()
