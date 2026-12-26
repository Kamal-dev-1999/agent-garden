"""Agent orchestration runtime for MESI-Bus Mission Control."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from typing import Any

from fastapi import HTTPException

AGENT_ID_RE = re.compile(r"^[a-zA-Z0-9._-]{1,64}$")

DEFAULT_MODELS = [
    "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b",
    "nvidia/nvidia/nemotron-3.5-super-vl-120b-a12b",
    "nvidia/z-ai/glm-5.3-flash",
    "nvidia/minimaxai/minimax-m3.1-flash",
    "opencode/nemotron-3.5-lightning-free",
]


def _get_log_dir() -> Path:
    base = os.getenv("MESI_LOG_DIR", str(Path(tempfile.gettempdir()) / "mesi_mcp_logs"))
    p = Path(base).resolve()
    p.mkdir(parents=True, exist_ok=True)
    return p


class AgentOrchestrator:
    """Manages launching, monitoring, log tailing, and tree-killing of OpenCode agents."""

    def __init__(self, repo_root: Path | None = None) -> None:
        self.repo_root = (
            Path(repo_root).resolve()
            if repo_root
            else Path(__file__).resolve().parent.parent.parent
        )
        self.procs: dict[str, subprocess.Popen] = {}
        self._log_handles: dict[str, Any] = {}
        self.log_file_paths: dict[str, str] = {}
        self.agent_states: dict[str, dict[str, Any]] = {}
        self.monitor_tasks: dict[str, asyncio.Task] = {}
        self._watcher_proc: subprocess.Popen | None = None
        self.watcher_info: dict[str, Any] = {
            "status": "stopped",
            "pid": None,
            "repo_dir": "",
            "managed": False,
        }
        self._cached_models: list[str] | None = None
        self.logger = logging.getLogger("mesi.orchestrator")

    # ------------------------------------------------------------------
    # Executable Discovery
    # ------------------------------------------------------------------
    @staticmethod
    def _discover_opencode_exe() -> str | None:
        explicit = [
            Path(r"C:\nvm4w\nodejs\node_modules\@opencode\cli\bin\opencode.exe"),
            Path(os.getenv("APPDATA", ""))
            / "npm"
            / "node_modules"
            / "@opencode"
            / "cli"
            / "bin"
            / "opencode.exe",
        ]
        nvm_root = Path(os.getenv("LOCALAPPDATA", "")) / "nvm"
        if nvm_root.is_dir():
            for child in nvm_root.iterdir():
                cand = child / "node_modules" / "@opencode" / "cli" / "bin" / "opencode.exe"
                explicit.append(cand)
        for cand in explicit:
            try:
                if cand.is_file():
                    return str(cand)
            except OSError:
                continue
        found = shutil.which("opencode.exe") or shutil.which("opencode")
        return found

    @staticmethod
    def _discover_uv_exe() -> str:
        candidates = [
            Path.home() / ".local" / "bin" / "uv.exe",
            Path(r"C:\Users\Kamal\.local\bin\uv.exe"),
        ]
        for c in candidates:
            if c.is_file():
                return str(c).replace("\\", "/")
        found = shutil.which("uv")
        return found.replace("\\", "/") if found else "uv"

    def _discover_models(self) -> list[str]:
        if self._cached_models is not None:
            return self._cached_models
        exe = self._discover_opencode_exe()
        discovered: list[str] = []
        if exe:
            try:
                res = subprocess.run(
                    [exe, "models"],
                    capture_output=True,
                    text=True,
                    timeout=5,
                    stdin=subprocess.DEVNULL,
                )
                if res.returncode == 0 and res.stdout:
                    for line in res.stdout.splitlines():
                        m = line.strip()
                        if "/" in m and " " not in m:
                            discovered.append(m)
            except Exception:
                pass
        # Keep proven fast models first, then any extra discovered models
        merged = list(DEFAULT_MODELS)
        for m in discovered:
            if m not in merged:
                merged.append(m)
        self._cached_models = merged
        return merged

    # ------------------------------------------------------------------
    # Process Kill Helper
    # ------------------------------------------------------------------
    @staticmethod
    def _kill_process_tree(proc: subprocess.Popen | int | None) -> None:
        if proc is None:
            return
        pid = proc.pid if isinstance(proc, subprocess.Popen) else int(proc)
        if sys.platform.startswith("win"):
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                stdin=subprocess.DEVNULL,
            )
        else:
            import signal

            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
        if isinstance(proc, subprocess.Popen):
            try:
                proc.wait(timeout=3)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass

    @staticmethod
    def _close_log_handle(handle: Any) -> None:
        if handle is not None and not getattr(handle, "closed", True):
            try:
                handle.flush()
                handle.close()
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Config & Repo Inspection
    # ------------------------------------------------------------------
    def get_config(self) -> dict[str, Any]:
        opencode_exe = self._discover_opencode_exe()
        presets = []
        shareit = Path("D:/Downloads/ShareIt")
        if shareit.is_dir():
            presets.append({"label": "ShareIt", "path": "D:/Downloads/ShareIt"})
        presets.append(
            {"label": "mesi-mcp", "path": str(self.repo_root).replace("\\", "/")}
        )
        default_repo = (
            "D:/Downloads/ShareIt"
            if shareit.is_dir()
            else str(self.repo_root).replace("\\", "/")
        )
        return {
            "default_repo": default_repo,
            "opencode_available": opencode_exe is not None,
            "opencode_exe": opencode_exe or "",
            "models": self._discover_models(),
            "presets": presets,
            "watcher": self.get_watcher_info(),
        }

    def check_repo(self, repo_dir: str) -> dict[str, Any]:
        raw = (repo_dir or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="Repository path is required")
        resolved = Path(raw).resolve()
        exists = resolved.is_dir()
        return {
            "exists": exists,
            "path": str(resolved).replace("\\", "/"),
            "has_opencode_json": exists and (resolved / "opencode.json").is_file(),
            "has_agents_md": exists and (resolved / "AGENTS.md").is_file(),
            "is_git": exists and (resolved / ".git").exists(),
        }

    def _scaffold_config(self, repo_path: Path) -> None:
        repo_posix = str(repo_path.resolve()).replace("\\", "/")
        mesi_posix = str(self.repo_root).replace("\\", "/")
        uv_exe = self._discover_uv_exe()

        opencode_json = repo_path / "opencode.json"
        if not opencode_json.exists():
            cfg = {
                "$schema": "https://opencode.ai/config.json",
                "mcp": {
                    "servers": {
                        "mesi-bus": {
                            "type": "local",
                            "codemode": False,
                            "command": [
                                uv_exe,
                                "--directory",
                                mesi_posix,
                                "run",
                                "python",
                                "-m",
                                "mesi_mcp.proxy",
                                "auto",
                                r"C:\Windows\System32\cmd.exe",
                                "/c",
                                "npx",
                                "-y",
                                "@modelcontextprotocol/server-filesystem",
                                repo_posix,
                            ],
                            "environment": {"MESI_REPO_ROOT": repo_posix},
                        }
                    }
                },
            }
            opencode_json.write_text(
                json.dumps(cfg, indent=2) + "\n", encoding="utf-8"
            )

        agents_md = repo_path / "AGENTS.md"
        if not agents_md.exists():
            agents_md.write_text(
                f"## Multi-Agent Bus Rules\n\n"
                f"1. Use ONLY `mesi-bus` MCP tools (`list_directory`, `read_text_file`, `write_file`, `edit_file`, `bus_intent`, `bus_guide`, `bus_tombstone`) for exploring, reading, and editing files under `{repo_posix}`.\n"
                f"2. Always call `bus_intent` to claim a lease on a relative POSIX `file` path + `symbol` BEFORE editing or writing a file.\n"
                f"3. Obey any `[BUS_DELTA]` or `SEMANTIC_CONFLICT` message immediately; rebase cleanly instead of overwriting peers.\n"
                f"4. Use `bus_guide` to broadcast interface contracts, ownership boundaries, and progress updates (`fact_key`/`fact_val`) so peers coordinate cleanly.\n"
                f"5. Use `bus_tombstone` if an attempted change or verification fails.\n",
                encoding="utf-8",
            )

    @staticmethod
    def _synthesize_prompt(
        agent_id: str,
        repo_path: Path,
        role: str = "",
        shared_goal: str = "",
    ) -> str:
        repo_posix = str(repo_path.resolve()).replace("\\", "/")
        goal_line = (
            f"Shared Swarm Goal: {shared_goal.strip()}\n"
            if shared_goal and shared_goal.strip()
            else "Autonomously inspect the repository, read peer claims/contracts from [COLD_START_REGISTER_DUMP] & [BUS_DELTA], and choose a distinct, non-overlapping scope so peers do not duplicate work.\n"
        )
        role_line = f"Assigned Role: {role.strip()}\n" if role and role.strip() else ""
        return (
            f"You are `{agent_id}`, operating inside `{repo_posix}`.\n"
            f"{role_line}{goal_line}"
            "Follow AGENTS.md strictly: use ONLY `mesi-bus` MCP tools "
            "(`mesi-bus_list_directory`, `mesi-bus_read_text_file`, `mesi-bus_write_file`, "
            "`mesi-bus_edit_file`, `mesi-bus_bus_intent`, `mesi-bus_bus_guide`, `mesi-bus_bus_tombstone`). "
            "Never use built-in read/write/edit/bash tools on project files.\n"
            "1. Start by calling `mesi-bus_list_directory` on `{repo_posix}` (never descend into node_modules/.next/.git).\n"
            "2. Check [COLD_START_REGISTER_DUMP] and [BUS_DELTA] to see what peers already claimed, then announce your exact ownership scope via `mesi-bus_bus_guide`.\n"
            "3. Claim `mesi-bus_bus_intent` BEFORE creating or modifying any file.\n"
            "4. Broadcast handoffs, interface contracts, and completion summary (including `fact_key`/`fact_val`) via `mesi-bus_bus_guide`."
        ).replace("{repo_posix}", repo_posix)

    # ------------------------------------------------------------------
    # Fleet Launch / Stop / Monitor
    # ------------------------------------------------------------------
    async def launch_fleet(
        self,
        repo_dir: str,
        count: int = 3,
        model: str = DEFAULT_MODELS[0],
        timeout_secs: int = 300,
        shared_goal: str = "",
        auto_setup_config: bool = True,
        restart_watcher: bool = False,
        agents: list[dict[str, Any]] | None = None,
        store: Any | None = None,
    ) -> dict[str, Any]:
        raw_repo = (repo_dir or "").strip()
        if not raw_repo:
            raise HTTPException(status_code=400, detail="repo_dir is required")
        resolved = Path(raw_repo).resolve()
        if not resolved.is_dir():
            raise HTTPException(
                status_code=400, detail=f"Repository directory does not exist: {repo_dir}"
            )

        if not (1 <= count <= 8):
            raise HTTPException(
                status_code=400, detail=f"Agent count must be between 1 and 8 (got {count})"
            )

        exe = self._discover_opencode_exe()
        if not exe:
            raise HTTPException(
                status_code=500, detail="opencode.exe binary not found on this machine"
            )

        if timeout_secs < 15 or timeout_secs > 1800:
            raise HTTPException(
                status_code=400, detail="timeout_secs must be between 15 and 1800"
            )

        slot_specs: list[dict[str, str]] = []
        if agents:
            for idx, spec in enumerate(agents[:count], start=1):
                aid = (spec.get("agent_id") or f"agent-{idx}").strip()
                if not AGENT_ID_RE.match(aid):
                    raise HTTPException(status_code=400, detail=f"Invalid agent_id: {aid}")
                slot_specs.append(
                    {
                        "agent_id": aid,
                        "model": (spec.get("model") or model or DEFAULT_MODELS[0]).strip(),
                        "role": (spec.get("role") or "").strip(),
                        "prompt": (spec.get("prompt") or "").strip(),
                    }
                )
        else:
            for idx in range(1, count + 1):
                slot_specs.append(
                    {
                        "agent_id": f"agent-{idx}",
                        "model": model or DEFAULT_MODELS[0],
                        "role": "",
                        "prompt": "",
                    }
                )

        # Reject duplicate IDs within the request or already-running IDs
        seen: set[str] = set()
        for spec in slot_specs:
            aid = spec["agent_id"]
            if aid in seen:
                raise HTTPException(status_code=400, detail=f"Duplicate agent_id: {aid}")
            seen.add(aid)
            existing_proc = self.procs.get(aid)
            if existing_proc is not None and existing_proc.poll() is None:
                raise HTTPException(
                    status_code=409, detail=f"Agent {aid} is already running"
                )

        if auto_setup_config:
            self._scaffold_config(resolved)

        if restart_watcher:
            await self.restart_watcher(str(resolved))

        log_dir = _get_log_dir()
        launched: list[str] = []
        errors: list[str] = []

        for spec in slot_specs:
            aid = spec["agent_id"]
            slot_model = spec["model"] or DEFAULT_MODELS[0]
            prompt = spec["prompt"] or self._synthesize_prompt(
                aid, resolved, role=spec["role"], shared_goal=shared_goal
            )
            log_path = (log_dir / f"{aid}_{int(time.time())}.log").resolve()
            if not log_path.is_relative_to(log_dir):
                raise HTTPException(status_code=400, detail="Invalid log path")

            # Clean previous monitor handle for relaunched slots
            prev_task = self.monitor_tasks.pop(aid, None)
            if prev_task and not prev_task.done():
                prev_task.cancel()
            self._close_log_handle(self._log_handles.pop(aid, None))

            env = os.environ.copy()
            env.pop("VIRTUAL_ENV", None)
            env["MESI_AGENT_ID"] = aid
            env["MESI_REPO_ROOT"] = str(resolved).replace("\\", "/")

            try:
                log_f = open(log_path, "w", encoding="utf-8", errors="replace")
                proc = subprocess.Popen(
                    [
                        exe,
                        "--standalone",
                        "--print-logs",
                        "--log-level",
                        "info",
                        "run",
                        "--auto",
                        "--model",
                        slot_model,
                        prompt,
                    ],
                    cwd=str(resolved),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=log_f,
                    stderr=subprocess.STDOUT,
                )
            except Exception as exc:
                errors.append(f"{aid}: {exc}")
                continue

            now = time.time()
            self.procs[aid] = proc
            self._log_handles[aid] = log_f
            self.log_file_paths[aid] = str(log_path)
            self.agent_states[aid] = {
                "id": aid,
                "pid": proc.pid,
                "status": "running",
                "rc": None,
                "model": slot_model,
                "role": spec["role"] or "autonomous",
                "prompt": spec["prompt"],
                "repo_dir": str(resolved).replace("\\", "/"),
                "started_at": now,
                "ended_at": None,
                "elapsed_s": 0.0,
                "timeout_secs": timeout_secs,
                "log_file": str(log_path),
            }
            launched.append(aid)

            if store is not None:
                try:
                    await store.redis.xadd(
                        "stream:bus:events",
                        {
                            "type": "AGENT_STARTED",
                            "payload": json.dumps(
                                {
                                    "agent_id": aid,
                                    "pid": proc.pid,
                                    "model": slot_model,
                                    "role": self.agent_states[aid]["role"],
                                    "repo_dir": self.agent_states[aid]["repo_dir"],
                                },
                                separators=(",", ":"),
                            ),
                        },
                        maxlen=1000,
                        approximate=True,
                    )
                except Exception:
                    pass

            self.monitor_tasks[aid] = asyncio.create_task(
                self._monitor_agent(aid, timeout_secs=timeout_secs, store=store)
            )

        return {
            "launched": launched,
            "errors": errors,
            "watcher": self.get_watcher_info(),
            "agents": self.list_agents(),
        }

    async def _monitor_agent(
        self, agent_id: str, timeout_secs: int, store: Any | None = None
    ) -> None:
        proc = self.procs.get(agent_id)
        if proc is None:
            return
        started = self.agent_states.get(agent_id, {}).get("started_at") or time.time()
        try:
            while True:
                await asyncio.sleep(0.5)
                rc = proc.poll()
                now = time.time()
                elapsed = max(0.0, now - float(started))
                if rc is not None:
                    self._close_log_handle(self._log_handles.pop(agent_id, None))
                    state = self.agent_states.get(agent_id)
                    if state and state.get("status") == "running":
                        state["status"] = "completed" if rc == 0 else "failed"
                        state["rc"] = rc
                        state["ended_at"] = now
                        state["elapsed_s"] = round(elapsed, 1)
                    if store is not None:
                        try:
                            await self._release_agent_leases(store, agent_id)
                            await store.redis.xadd(
                                "stream:bus:events",
                                {
                                    "type": "AGENT_EXITED",
                                    "payload": json.dumps(
                                        {
                                            "agent_id": agent_id,
                                            "rc": rc,
                                            "status": state["status"] if state else "exited",
                                            "elapsed_s": round(elapsed, 1),
                                        },
                                        separators=(",", ":"),
                                    ),
                                },
                                maxlen=1000,
                                approximate=True,
                            )
                        except Exception:
                            pass
                    return
                if elapsed >= timeout_secs:
                    self._kill_process_tree(proc)
                    self._close_log_handle(self._log_handles.pop(agent_id, None))
                    state = self.agent_states.get(agent_id)
                    if state:
                        state["status"] = "timed_out"
                        state["rc"] = -1
                        state["ended_at"] = now
                        state["elapsed_s"] = round(elapsed, 1)
                    if store is not None:
                        try:
                            await self._release_agent_leases(store, agent_id)
                            await store.redis.xadd(
                                "stream:bus:events",
                                {
                                    "type": "AGENT_TIMEOUT",
                                    "payload": json.dumps(
                                        {"agent_id": agent_id, "elapsed_s": round(elapsed, 1)},
                                        separators=(",", ":"),
                                    ),
                                },
                                maxlen=1000,
                                approximate=True,
                            )
                        except Exception:
                            pass
                    return
        except asyncio.CancelledError:
            return
        finally:
            self.monitor_tasks.pop(agent_id, None)

    async def _release_agent_leases(self, store: Any, agent_id: str) -> None:
        if store is None:
            return
        keys = await store.redis.keys("mesi:lease:*")
        for key in keys:
            if await store.redis.get(key) == agent_id:
                await store.redis.delete(key)

    async def stop_agent(
        self, agent_id: str, store: Any | None = None
    ) -> dict[str, Any]:
        if not AGENT_ID_RE.match(agent_id):
            raise HTTPException(status_code=400, detail=f"Invalid agent_id: {agent_id}")
        if agent_id not in self.agent_states and agent_id not in self.procs:
            raise HTTPException(status_code=404, detail=f"Unknown agent: {agent_id}")

        task = self.monitor_tasks.pop(agent_id, None)
        if task and not task.done():
            task.cancel()

        proc = self.procs.get(agent_id)
        if proc is not None and proc.poll() is None:
            self._kill_process_tree(proc)

        self._close_log_handle(self._log_handles.pop(agent_id, None))

        now = time.time()
        state = self.agent_states.get(agent_id)
        if state:
            started = state.get("started_at") or now
            state["status"] = "killed"
            state["ended_at"] = now
            state["elapsed_s"] = round(max(0.0, now - float(started)), 1)
            state["rc"] = proc.returncode if proc else None

        if store is not None:
            try:
                await self._release_agent_leases(store, agent_id)
                await store.redis.xadd(
                    "stream:bus:events",
                    {
                        "type": "AGENT_KILLED",
                        "payload": json.dumps(
                            {"agent_id": agent_id}, separators=(",", ":")
                        ),
                    },
                    maxlen=1000,
                    approximate=True,
                )
            except Exception:
                pass

        return {"status": "killed", "agent_id": agent_id}

    async def stop_all(self, store: Any | None = None) -> dict[str, Any]:
        stopped: list[str] = []
        for aid, state in list(self.agent_states.items()):
            proc = self.procs.get(aid)
            if state.get("status") == "running" or (proc is not None and proc.poll() is None):
                await self.stop_agent(aid, store=store)
                stopped.append(aid)
        return {"stopped": stopped}

    async def get_logs(self, agent_id: str, tail: int = 300) -> dict[str, Any]:
        if not AGENT_ID_RE.match(agent_id):
            raise HTTPException(status_code=400, detail=f"Invalid agent_id: {agent_id}")
        state = self.agent_states.get(agent_id)
        if state is None:
            raise HTTPException(status_code=404, detail=f"Unknown agent: {agent_id}")

        log_file = state.get("log_file") or self.log_file_paths.get(agent_id)
        lines: list[str] = []
        if log_file:
            log_dir = _get_log_dir()
            resolved_log = Path(log_file).resolve()
            if not resolved_log.is_relative_to(log_dir):
                raise HTTPException(status_code=403, detail="Log path outside log directory")
            if resolved_log.is_file():
                try:
                    raw_text = resolved_log.read_text(encoding="utf-8", errors="replace")
                    all_lines = raw_text.splitlines()
                    lines = all_lines[-tail:] if tail > 0 else all_lines
                except OSError:
                    lines = []

        return {
            "agent_id": agent_id,
            "status": state.get("status", "unknown"),
            "pid": state.get("pid"),
            "log_file": str(log_file or ""),
            "lines": lines,
            "text": "\n".join(lines),
        }

    def list_agents(self) -> list[dict[str, Any]]:
        now = time.time()
        items: list[dict[str, Any]] = []
        for aid, state in self.agent_states.items():
            proc = self.procs.get(aid)
            if state.get("status") == "running" and proc is not None and proc.poll() is None:
                elapsed = round(max(0.0, now - float(state.get("started_at") or now)), 1)
            else:
                elapsed = state.get("elapsed_s") or 0.0
            items.append(
                {
                    "id": aid,
                    "pid": state.get("pid"),
                    "status": state.get("status", "idle"),
                    "rc": state.get("rc"),
                    "model": state.get("model", ""),
                    "role": state.get("role", ""),
                    "prompt": state.get("prompt", ""),
                    "repo_dir": state.get("repo_dir", ""),
                    "started_at": state.get("started_at"),
                    "ended_at": state.get("ended_at"),
                    "elapsed_s": elapsed,
                    "timeout_secs": state.get("timeout_secs", 300),
                    "log_file": state.get("log_file", ""),
                }
            )
        items.sort(key=lambda x: x.get("started_at") or 0.0, reverse=True)
        return items

    # ------------------------------------------------------------------
    # Watcher Control
    # ------------------------------------------------------------------
    def get_watcher_info(self) -> dict[str, Any]:
        if self._watcher_proc is not None:
            if self._watcher_proc.poll() is None:
                return dict(self.watcher_info)
            self.watcher_info["status"] = "stopped"
            self.watcher_info["pid"] = None
        return dict(self.watcher_info)

    async def restart_watcher(self, repo_dir: str) -> dict[str, Any]:
        raw = (repo_dir or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="repo_dir is required")
        resolved = Path(raw).resolve()
        if not resolved.is_dir():
            raise HTTPException(status_code=400, detail=f"Invalid repo_dir: {repo_dir}")

        if self._watcher_proc is not None and self._watcher_proc.poll() is None:
            self._kill_process_tree(self._watcher_proc)
            self._watcher_proc = None

        env = os.environ.copy()
        env.pop("VIRTUAL_ENV", None)
        proc = subprocess.Popen(
            [sys.executable, "-m", "mesi_mcp.watcher", str(resolved)],
            cwd=str(self.repo_root),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self._watcher_proc = proc
        self.watcher_info = {
            "status": "running",
            "pid": proc.pid,
            "repo_dir": str(resolved).replace("\\", "/"),
            "managed": True,
        }
        return dict(self.watcher_info)

    # ------------------------------------------------------------------
    # Bus Reset
    # ------------------------------------------------------------------
    async def reset_bus(
        self,
        store: Any | None = None,
        keep_symbols: bool = True,
        clear_roster: bool = False,
    ) -> dict[str, Any]:
        if store is not None:
            patterns = [
                "mesi:cursor:*",
                "mesi:readers:*",
                "mesi:lease:*",
                "mesi:invalid:*",
            ]
            if not keep_symbols:
                patterns.append("mesi:sym:*")
            for pat in patterns:
                keys = await store.redis.keys(pat)
                if keys:
                    await store.redis.delete(*keys)
            await store.redis.delete("stream:bus:events")

            db_path = Path(store.sqlite_path)
            if db_path.exists():
                conn = sqlite3.connect(str(db_path), timeout=3.0)
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                    tables = {
                        r[0]
                        for r in conn.execute(
                            "SELECT name FROM sqlite_master WHERE type='table'"
                        ).fetchall()
                    }
                    if "wal_facts" in tables:
                        conn.execute("DELETE FROM wal_facts")
                    if "tombstones" in tables:
                        conn.execute("DELETE FROM tombstones")
                    conn.commit()
                finally:
                    conn.close()

        if clear_roster:
            for aid, state in list(self.agent_states.items()):
                if state.get("status") != "running":
                    self.agent_states.pop(aid, None)
                    self.procs.pop(aid, None)

        return {
            "status": "reset",
            "keep_symbols": keep_symbols,
            "clear_roster": clear_roster,
        }

    # ------------------------------------------------------------------
    # Shutdown
    # ------------------------------------------------------------------
    async def shutdown(self) -> None:
        for aid in list(self.monitor_tasks.keys()):
            t = self.monitor_tasks.pop(aid, None)
            if t and not t.done():
                t.cancel()
        for aid, proc in list(self.procs.items()):
            if proc.poll() is None:
                self._kill_process_tree(proc)
        for aid in list(self._log_handles.keys()):
            self._close_log_handle(self._log_handles.pop(aid, None))
        if self._watcher_proc is not None and self._watcher_proc.poll() is None:
            self._kill_process_tree(self._watcher_proc)
            self._watcher_proc = None
