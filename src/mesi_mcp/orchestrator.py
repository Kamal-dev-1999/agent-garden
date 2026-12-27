"""Agent orchestration runtime for MESI-Bus Mission Control."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
import random
import re
import shutil
import sqlite3
import string
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import uuid

from fastapi import HTTPException

AGENT_ID_RE = re.compile(r"^[a-zA-Z0-9._-]{1,64}$")
ACTIVE_AGENT_STATUSES = frozenset({"queued", "running", "cooling_down", "retrying"})

DEFAULT_MODELS = [
    "opencode/deepseek-v4.1-flash-free",
    "opencode/mimo-v2.6-flash-free",
    "nvidia/nvidia/nemotron-3.5-lightning-30b-a3b",
    "nvidia/nvidia/nemotron-3.5-super-vl-120b-a12b",
    "nvidia/z-ai/glm-5.3-flash",
    "nvidia/minimaxai/minimax-m3.1-flash",
    "opencode/nemotron-3.5-lightning-free",
]

# Precompiled patterns scoped to HTTP/SDK retry & provider error output to avoid
# false positives when an agent reads application source code mentioning "429".
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_RATE_LIMIT_RE = re.compile(
    r"(?:"
    r"Provider request failed with HTTP 429|"
    r"retrying\s*\(attempt\s*\d+\)\s*:.*?(?:429|Too Many Requests|rate[_ -]?limit)|"
    r'"(?:status|statusCode)"\s*:\s*429|'
    r"\bHTTP\s*429\b|"
    r"\b429\s+Too\s+Many\s+Requests\b|"
    r"\b(?:RateLimitError|rate_limit_exceeded|ResourceExhausted)\b|"
    r"(?:Provider|API|Request|Error)[^\n]{0,80}\b(?:rate\s+limit\s+exceeded|too\s+many\s+requests|quota\s+exceeded)\b"
    r")",
    re.IGNORECASE,
)
_TRANSIENT_ERR_RE = re.compile(
    r"(?:"
    r"Provider request failed with HTTP 5(?:02|03|04|29)|"
    r"retrying\s*\(attempt\s*\d+\)\s*:.*?(?:502|503|504|temporarily unavailable|overloaded|ECONNRESET|ETIMEDOUT)|"
    r"\bHTTP\s*5(?:02|03|04)\b|"
    r"\boverloaded_error\b"
    r")",
    re.IGNORECASE,
)
_FATAL_ERR_RE = re.compile(
    r"(?:"
    r"Provider request failed with HTTP 40[134]|"
    r"\b(?:Invalid API key|AuthenticationError|PermissionDeniedError|model not found|unknown model)\b|"
    r"\bcontext[_ ]length[_ ]exceeded\b"
    r")",
    re.IGNORECASE,
)
_RETRY_AFTER_RE = re.compile(
    r"(?:retry[-_\s]?after(?:\s*[:=]\s*|\s+)|retry\s+in\s+|reset\s+in\s+)"
    r"(\d+(?:\.\d+)?)\s*(ms|s|sec|secs|seconds|m|min|minutes)?",
    re.IGNORECASE,
)
_RETRY_ATTEMPT_RE = re.compile(r"retrying\s*\(attempt\s*(\d+)\)", re.IGNORECASE)
_SESSION_ID_RE = re.compile(r"\b(ses_[a-zA-Z0-9]{10,})\b")


def extract_provider(model: str) -> str:
    """Return normalized provider bucket name (e.g. 'nvidia', 'opencode')."""
    raw = (model or "").strip()
    if "/" in raw:
        return raw.split("/", 1)[0].strip().lower() or "default"
    return "default"


def parse_retry_after_seconds(text: str) -> float | None:
    """Extract Retry-After / reset delay in seconds if present in provider output."""
    clean = _ANSI_RE.sub("", text or "")
    best: float | None = None
    for m in _RETRY_AFTER_RE.finditer(clean):
        try:
            val = float(m.group(1))
        except ValueError:
            continue
        unit = (m.group(2) or "s").lower()
        if unit == "ms":
            val /= 1000.0
        elif unit.startswith("m") and unit != "ms":
            val *= 60.0
        if 0.5 <= val <= 600.0:
            best = max(best, val) if best is not None else val
    return round(best, 2) if best is not None else None


def inspect_log_chunk(text: str) -> dict[str, Any]:
    """Classify newly appended log lines for rate limits, transient errors, or fatal failures."""
    clean = _ANSI_RE.sub("", text or "")
    rate_limit_hits = 0
    transient_hits = 0
    fatal_errors: list[str] = []
    last_error = ""
    last_attempt_num = 0
    detected_session_id = ""
    retry_after_s: float | None = None

    for raw_line in clean.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("[MESI ORCHESTRATOR]") or line.startswith("====="):
            continue
        if not detected_session_id:
            sm = _SESSION_ID_RE.search(line)
            if sm and ("sessionID" in line or "session" in line.lower()):
                detected_session_id = sm.group(1)

        if _FATAL_ERR_RE.search(line):
            fatal_errors.append(line[:240])
            last_error = line[:240]
            continue

        is_rl = bool(_RATE_LIMIT_RE.search(line))
        is_tr = False if is_rl else bool(_TRANSIENT_ERR_RE.search(line))
        if is_rl:
            rate_limit_hits += 1
            last_error = line[:240]
        elif is_tr:
            transient_hits += 1
            last_error = line[:240]

        if is_rl or is_tr:
            am = _RETRY_ATTEMPT_RE.search(line)
            if am:
                try:
                    last_attempt_num = max(last_attempt_num, int(am.group(1)))
                except ValueError:
                    pass
            ra = parse_retry_after_seconds(line)
            if ra is not None:
                retry_after_s = max(retry_after_s, ra) if retry_after_s is not None else ra

    return {
        "rate_limit_hits": rate_limit_hits,
        "transient_hits": transient_hits,
        "fatal_errors": fatal_errors,
        "last_error": last_error,
        "last_attempt_num": last_attempt_num,
        "retry_after_s": retry_after_s,
        "session_id": detected_session_id,
    }


def compute_backoff_seconds(
    retry_attempt: int,
    base_cooldown_secs: float,
    consecutive_provider_429: int = 0,
    retry_after_s: float | None = None,
    max_cooldown_secs: float = 240.0,
    jitter: bool = True,
) -> float:
    """Exponential backoff with jitter, bounded below by explicit Retry-After."""
    exp_factor = max(0, retry_attempt - 1) + min(2, max(0, consecutive_provider_429 // 2))
    raw = float(base_cooldown_secs) * (2.0**exp_factor)
    if jitter:
        # Full-range bounded jitter [0.85x, 1.15x] prevents synchronized fleet storms
        raw *= 0.85 + 0.30 * random.random()
    if retry_after_s is not None:
        raw = max(raw, float(retry_after_s))
    return round(min(max_cooldown_secs, max(0.5, raw)), 2)


class ProviderRateGovernor:
    """Coordinates concurrency caps, launch staggering, and shared cooldowns per model provider."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._providers: dict[str, dict[str, Any]] = {}

    def _bucket(self, provider: str) -> dict[str, Any]:
        key = (provider or "default").strip().lower() or "default"
        bucket = self._providers.get(key)
        if bucket is None:
            bucket = {
                "provider": key,
                "in_flight": set(),
                "last_dispatch_at": 0.0,
                "cooldown_until": 0.0,
                "consecutive_429": 0,
                "total_429_incidents": 0,
                "last_429_at": None,
                "last_reason": "",
            }
            self._providers[key] = bucket
        return bucket

    async def try_acquire_slot(
        self,
        agent_id: str,
        provider: str,
        max_concurrent: int,
        stagger_secs: float,
    ) -> tuple[bool, float, str]:
        """Atomically acquire a dispatch slot or return (False, wait_until_ts, reason)."""
        async with self._lock:
            b = self._bucket(provider)
            now = time.time()
            # Re-entry by same agent should never deadlock itself
            b["in_flight"].discard(agent_id)

            cooldown_until = float(b["cooldown_until"])
            if cooldown_until > now:
                return False, cooldown_until, f"provider_cooldown:{b['provider']}"

            if len(b["in_flight"]) >= max(1, int(max_concurrent)):
                return (
                    False,
                    now + 0.35,
                    f"provider_slot:{len(b['in_flight'])}/{max_concurrent}",
                )

            next_allowed = float(b["last_dispatch_at"]) + max(0.0, float(stagger_secs))
            if next_allowed > now:
                return False, next_allowed, f"stagger_pacing:{b['provider']}"

            b["in_flight"].add(agent_id)
            b["last_dispatch_at"] = now
            return True, now, ""

    async def release_slot(
        self, agent_id: str, provider: str, had_rate_limit: bool = False
    ) -> None:
        """Release an active dispatch slot and decay error streak on clean completion."""
        async with self._lock:
            b = self._bucket(provider)
            b["in_flight"].discard(agent_id)
            if not had_rate_limit and b["consecutive_429"] > 0:
                b["consecutive_429"] = max(0, b["consecutive_429"] - 1)

    async def note_pressure(
        self, provider: str, soft_pause_secs: float, reason: str = ""
    ) -> float:
        """Push back next queued peer launch slightly when an active peer hits 429."""
        async with self._lock:
            b = self._bucket(provider)
            now = time.time()
            # Delay future dispatches via cooldown_until without tripping a long circuit break yet
            target = now + min(float(soft_pause_secs), 12.0)
            if target > b["cooldown_until"]:
                b["cooldown_until"] = target
            if reason:
                b["last_reason"] = reason[:180]
            return float(b["cooldown_until"])

    async def report_rate_limit(
        self,
        provider: str,
        agent_id: str,
        cooldown_secs: float,
        reason: str = "",
    ) -> tuple[float, int]:
        """Trip shared circuit-breaker cooldown window for all peers targeting `provider`."""
        async with self._lock:
            b = self._bucket(provider)
            now = time.time()
            b["in_flight"].discard(agent_id)
            b["consecutive_429"] += 1
            b["total_429_incidents"] += 1
            b["last_429_at"] = now
            candidate_until = now + max(0.5, float(cooldown_secs))
            if candidate_until > b["cooldown_until"]:
                b["cooldown_until"] = candidate_until
            if reason:
                b["last_reason"] = reason[:180]
            return float(b["cooldown_until"]), int(b["consecutive_429"])

    async def reset(self, provider: str | None = None) -> None:
        async with self._lock:
            if provider is None:
                self._providers.clear()
            else:
                self._providers.pop(provider.strip().lower(), None)

    def snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.time()
        out: dict[str, dict[str, Any]] = {}
        for name, b in sorted(self._providers.items()):
            cd_until = float(b["cooldown_until"])
            rem = max(0.0, cd_until - now)
            out[name] = {
                "provider": name,
                "in_flight": sorted(b["in_flight"]),
                "in_flight_count": len(b["in_flight"]),
                "cooldown_until": cd_until if rem > 0 else None,
                "cooldown_remaining_s": round(rem, 1),
                "throttled": rem > 0,
                "consecutive_429": b["consecutive_429"],
                "total_429_incidents": b["total_429_incidents"],
                "last_429_at": b["last_429_at"],
                "last_reason": b["last_reason"],
            }
        return out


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
        self._cancel_events: dict[str, asyncio.Event] = {}
        self.governor = ProviderRateGovernor()
        self.active_repo_dir: str = (
            os.getenv("MESI_DEFAULT_REPO", "").strip()
            or os.getenv("MESI_REPO_ROOT", "").strip()
        )
        self._watcher_proc: subprocess.Popen | None = None
        self._watcher_log_handle: Any = None
        self.watcher_info: dict[str, Any] = {
            "status": "stopped",
            "pid": None,
            "repo_dir": "",
            "managed": False,
        }
        self._cached_models: list[str] | None = None
        self._models_warming: bool = False
        self._models_lock = threading.Lock()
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
            Path.home() / ".local" / "bin" / "uv",
            Path.home() / ".cargo" / "bin" / "uv.exe",
            Path.home() / ".cargo" / "bin" / "uv",
        ]
        for c in candidates:
            if c.is_file():
                return str(c).replace("\\", "/")
        found = shutil.which("uv")
        return found.replace("\\", "/") if found else "uv"

    def _discover_models(self) -> list[str]:
        with self._models_lock:
            if self._cached_models is not None:
                return list(self._cached_models)
        exe = self._discover_opencode_exe()
        discovered: list[str] = []
        if exe:
            try:
                res = subprocess.run(
                    [exe, "models"],
                    capture_output=True,
                    text=True,
                    timeout=3,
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
        with self._models_lock:
            self._cached_models = merged
            self._models_warming = False
        return list(merged)

    def _get_models_fast(self) -> list[str]:
        """Return cached models immediately without blocking event loops on cold CLI warmup."""
        with self._models_lock:
            if self._cached_models is not None:
                return list(self._cached_models)
            should_warm = not self._models_warming
            if should_warm:
                self._models_warming = True
        if should_warm:
            threading.Thread(
                target=self._discover_models, daemon=True, name="mesi-models-warmup"
            ).start()
        return list(DEFAULT_MODELS)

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
        default_repo = ""
        if self.active_repo_dir:
            cand = Path(self.active_repo_dir)
            if cand.is_dir():
                default_repo = str(cand.resolve()).replace("\\", "/")
        defaults = self._default_policy_dict()
        return {
            "default_repo": default_repo,
            "home_dir": str(Path.home().resolve()).replace("\\", "/"),
            "opencode_available": opencode_exe is not None,
            "opencode_exe": opencode_exe or "",
            "models": self._get_models_fast(),
            "presets": [],
            "watcher": self.get_watcher_info(),
            "rate_limit_defaults": defaults,
            "rate_limits": self.governor.snapshot(),
        }

    @staticmethod
    def _default_policy_dict() -> dict[str, Any]:
        return {
            "stagger_secs": 4.0,
            "max_concurrent_per_provider": 2,
            "max_retries": 3,
            "base_cooldown_secs": 30.0,
            "rate_limit_grace_secs": 15.0,
            "rate_limit_abort_hits": 3,
            "auto_fallback": True,
            "fallback_after_attempt": 2,
        }

    def get_rate_limit_status(self) -> dict[str, Any]:
        """Return live per-provider rate-limit and concurrency gate telemetry."""
        return {
            "providers": self.governor.snapshot(),
            "defaults": self._default_policy_dict(),
        }

    def check_repo(self, repo_dir: str) -> dict[str, Any]:
        raw = (repo_dir or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="Repository path is required")
        resolved = Path(raw).resolve()
        exists = resolved.is_dir()
        posix_path = str(resolved).replace("\\", "/")
        if exists:
            self.active_repo_dir = posix_path
        return {
            "exists": exists,
            "path": posix_path,
            "has_opencode_json": exists and (resolved / "opencode.json").is_file(),
            "has_agents_md": exists and (resolved / "AGENTS.md").is_file(),
            "is_git": exists and (resolved / ".git").exists(),
        }

    def browse_directories(self, path: str = "") -> dict[str, Any]:
        """Browse local directories safely for interactive user workspace selection."""
        quick_places: list[dict[str, str]] = []
        home = Path.home().resolve()
        if home.is_dir():
            quick_places.append({"label": "Home", "path": str(home).replace("\\", "/")})
            for sub_name in ("Desktop", "Documents", "Downloads"):
                sub = home / sub_name
                if sub.is_dir():
                    quick_places.append(
                        {"label": sub_name, "path": str(sub).replace("\\", "/")}
                    )

        drives: list[dict[str, str]] = []
        if sys.platform.startswith("win"):
            for letter in string.ascii_uppercase:
                drv = f"{letter}:/"
                try:
                    if os.path.isdir(drv):
                        drives.append({"label": f"{letter}:", "path": drv})
                except OSError:
                    continue
        else:
            drives.append({"label": "/", "path": "/"})

        raw = (path or "").strip()
        if not raw:
            target = home if home.is_dir() else Path(".").resolve()
        else:
            target = Path(raw).resolve()
            if not target.is_dir():
                raise HTTPException(
                    status_code=400, detail=f"Directory does not exist: {raw}"
                )

        parent = target.parent
        parent_str = str(parent).replace("\\", "/") if parent != target else None

        entries: list[dict[str, Any]] = []
        try:
            children = sorted(
                (p for p in target.iterdir() if not p.name.startswith(".")),
                key=lambda p: p.name.lower(),
            )
            for child in children:
                try:
                    if not child.is_dir():
                        continue
                    entries.append(
                        {
                            "name": child.name,
                            "path": str(child.resolve()).replace("\\", "/"),
                            "is_git": (child / ".git").exists(),
                            "has_package_json": (child / "package.json").is_file(),
                            "has_pyproject": (child / "pyproject.toml").is_file(),
                            "has_opencode_json": (child / "opencode.json").is_file(),
                        }
                    )
                except OSError:
                    continue
                if len(entries) >= 300:
                    break
        except PermissionError as exc:
            raise HTTPException(
                status_code=403, detail=f"Permission denied: {target}"
            ) from exc

        return {
            "current_path": str(target).replace("\\", "/"),
            "parent_path": parent_str,
            "is_git": (target / ".git").exists(),
            "has_opencode_json": (target / "opencode.json").is_file(),
            "quick_places": quick_places,
            "roots": drives,
            "entries": entries,
        }

    def _scaffold_config(self, repo_path: Path) -> None:
        repo_posix = str(repo_path.resolve()).replace("\\", "/")
        mesi_posix = str(self.repo_root).replace("\\", "/")
        uv_exe = self._discover_uv_exe()
        if sys.platform.startswith("win"):
            fs_cmd = [
                r"C:\Windows\System32\cmd.exe",
                "/c",
                "npx",
                "--prefer-offline",
                "-y",
                "@modelcontextprotocol/server-filesystem",
                repo_posix,
            ]
        else:
            npx_exe = shutil.which("npx") or "npx"
            fs_cmd = [
                npx_exe,
                "--prefer-offline",
                "-y",
                "@modelcontextprotocol/server-filesystem",
                repo_posix,
            ]

        opencode_json = repo_path / "opencode.json"
        mesi_bus_env = {
            "MESI_REPO_ROOT": repo_posix,
            "MESI_SQLITE_PATH": f"{repo_posix}/.mesi/state.db",
        }
        mesi_bus_cmd = [
            uv_exe,
            "--directory",
            mesi_posix,
            "run",
            "python",
            "-m",
            "mesi_mcp.proxy",
            "auto",
            *fs_cmd,
        ]
        if opencode_json.exists():
            try:
                existing = json.loads(
                    opencode_json.read_text(encoding="utf-8-sig")
                )
                cfg = existing if isinstance(existing, dict) else {}
            except (OSError, json.JSONDecodeError):
                cfg = {}
        else:
            cfg = {}

        if "$schema" not in cfg:
            cfg["$schema"] = "https://opencode.ai/config.json"
        mcp_block = cfg.get("mcp")
        if not isinstance(mcp_block, dict):
            mcp_block = {}
            cfg["mcp"] = mcp_block
        servers_block = mcp_block.get("servers")
        if not isinstance(servers_block, dict):
            servers_block = {}
            mcp_block["servers"] = servers_block

        prev_mesi = servers_block.get("mesi-bus")
        merged_env = (
            dict(prev_mesi.get("environment"))
            if isinstance(prev_mesi, dict) and isinstance(prev_mesi.get("environment"), dict)
            else {}
        )
        merged_env.update(mesi_bus_env)
        entry = dict(prev_mesi) if isinstance(prev_mesi, dict) else {}
        entry.update(
            {
                "type": "local",
                "codemode": False,
                "command": mesi_bus_cmd,
                "environment": merged_env,
            }
        )
        servers_block["mesi-bus"] = entry
        opencode_json.write_text(
            json.dumps(cfg, indent=2) + "\n", encoding="utf-8"
        )

        agents_md = repo_path / "AGENTS.md"
        if not agents_md.exists():
            agents_md.write_text(
                f"## Multi-Agent Bus Rules\n\n"
                f"1. Use ONLY `mesi-bus` MCP tools (`bus_context`, `bus_partition`, `list_directory`, `read_text_file`, `write_file`, `edit_file`, `bus_intent`, `bus_guide`, `bus_handoff`, `bus_tombstone`) for exploring, reading, and editing files under `{repo_posix}`.\n"
                f"2. Call `bus_context` FIRST instead of reading whole files so you receive only the relevant subgraph + 1-2 hop signatures.\n"
                f"3. Always call `bus_intent` to claim a lease on a relative POSIX `file` path + `symbol` BEFORE editing or writing a file.\n"
                f"4. Obey any `[BUS_DELTA]`, `LEASE_CONFLICT`, `SEMANTIC_CONFLICT`, or `[IMMUNE_TOMBSTONE]` immediately; rebase cleanly instead of overwriting peers.\n"
                f"5. Use `bus_guide` (with optional `scope_glob`) to broadcast interface contracts, ownership boundaries, and progress updates (`fact_key`/`fact_val`). Call `bus_handoff` if approaching step/context limits.\n"
                f"6. Use `bus_tombstone` if an attempted change or verification fails.\n",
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
            "(`mesi-bus_bus_context`, `mesi-bus_bus_partition`, `mesi-bus_list_directory`, `mesi-bus_read_text_file`, `mesi-bus_write_file`, "
            "`mesi-bus_edit_file`, `mesi-bus_bus_intent`, `mesi-bus_bus_guide`, `mesi-bus_bus_handoff`, `mesi-bus_bus_tombstone`). "
            "Never use built-in read/write/edit/bash tools on project files.\n"
            "1. Start by calling `mesi-bus_bus_context` (instead of bulk reading files) + `mesi-bus_list_directory` on `{repo_posix}` (never descend into node_modules/.next/.git).\n"
            "2. Check [COLD_START_REGISTER_DUMP] and [BUS_DELTA] to see what peers already claimed, then announce your exact ownership scope via `mesi-bus_bus_guide`.\n"
            "3. Claim `mesi-bus_bus_intent` BEFORE creating or modifying any file.\n"
            "4. Broadcast handoffs, interface contracts, and completion summary (including `fact_key`/`fact_val`) via `mesi-bus_bus_guide`."
        ).replace("{repo_posix}", repo_posix)

    # ------------------------------------------------------------------
    # Fleet Launch / Stop / Rate-Limited Monitor & Recovery
    # ------------------------------------------------------------------
    async def _emit_bus_event(
        self, store: Any | None, event_type: str, payload: dict[str, Any]
    ) -> None:
        if store is None:
            return
        try:
            if hasattr(store, "active_stream_key"):
                stream_key = store.active_stream_key(self)
            else:
                stream_key = getattr(store, "stream_key", "stream:bus:events")
            await store.redis.xadd(
                stream_key,
                {
                    "type": event_type,
                    "payload": json.dumps(payload, separators=(",", ":")),
                },
                maxlen=1000,
                approximate=True,
            )
        except Exception:
            pass

    @staticmethod
    async def _interruptible_sleep(
        cancel_event: asyncio.Event, seconds: float
    ) -> bool:
        """Sleep up to `seconds`, returning True immediately if cancelled."""
        if seconds <= 0:
            return cancel_event.is_set()
        try:
            await asyncio.wait_for(cancel_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return False

    @staticmethod
    def _default_opencode_db_path() -> Path:
        xdg_data = os.getenv("XDG_DATA_HOME", "").strip()
        if xdg_data:
            return Path(xdg_data) / "opencode" / "opencode.db"
        return Path.home() / ".local" / "share" / "opencode" / "opencode.db"

    @staticmethod
    async def _discover_session_id(
        exe: str,
        repo_dir: Path,
        session_title: str,
        db_path: Path | None = None,
    ) -> str:
        """Resolve OpenCode ses_... ID from SQLite without spawning opencode CLI/service."""
        if not session_title or "opencode" not in Path(exe).name.lower():
            return ""
        candidate_db = (
            db_path
            if db_path is not None
            else AgentOrchestrator._default_opencode_db_path()
        )
        if not candidate_db.is_file():
            return ""
        target_dir = Path(repo_dir).resolve().as_posix().rstrip("/").lower()

        def _query() -> str:
            conn: sqlite3.Connection | None = None
            try:
                uri = f"{candidate_db.resolve().as_uri()}?mode=ro"
                conn = sqlite3.connect(uri, uri=True, timeout=1.5)
                rows = conn.execute(
                    "SELECT id, directory FROM session_v2 "
                    "WHERE title = ? ORDER BY time_updated DESC LIMIT 10",
                    (session_title,),
                ).fetchall()
                for sid, raw_dir in rows:
                    row_dir = str(raw_dir or "").replace("\\", "/").rstrip("/").lower()
                    if row_dir == target_dir and sid:
                        return str(sid).strip()
                if rows and rows[0][0]:
                    return str(rows[0][0]).strip()
            except sqlite3.Error:
                return ""
            finally:
                if conn is not None:
                    conn.close()
            return ""

        try:
            return await asyncio.to_thread(_query)
        except Exception:
            return ""

    @staticmethod
    def _build_agent_command(
        exe: str,
        model: str,
        prompt: str,
        session_id: str = "",
        session_title: str = "",
    ) -> list[str]:
        cmd = [
            exe,
            "--standalone",
            "--print-logs",
            "--log-level",
            "info",
            "run",
            "--auto",
            "--model",
            model,
        ]
        if session_id:
            cmd.extend(["--session", session_id])
        elif session_title:
            cmd.extend(["--title", session_title])
        cmd.append(prompt)
        return cmd

    def _build_fallback_chain(
        self,
        primary_model: str,
        explicit_fallbacks: list[str] | None,
        auto_fallback: bool,
    ) -> list[str]:
        chain = [primary_model]
        if not auto_fallback:
            return chain
        if explicit_fallbacks:
            for cand in explicit_fallbacks:
                m = str(cand or "").strip()
                if m and m not in chain:
                    chain.append(m)
            return chain

        primary_provider = extract_provider(primary_model)
        cross_provider: list[str] = []
        same_provider: list[str] = []
        for cand in self._get_models_fast():
            m = str(cand or "").strip()
            if not m or m in chain:
                continue
            if extract_provider(m) != primary_provider:
                if m not in cross_provider:
                    cross_provider.append(m)
            else:
                if m not in same_provider:
                    same_provider.append(m)
        chain.extend(cross_provider)
        chain.extend(same_provider)
        return chain

    @staticmethod
    def _scan_log_tail(log_path: Path, offset: int) -> tuple[int, dict[str, Any], int]:
        """Read newly appended bytes from `log_path` starting at `offset`."""
        try:
            with open(log_path, "rb") as f:
                f.seek(offset)
                raw = f.read()
                new_offset = f.tell()
        except OSError:
            return offset, inspect_log_chunk(""), 0
        if not raw:
            return offset, inspect_log_chunk(""), 0
        text = raw.decode("utf-8", errors="replace")
        line_count = len([ln for ln in text.splitlines() if ln.strip()])
        return new_offset, inspect_log_chunk(text), line_count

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
        stagger_secs: float = 4.0,
        max_concurrent_per_provider: int = 2,
        max_retries: int = 3,
        base_cooldown_secs: float = 30.0,
        rate_limit_grace_secs: float = 15.0,
        rate_limit_abort_hits: int = 3,
        auto_fallback: bool = True,
        fallback_after_attempt: int = 2,
        fallback_models: list[str] | None = None,
    ) -> dict[str, Any]:
        raw_repo = (repo_dir or "").strip()
        if not raw_repo:
            raise HTTPException(status_code=400, detail="repo_dir is required")
        resolved = Path(raw_repo).resolve()
        if not resolved.is_dir():
            raise HTTPException(
                status_code=400, detail=f"Repository directory does not exist: {repo_dir}"
            )
        self.active_repo_dir = str(resolved).replace("\\", "/")
        if store is not None and hasattr(store, "ensure_backend"):
            store.ensure_backend(self)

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
        if stagger_secs < 0.0 or stagger_secs > 60.0:
            raise HTTPException(
                status_code=400, detail="stagger_secs must be between 0 and 60"
            )
        if max_concurrent_per_provider < 1 or max_concurrent_per_provider > 8:
            raise HTTPException(
                status_code=400,
                detail="max_concurrent_per_provider must be between 1 and 8",
            )
        if max_retries < 0 or max_retries > 10:
            raise HTTPException(
                status_code=400, detail="max_retries must be between 0 and 10"
            )
        if base_cooldown_secs < 0.5 or base_cooldown_secs > 300.0:
            raise HTTPException(
                status_code=400, detail="base_cooldown_secs must be between 0.5 and 300"
            )
        if rate_limit_grace_secs < 0.5 or rate_limit_grace_secs > 120.0:
            raise HTTPException(
                status_code=400, detail="rate_limit_grace_secs must be between 0.5 and 120"
            )
        if rate_limit_abort_hits < 1 or rate_limit_abort_hits > 20:
            raise HTTPException(
                status_code=400, detail="rate_limit_abort_hits must be between 1 and 20"
            )
        fallback_after_attempt = max(1, min(10, int(fallback_after_attempt)))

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

        # Reject duplicate IDs within the request or already-active IDs
        seen: set[str] = set()
        for spec in slot_specs:
            aid = spec["agent_id"]
            if aid in seen:
                raise HTTPException(status_code=400, detail=f"Duplicate agent_id: {aid}")
            seen.add(aid)
            existing_proc = self.procs.get(aid)
            existing_status = self.agent_states.get(aid, {}).get("status")
            if (existing_proc is not None and existing_proc.poll() is None) or (
                existing_status in ACTIVE_AGENT_STATUSES
            ):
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

            prev_task = self.monitor_tasks.pop(aid, None)
            if prev_task and not prev_task.done():
                prev_task.cancel()
            prev_cancel = self._cancel_events.get(aid)
            if prev_cancel:
                prev_cancel.set()
            self._close_log_handle(self._log_handles.pop(aid, None))

            try:
                log_path.write_text(
                    f"[MESI ORCHESTRATOR] Queued {aid} (model={slot_model})\n",
                    encoding="utf-8",
                )
            except OSError as exc:
                errors.append(f"{aid}: {exc}")
                continue

            now = time.time()
            run_uid = uuid.uuid4().hex[:8]
            session_title = f"mesi:{aid}:{run_uid}"
            cancel_event = asyncio.Event()
            self._cancel_events[aid] = cancel_event
            self.log_file_paths[aid] = str(log_path)
            self.agent_states[aid] = {
                "id": aid,
                "pid": None,
                "status": "queued",
                "rc": None,
                "model": slot_model,
                "primary_model": slot_model,
                "provider": extract_provider(slot_model),
                "role": spec["role"] or "autonomous",
                "prompt": spec["prompt"],
                "repo_dir": str(resolved).replace("\\", "/"),
                "started_at": now,
                "attempt_started_at": None,
                "ended_at": None,
                "elapsed_s": 0.0,
                "timeout_secs": timeout_secs,
                "log_file": str(log_path),
                "retry_attempt": 0,
                "max_retries": max_retries,
                "rate_limited": False,
                "rate_limit_hits": 0,
                "cooldown_until": None,
                "cooldown_secs": 0.0,
                "wait_reason": "stagger_queue",
                "last_error": "",
                "session_id": "",
                "session_title": session_title,
            }
            launched.append(aid)

            fallback_chain = self._build_fallback_chain(
                slot_model, fallback_models, auto_fallback
            )
            self.monitor_tasks[aid] = asyncio.create_task(
                self._agent_lifecycle(
                    agent_id=aid,
                    exe=exe,
                    repo_path=resolved,
                    initial_prompt=prompt,
                    log_path=log_path,
                    timeout_secs=timeout_secs,
                    stagger_secs=stagger_secs,
                    max_concurrent_per_provider=max_concurrent_per_provider,
                    max_retries=max_retries,
                    base_cooldown_secs=base_cooldown_secs,
                    rate_limit_grace_secs=rate_limit_grace_secs,
                    rate_limit_abort_hits=rate_limit_abort_hits,
                    fallback_chain=fallback_chain,
                    fallback_after_attempt=fallback_after_attempt,
                    cancel_event=cancel_event,
                    store=store,
                )
            )

        # Yield briefly so unthrottled agents enter "running" right away
        await asyncio.sleep(0.05)

        return {
            "launched": launched,
            "errors": errors,
            "watcher": self.get_watcher_info(),
            "agents": self.list_agents(),
            "policy": {
                "stagger_secs": stagger_secs,
                "max_concurrent_per_provider": max_concurrent_per_provider,
                "max_retries": max_retries,
                "base_cooldown_secs": base_cooldown_secs,
                "auto_fallback": auto_fallback,
                "fallback_after_attempt": fallback_after_attempt,
            },
        }

    def _spawn_attempt_process(
        self,
        agent_id: str,
        exe: str,
        repo_path: Path,
        active_model: str,
        prompt: str,
        log_path: Path,
        attempt: int,
        session_id: str,
        session_title: str,
    ) -> subprocess.Popen:
        env = os.environ.copy()
        env.pop("VIRTUAL_ENV", None)
        env["MESI_AGENT_ID"] = agent_id
        env["MESI_REPO_ROOT"] = str(repo_path.resolve()).replace("\\", "/")

        mode = "a" if attempt > 0 else "w"
        log_f = open(log_path, mode, encoding="utf-8", errors="replace")
        if attempt > 0:
            ses_note = session_id or "fresh"
            log_f.write(
                f"\n\n===== [MESI ORCHESTRATOR] RETRY ATTEMPT {attempt} "
                f"(model={active_model}, session={ses_note}) =====\n"
            )
            log_f.flush()

        cmd = self._build_agent_command(
            exe=exe,
            model=active_model,
            prompt=prompt,
            session_id=session_id,
            session_title=session_title,
        )
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=str(repo_path),
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=log_f,
                stderr=subprocess.STDOUT,
            )
        except Exception:
            self._close_log_handle(log_f)
            raise
        self._log_handles[agent_id] = log_f
        self.procs[agent_id] = proc
        return proc

    async def _monitor_single_attempt(
        self,
        agent_id: str,
        exe: str,
        repo_path: Path,
        log_path: Path,
        initial_log_offset: int,
        timeout_secs: int,
        can_retry: bool,
        rate_limit_grace_secs: float,
        rate_limit_abort_hits: int,
        active_provider: str,
        base_cooldown_secs: float,
        cancel_event: asyncio.Event,
        store: Any | None,
    ) -> dict[str, Any]:
        """Watch one subprocess attempt until exit, preemption, cancellation, or timeout."""
        proc = self.procs.get(agent_id)
        if proc is None:
            return {"outcome": "spawn_error", "rc": -1, "next_offset": initial_log_offset}

        state = self.agent_states.get(agent_id, {})
        attempt_started = time.time()
        last_progress_at = attempt_started
        log_offset = initial_log_offset
        attempt_429_hits = 0
        attempt_transient_hits = 0
        fatal_errors: list[str] = []
        last_error = ""
        retry_after_s: float | None = None
        first_429_at: float | None = None
        max_attempt_num = 0
        rate_event_emitted = False
        poll_interval = 0.12 if timeout_secs < 25 else 0.4

        def _absorb_tail() -> None:
            nonlocal log_offset, attempt_429_hits, attempt_transient_hits
            nonlocal last_error, retry_after_s, first_429_at, max_attempt_num
            nonlocal last_progress_at

            new_offset, info, line_count = self._scan_log_tail(log_path, log_offset)
            if new_offset <= log_offset:
                return
            log_offset = new_offset
            now_inner = time.time()

            if info["session_id"] and state and not state.get("session_id"):
                state["session_id"] = info["session_id"]
            if info["fatal_errors"]:
                fatal_errors.extend(info["fatal_errors"])
                last_error = info["last_error"]
            if info["rate_limit_hits"] > 0:
                attempt_429_hits += info["rate_limit_hits"]
                if first_429_at is None:
                    first_429_at = now_inner
                last_error = info["last_error"]
                if state:
                    state["rate_limited"] = True
                    state["rate_limit_hits"] = int(state.get("rate_limit_hits") or 0) + int(
                        info["rate_limit_hits"]
                    )
                    state["last_error"] = last_error[:240]
            if info["transient_hits"] > 0:
                attempt_transient_hits += info["transient_hits"]
                last_error = info["last_error"]
                if state and last_error:
                    state["last_error"] = last_error[:240]
            if info["last_attempt_num"] > max_attempt_num:
                max_attempt_num = info["last_attempt_num"]
            if info["retry_after_s"] is not None:
                retry_after_s = (
                    max(retry_after_s, info["retry_after_s"])
                    if retry_after_s is not None
                    else info["retry_after_s"]
                )

            non_retry_lines = line_count - info["rate_limit_hits"] - info["transient_hits"]
            if non_retry_lines > 0:
                last_progress_at = now_inner

        while True:
            if await self._interruptible_sleep(cancel_event, poll_interval):
                return {"outcome": "cancelled", "rc": -1, "next_offset": log_offset}

            _absorb_tail()
            now = time.time()
            attempt_elapsed = max(0.0, now - attempt_started)

            if attempt_429_hits > 0 and not rate_event_emitted:
                rate_event_emitted = True
                await self.governor.note_pressure(
                    active_provider,
                    min(base_cooldown_secs, 8.0),
                    last_error or "HTTP 429 detected in agent log",
                )
                await self._emit_bus_event(
                    store,
                    "AGENT_RATE_LIMITED",
                    {
                        "agent_id": agent_id,
                        "provider": active_provider,
                        "model": state.get("model", ""),
                        "hits": attempt_429_hits,
                        "retry_after_s": retry_after_s,
                        "reason": last_error[:180],
                    },
                )

            rc = proc.poll()
            if rc is not None:
                _absorb_tail()
                self._close_log_handle(self._log_handles.pop(agent_id, None))
                if not state.get("session_id"):
                    sid = await self._discover_session_id(
                        exe, repo_path, state.get("session_title", "")
                    )
                    if sid:
                        state["session_id"] = sid
                await self.governor.release_slot(
                    agent_id, active_provider, had_rate_limit=(attempt_429_hits > 0)
                )
                return {
                    "outcome": "exited",
                    "rc": rc,
                    "next_offset": log_offset,
                    "rate_limit_hits": attempt_429_hits,
                    "transient_hits": attempt_transient_hits,
                    "fatal_errors": fatal_errors,
                    "last_error": last_error,
                    "retry_after_s": retry_after_s,
                }

            # Early preemption when provider keeps spinning on HTTP 429 retries
            if can_retry and attempt_429_hits > 0 and first_429_at is not None:
                since_429 = now - first_429_at
                since_progress = now - last_progress_at
                persistent_hits = (
                    attempt_429_hits >= rate_limit_abort_hits
                    and since_429 >= rate_limit_grace_secs
                    and since_progress >= rate_limit_grace_secs
                )
                sdk_exhausting = (
                    max_attempt_num >= 4
                    and since_429 >= min(rate_limit_grace_secs, 8.0)
                )
                if persistent_hits or sdk_exhausting:
                    if not state.get("session_id"):
                        sid = await self._discover_session_id(
                            exe, repo_path, state.get("session_title", "")
                        )
                        if sid:
                            state["session_id"] = sid
                    self._kill_process_tree(proc)
                    self._close_log_handle(self._log_handles.pop(agent_id, None))
                    _absorb_tail()
                    await self.governor.release_slot(
                        agent_id, active_provider, had_rate_limit=True
                    )
                    await self._release_agent_leases(store, agent_id)
                    return {
                        "outcome": "rate_limit_abort",
                        "rc": -1,
                        "next_offset": log_offset,
                        "rate_limit_hits": attempt_429_hits,
                        "transient_hits": attempt_transient_hits,
                        "fatal_errors": fatal_errors,
                        "last_error": last_error,
                        "retry_after_s": retry_after_s,
                    }

            if attempt_elapsed >= timeout_secs:
                if not state.get("session_id"):
                    sid = await self._discover_session_id(
                        exe, repo_path, state.get("session_title", "")
                    )
                    if sid:
                        state["session_id"] = sid
                self._kill_process_tree(proc)
                self._close_log_handle(self._log_handles.pop(agent_id, None))
                _absorb_tail()
                await self.governor.release_slot(
                    agent_id, active_provider, had_rate_limit=(attempt_429_hits > 0)
                )
                await self._release_agent_leases(store, agent_id)
                return {
                    "outcome": "timeout",
                    "rc": -1,
                    "next_offset": log_offset,
                    "rate_limit_hits": attempt_429_hits,
                    "transient_hits": attempt_transient_hits,
                    "fatal_errors": fatal_errors,
                    "last_error": last_error,
                    "retry_after_s": retry_after_s,
                }

    async def _agent_lifecycle(
        self,
        agent_id: str,
        exe: str,
        repo_path: Path,
        initial_prompt: str,
        log_path: Path,
        timeout_secs: int,
        stagger_secs: float,
        max_concurrent_per_provider: int,
        max_retries: int,
        base_cooldown_secs: float,
        rate_limit_grace_secs: float,
        rate_limit_abort_hits: int,
        fallback_chain: list[str],
        fallback_after_attempt: int,
        cancel_event: asyncio.Event,
        store: Any | None,
    ) -> None:
        state = self.agent_states.get(agent_id)
        if state is None:
            return

        active_model = fallback_chain[0]
        active_provider = extract_provider(active_model)
        log_offset = 0
        queued_event_sent = False

        try:
            for attempt in range(max_retries + 1):
                if cancel_event.is_set():
                    break

                # Phase 1: Wait for provider concurrency cap, stagger pacing, & cooldown gate
                while True:
                    if cancel_event.is_set():
                        return
                    acquired, wait_until, reason = await self.governor.try_acquire_slot(
                        agent_id=agent_id,
                        provider=active_provider,
                        max_concurrent=max_concurrent_per_provider,
                        stagger_secs=stagger_secs,
                    )
                    if acquired:
                        break
                    is_cd = reason.startswith("provider_cooldown")
                    state["status"] = "cooling_down" if is_cd else "queued"
                    state["wait_reason"] = reason
                    state["cooldown_until"] = wait_until if is_cd else None
                    if not queued_event_sent:
                        queued_event_sent = True
                        await self._emit_bus_event(
                            store,
                            "AGENT_QUEUED",
                            {
                                "agent_id": agent_id,
                                "provider": active_provider,
                                "model": active_model,
                                "reason": reason,
                            },
                        )
                    delay = min(0.35, max(0.05, wait_until - time.time()))
                    if await self._interruptible_sleep(cancel_event, delay):
                        return

                # Phase 2: Spawn & monitor subprocess attempt
                if attempt > 0:
                    ses_id = state.get("session_id", "")
                    if ses_id:
                        attempt_prompt = (
                            f"Rate limit cooldown cleared (attempt {attempt + 1}). "
                            "Resume your unfinished MESI-Bus task from where you left off. "
                            "Inspect any [BUS_DELTA] updates before claiming leases and finishing."
                        )
                    else:
                        attempt_prompt = (
                            f"{initial_prompt}\n\n"
                            f"[CONTINUATION NOTE — Retry {attempt}/{max_retries} after rate limit cooldown]: "
                            "Check [COLD_START_REGISTER_DUMP] and [BUS_DELTA] first to avoid repeating work already completed by peers."
                        )
                else:
                    attempt_prompt = initial_prompt

                state["status"] = "running"
                state["wait_reason"] = ""
                state["cooldown_until"] = None
                state["rate_limited"] = False
                state["model"] = active_model
                state["provider"] = active_provider
                state["retry_attempt"] = attempt
                state["attempt_started_at"] = time.time()

                try:
                    proc = self._spawn_attempt_process(
                        agent_id=agent_id,
                        exe=exe,
                        repo_path=repo_path,
                        active_model=active_model,
                        prompt=attempt_prompt,
                        log_path=log_path,
                        attempt=attempt,
                        session_id=state.get("session_id", ""),
                        session_title=state.get("session_title", ""),
                    )
                except OSError as exc:
                    await self.governor.release_slot(
                        agent_id, active_provider, had_rate_limit=False
                    )
                    state["status"] = "failed"
                    state["rc"] = -1
                    state["last_error"] = str(exc)
                    state["ended_at"] = time.time()
                    state["elapsed_s"] = round(
                        max(0.0, time.time() - float(state.get("started_at") or time.time())),
                        1,
                    )
                    return

                state["pid"] = proc.pid
                self.logger.info(
                    "Started agent %s attempt=%d (pid=%s model=%s ses=%s)",
                    agent_id,
                    attempt,
                    proc.pid,
                    active_model,
                    state.get("session_id") or "-",
                )
                if attempt == 0:
                    await self._emit_bus_event(
                        store,
                        "AGENT_STARTED",
                        {
                            "agent_id": agent_id,
                            "pid": proc.pid,
                            "model": active_model,
                            "role": state.get("role", "autonomous"),
                            "repo_dir": state.get("repo_dir", ""),
                        },
                    )

                res = await self._monitor_single_attempt(
                    agent_id=agent_id,
                    exe=exe,
                    repo_path=repo_path,
                    log_path=log_path,
                    initial_log_offset=log_offset,
                    timeout_secs=timeout_secs,
                    can_retry=(attempt < max_retries),
                    rate_limit_grace_secs=rate_limit_grace_secs,
                    rate_limit_abort_hits=rate_limit_abort_hits,
                    active_provider=active_provider,
                    base_cooldown_secs=base_cooldown_secs,
                    cancel_event=cancel_event,
                    store=store,
                )
                log_offset = int(res.get("next_offset") or log_offset)
                outcome = res.get("outcome")
                now = time.time()
                total_elapsed = round(
                    max(0.0, now - float(state.get("started_at") or now)), 1
                )

                if outcome == "cancelled" or cancel_event.is_set():
                    await self.governor.release_slot(
                        agent_id, active_provider, had_rate_limit=False
                    )
                    return

                if outcome == "exited" and res.get("rc") == 0:
                    state["status"] = "completed"
                    state["rc"] = 0
                    state["rate_limited"] = False
                    state["wait_reason"] = ""
                    state["cooldown_until"] = None
                    state["ended_at"] = now
                    state["elapsed_s"] = total_elapsed
                    await self._emit_bus_event(
                        store,
                        "AGENT_EXITED",
                        {
                            "agent_id": agent_id,
                            "rc": 0,
                            "status": "completed",
                            "elapsed_s": total_elapsed,
                            "retries_used": attempt,
                            "model": active_model,
                        },
                    )
                    return

                rl_hits = int(res.get("rate_limit_hits") or 0)
                tr_hits = int(res.get("transient_hits") or 0)
                fatal_errs = res.get("fatal_errors") or []
                is_retryable = (
                    outcome == "rate_limit_abort"
                    or (rl_hits > 0 or tr_hits > 0)
                ) and not (fatal_errs and rl_hits == 0)

                if not is_retryable or attempt >= max_retries:
                    final_status = "timed_out" if outcome == "timeout" else "failed"
                    state["status"] = final_status
                    state["rc"] = res.get("rc", -1)
                    state["ended_at"] = now
                    state["elapsed_s"] = total_elapsed
                    state["wait_reason"] = (
                        "rate_limit_retries_exhausted"
                        if is_retryable
                        else state.get("last_error", "")
                    )
                    ev_type = (
                        "AGENT_TIMEOUT" if final_status == "timed_out" else "AGENT_EXITED"
                    )
                    await self._emit_bus_event(
                        store,
                        ev_type,
                        {
                            "agent_id": agent_id,
                            "rc": state["rc"],
                            "status": final_status,
                            "elapsed_s": total_elapsed,
                            "retries_used": attempt,
                            "rate_limit_hits": state.get("rate_limit_hits", 0),
                        },
                    )
                    return

                # Phase 3: Compute backoff cooldown, trip shared circuit breaker, & optionally rotate model
                prov_snap = self.governor.snapshot().get(active_provider, {})
                consec = int(prov_snap.get("consecutive_429") or 0)
                cooldown_s = compute_backoff_seconds(
                    retry_attempt=attempt + 1,
                    base_cooldown_secs=base_cooldown_secs,
                    consecutive_provider_429=consec,
                    retry_after_s=res.get("retry_after_s"),
                )
                reason_str = (
                    res.get("last_error")
                    or ("429 timeout preemption" if outcome == "timeout" else "HTTP 429")
                )
                await self.governor.report_rate_limit(
                    active_provider, agent_id, cooldown_s, reason_str
                )

                next_model = active_model
                switched_provider = False
                if len(fallback_chain) > 1 and (attempt + 1) >= fallback_after_attempt:
                    try:
                        cur_idx = fallback_chain.index(active_model)
                    except ValueError:
                        cur_idx = 0
                    next_idx = (cur_idx + 1) % len(fallback_chain)
                    if fallback_chain[next_idx] != active_model:
                        next_model = fallback_chain[next_idx]
                        switched_provider = extract_provider(next_model) != active_provider

                # Failover to a different healthy provider needs only a brief transition pause
                if switched_provider:
                    wait_s = min(2.0, cooldown_s)
                    wait_reason = f"fallback_failover ({extract_provider(next_model)})"
                else:
                    wait_s = cooldown_s
                    wait_reason = f"rate_limit_backoff (retry {attempt + 1}/{max_retries})"

                cd_until = time.time() + wait_s
                state["status"] = "cooling_down"
                state["rate_limited"] = True
                state["cooldown_until"] = cd_until
                state["cooldown_secs"] = round(wait_s, 1)
                state["wait_reason"] = wait_reason

                safe_reason = reason_str[:120].replace("\r", " ").replace("\n", " ")
                try:
                    with open(log_path, "a", encoding="utf-8", errors="replace") as lf:
                        lf.write(
                            f"\n[MESI ORCHESTRATOR] Rate limit detected ({safe_reason}). "
                            f"Entering cooldown for {wait_s:.1f}s before retry {attempt + 1}/{max_retries} "
                            f"(next_model={next_model})...\n"
                        )
                    log_offset = log_path.stat().st_size
                except OSError:
                    pass

                await self._emit_bus_event(
                    store,
                    "AGENT_COOLDOWN",
                    {
                        "agent_id": agent_id,
                        "provider": active_provider,
                        "cooldown_secs": round(wait_s, 1),
                        "retry_attempt": attempt + 1,
                        "max_retries": max_retries,
                        "next_model": next_model,
                        "session_id": state.get("session_id", ""),
                        "reason": reason_str[:160],
                    },
                )

                if await self._interruptible_sleep(cancel_event, wait_s):
                    return

                active_model = next_model
                active_provider = extract_provider(active_model)
                state["status"] = "retrying"
                state["cooldown_until"] = None
                state["wait_reason"] = "reacquiring_slot"
                await self._emit_bus_event(
                    store,
                    "AGENT_RETRYING",
                    {
                        "agent_id": agent_id,
                        "retry_attempt": attempt + 1,
                        "max_retries": max_retries,
                        "model": active_model,
                        "provider": active_provider,
                        "session_id": state.get("session_id", ""),
                    },
                )
        except asyncio.CancelledError:
            await self.governor.release_slot(agent_id, active_provider, had_rate_limit=False)
            return
        finally:
            if self.monitor_tasks.get(agent_id) is asyncio.current_task():
                self.monitor_tasks.pop(agent_id, None)

    async def _release_agent_leases(self, store: Any, agent_id: str) -> None:
        if store is None:
            return
        patterns: list[str] = []
        if hasattr(store, "active_key_prefix"):
            patterns.append(f"{store.active_key_prefix(self)}:lease:*")
        elif hasattr(store, "pattern"):
            patterns.append(store.pattern("lease"))
        patterns.append("mesi:lease:*")
        seen_keys: set[str] = set()
        for pat in dict.fromkeys(patterns):
            for key in await store.redis.keys(pat):
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                if await store.redis.get(key) == agent_id:
                    await store.redis.delete(key)

    async def stop_agent(
        self, agent_id: str, store: Any | None = None
    ) -> dict[str, Any]:
        if not AGENT_ID_RE.match(agent_id):
            raise HTTPException(status_code=400, detail=f"Invalid agent_id: {agent_id}")
        if agent_id not in self.agent_states and agent_id not in self.procs:
            raise HTTPException(status_code=404, detail=f"Unknown agent: {agent_id}")

        cancel_ev = self._cancel_events.get(agent_id)
        if cancel_ev is not None:
            cancel_ev.set()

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
            provider = state.get("provider") or extract_provider(state.get("model", ""))
            await self.governor.release_slot(agent_id, provider, had_rate_limit=False)
            started = state.get("started_at") or now
            state["status"] = "killed"
            state["cooldown_until"] = None
            state["wait_reason"] = ""
            state["rate_limited"] = False
            state["ended_at"] = now
            state["elapsed_s"] = round(max(0.0, now - float(started)), 1)
            state["rc"] = proc.returncode if proc else None

        await self._release_agent_leases(store, agent_id)
        await self._emit_bus_event(store, "AGENT_KILLED", {"agent_id": agent_id})

        return {"status": "killed", "agent_id": agent_id}

    async def stop_all(self, store: Any | None = None) -> dict[str, Any]:
        stopped: list[str] = []
        for aid, state in list(self.agent_states.items()):
            proc = self.procs.get(aid)
            if state.get("status") in ACTIVE_AGENT_STATUSES or (
                proc is not None and proc.poll() is None
            ):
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
            status = state.get("status", "idle")
            if status in ACTIVE_AGENT_STATUSES:
                elapsed = round(max(0.0, now - float(state.get("started_at") or now)), 1)
            else:
                elapsed = state.get("elapsed_s") or 0.0
            cd_until = state.get("cooldown_until")
            cd_rem = (
                round(max(0.0, float(cd_until) - now), 1)
                if cd_until is not None
                else 0.0
            )
            items.append(
                {
                    "id": aid,
                    "pid": state.get("pid"),
                    "status": status,
                    "rc": state.get("rc"),
                    "model": state.get("model", ""),
                    "primary_model": state.get("primary_model", state.get("model", "")),
                    "provider": state.get("provider", ""),
                    "role": state.get("role", ""),
                    "prompt": state.get("prompt", ""),
                    "repo_dir": state.get("repo_dir", ""),
                    "started_at": state.get("started_at"),
                    "attempt_started_at": state.get("attempt_started_at"),
                    "ended_at": state.get("ended_at"),
                    "elapsed_s": elapsed,
                    "timeout_secs": state.get("timeout_secs", 300),
                    "log_file": state.get("log_file", ""),
                    "retry_attempt": state.get("retry_attempt", 0),
                    "max_retries": state.get("max_retries", 0),
                    "rate_limited": bool(state.get("rate_limited", False)),
                    "rate_limit_hits": int(state.get("rate_limit_hits") or 0),
                    "cooldown_until": cd_until,
                    "cooldown_remaining_s": cd_rem,
                    "wait_reason": state.get("wait_reason", ""),
                    "last_error": state.get("last_error", ""),
                    "session_id": state.get("session_id", ""),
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
        self.active_repo_dir = str(resolved).replace("\\", "/")

        if self._watcher_proc is not None and self._watcher_proc.poll() is None:
            self._kill_process_tree(self._watcher_proc)
            self._watcher_proc = None
        self._close_log_handle(self._watcher_log_handle)
        self._watcher_log_handle = None

        env = os.environ.copy()
        env.pop("VIRTUAL_ENV", None)
        watcher_log = _get_log_dir() / "watcher.log"
        log_fh = open(watcher_log, "a", encoding="utf-8", errors="replace")
        try:
            proc = subprocess.Popen(
                [sys.executable, "-m", "mesi_mcp.watcher", str(resolved)],
                cwd=str(self.repo_root),
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=log_fh,
            )
        except Exception:
            self._close_log_handle(log_fh)
            raise
        self._watcher_log_handle = log_fh
        self._watcher_proc = proc
        self.watcher_info = {
            "status": "running",
            "pid": proc.pid,
            "repo_dir": str(resolved).replace("\\", "/"),
            "managed": True,
            "log_file": str(watcher_log),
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
            if hasattr(store, "active_key_prefix"):
                pfx = store.active_key_prefix(self)
                patterns = [
                    f"{pfx}:cursor:*",
                    f"{pfx}:readers:*",
                    f"{pfx}:lease:*",
                    f"{pfx}:invalid:*",
                    f"{pfx}:pause:*",
                ]
                skeys = [store.active_stream_key(self), "stream:bus:events"]
            else:
                patterns = [
                    store.pattern("cursor"),
                    store.pattern("readers"),
                    store.pattern("lease"),
                    store.pattern("invalid"),
                    store.pattern("pause"),
                ]
                skeys = [store.stream_key, "stream:bus:events"]
            patterns.extend(
                ["mesi:cursor:*", "mesi:readers:*", "mesi:lease:*", "mesi:invalid:*", "mesi:pause:*"]
            )
            if not keep_symbols:
                if hasattr(store, "active_key_prefix"):
                    patterns.append(f"{store.active_key_prefix(self)}:sym:*")
                else:
                    patterns.append(store.pattern("sym"))
                patterns.append("mesi:sym:*")
            for pat in patterns:
                keys = await store.redis.keys(pat)
                if keys:
                    await store.redis.delete(*keys)
            await store.redis.delete(*set(skeys))

            sql_target = (
                store.active_sqlite_path(orchestrator=self)
                if hasattr(store, "active_sqlite_path")
                else store.sqlite_path
            )
            db_path = Path(sql_target)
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
                    for tbl in ("wal_facts", "tombstones", "tombstones_fts", "execution_capsules", "telemetry_counters"):
                        if tbl in tables:
                            conn.execute(f"DELETE FROM {tbl}")
                    if not keep_symbols:
                        for tbl in ("graph_nodes", "graph_nodes_fts", "graph_edges", "graph_file_meta"):
                            if tbl in tables:
                                conn.execute(f"DELETE FROM {tbl}")
                    conn.commit()
                finally:
                    conn.close()

        await self.governor.reset()
        if clear_roster:
            for aid, state in list(self.agent_states.items()):
                if state.get("status") not in ACTIVE_AGENT_STATUSES:
                    self.agent_states.pop(aid, None)
                    self.procs.pop(aid, None)
                    self._cancel_events.pop(aid, None)

        return {
            "status": "reset",
            "keep_symbols": keep_symbols,
            "clear_roster": clear_roster,
        }

    # ------------------------------------------------------------------
    # Shutdown
    # ------------------------------------------------------------------
    async def shutdown(self) -> None:
        for ev in self._cancel_events.values():
            ev.set()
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
        self._close_log_handle(self._watcher_log_handle)
        self._watcher_log_handle = None
