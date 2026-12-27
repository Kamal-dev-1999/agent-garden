"""Unit and integration tests for rate-limit governance, cooldown/retry, and recovery."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import textwrap
import time
from typing import Any

import pytest
import pytest_asyncio

from fastapi import HTTPException

from mesi_mcp.dashboard_server import _state_signature, create_app
from mesi_mcp.orchestrator import (
    AgentOrchestrator,
    ProviderRateGovernor,
    compute_backoff_seconds,
    extract_provider,
    inspect_log_chunk,
    parse_retry_after_seconds,
)
from mesi_mcp.store import BusStore


@pytest_asyncio.fixture
async def bus_store():
    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    s = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=db_path)
    await s.connect()
    yield s
    await s.close()
    for ext in ("", "-shm", "-wal"):
        try:
            Path(db_path + ext).unlink(missing_ok=True)
        except OSError:
            pass


def _write_mock_cli(tmp_path: Path, body: str) -> Path:
    script = tmp_path / "mock_opencode_cli.py"
    script.write_text(textwrap.dedent(body), encoding="utf-8")
    return script


async def _wait_until(predicate, timeout_s: float = 12.0, interval_s: float = 0.1) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval_s)
    return predicate()


# ---------------------------------------------------------------------------
# Pure Parsing & Backoff Unit Tests
# ---------------------------------------------------------------------------


def test_extract_provider_and_retry_after() -> None:
    assert extract_provider("nvidia/nvidia/nemotron-3.5-lightning-30b-a3b") == "nvidia"
    assert extract_provider("opencode/nemotron-3.5-lightning-free") == "opencode"
    assert extract_provider("") == "default"
    assert extract_provider("standalone-model") == "default"

    assert parse_retry_after_seconds("Retry-After: 45") == 45.0
    assert parse_retry_after_seconds("rate limit hit; retry in 12.5s please") == 12.5
    assert parse_retry_after_seconds("retry_after=2500ms") == 2.5
    assert parse_retry_after_seconds("reset in 2 minutes") == 120.0
    assert parse_retry_after_seconds("normal text without delay") is None


def test_inspect_log_chunk_classification() -> None:
    ansi_429 = (
        "\x1b[93m\x1b[1m! \x1b[0mretrying (attempt 3): Provider request failed "
        'with HTTP 429: {"status":429,"title":"Too Many Requests"}\n'
        '{"sessionID":"ses_d49ec5df9ffe2jlmFQUkXSoPWB"}\n'
    )
    info = inspect_log_chunk(ansi_429)
    assert info["rate_limit_hits"] == 1
    assert info["transient_hits"] == 0
    assert info["fatal_errors"] == []
    assert info["last_attempt_num"] == 3
    assert info["session_id"] == "ses_d49ec5df9ffe2jlmFQUkXSoPWB"

    # Normal code output discussing HTTP 429 handlers must NOT false-trigger
    benign = (
        "Reading src/rateLimiter.ts\n"
        "export function isThrottle(code: number) { return code === 429; }\n"
        "mesi-bus_read_text_file succeeded\n"
    )
    benign_info = inspect_log_chunk(benign)
    assert benign_info["rate_limit_hits"] == 0
    assert benign_info["transient_hits"] == 0
    assert benign_info["fatal_errors"] == []

    # Auth / fatal configuration errors are classified non-retryable
    fatal = "Error: Provider request failed with HTTP 401: Invalid API key\n"
    fatal_info = inspect_log_chunk(fatal)
    assert fatal_info["rate_limit_hits"] == 0
    assert len(fatal_info["fatal_errors"]) == 1


def test_compute_backoff_seconds_bounds() -> None:
    d1 = compute_backoff_seconds(
        retry_attempt=1, base_cooldown_secs=10.0, consecutive_provider_429=0, jitter=False
    )
    d2 = compute_backoff_seconds(
        retry_attempt=2, base_cooldown_secs=10.0, consecutive_provider_429=2, jitter=False
    )
    d_ra = compute_backoff_seconds(
        retry_attempt=1,
        base_cooldown_secs=10.0,
        retry_after_s=75.0,
        max_cooldown_secs=240.0,
        jitter=False,
    )
    d_cap = compute_backoff_seconds(
        retry_attempt=6,
        base_cooldown_secs=60.0,
        consecutive_provider_429=6,
        max_cooldown_secs=240.0,
        jitter=False,
    )
    assert d1 == 10.0
    assert d2 == 40.0
    assert d_ra == 75.0
    assert d_cap == 240.0


# ---------------------------------------------------------------------------
# ProviderRateGovernor Async Concurrency & Circuit Breaker Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_governor_concurrency_stagger_and_circuit_breaker() -> None:
    gov = ProviderRateGovernor()

    # Slot 1 acquires immediately on nvidia
    ok1, _, _ = await gov.try_acquire_slot("a1", "nvidia", max_concurrent=1, stagger_secs=0.5)
    assert ok1 is True

    # Peer a2 on same provider is blocked by concurrency cap (1/1)
    ok2, _, r2 = await gov.try_acquire_slot("a2", "nvidia", max_concurrent=1, stagger_secs=0.0)
    assert ok2 is False
    assert r2.startswith("provider_slot:")

    # Different provider (opencode) stays unblocked
    ok_other, _, _ = await gov.try_acquire_slot("a3", "opencode", max_concurrent=1, stagger_secs=0.5)
    assert ok_other is True
    await gov.release_slot("a3", "opencode")

    # Release a1, still within 0.5s stagger window -> stagger_pacing blocks a2 momentarily
    await gov.release_slot("a1", "nvidia")
    ok2_stagger, _, r2_stag = await gov.try_acquire_slot(
        "a2", "nvidia", max_concurrent=2, stagger_secs=0.5
    )
    assert ok2_stagger is False
    assert r2_stag == "stagger_pacing:nvidia"

    # Tripping circuit breaker gates all peers on nvidia
    until, consec = await gov.report_rate_limit("nvidia", "a1", cooldown_secs=1.0, reason="429")
    assert consec == 1
    assert until > time.time()
    ok2_cd, _, r2_cd = await gov.try_acquire_slot(
        "a2", "nvidia", max_concurrent=2, stagger_secs=0.0
    )
    assert ok2_cd is False
    assert r2_cd == "provider_cooldown:nvidia"


# ---------------------------------------------------------------------------
# End-to-End Subprocess Recovery, Session Resume, Fallback & Cancellation
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_agent_preempts_429_cools_down_and_resumes_session(
    tmp_path: Path, bus_store: BusStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    log_dir = tmp_path / "logs"
    monkeypatch.setenv("MESI_LOG_DIR", str(log_dir))

    shim = _write_mock_cli(
        tmp_path,
        """
        import sys, time
        args = sys.argv[1:]
        if "--session" in args:
            idx = args.index("--session")
            sid = args[idx + 1]
            print(f"Resumed session {sid} cleanly", flush=True)
            sys.exit(0)
        print('{"sessionID":"ses_mockabc123456"}', flush=True)
        for attempt in range(2, 6):
            print(
                f'\\x1b[93m! retrying (attempt {attempt}): Provider request failed with HTTP 429: '
                '{"status":429,"title":"Too Many Requests"}\\x1b[0m',
                flush=True,
            )
            time.sleep(0.15)
        time.sleep(10)
        sys.exit(1)
        """,
    )

    orch = AgentOrchestrator(repo_root=repo)
    monkeypatch.setattr(orch, "_discover_opencode_exe", lambda: sys.executable)
    monkeypatch.setattr(
        AgentOrchestrator,
        "_build_agent_command",
        staticmethod(
            lambda exe, model, prompt, session_id="", session_title="": [
                exe,
                str(shim),
                "--model",
                model,
                *(["--session", session_id] if session_id else ["--title", session_title]),
                prompt,
            ]
        ),
    )

    try:
        # Hold a lease for this agent so we also verify preemption releases stale leases
        await bus_store.redis.set("mesi:lease:billing.py:charge", "rl-agent-1", px=30000)

        res = await orch.launch_fleet(
            repo_dir=str(repo),
            count=1,
            model="nvidia/test-model",
            timeout_secs=20,
            auto_setup_config=False,
            stagger_secs=0.0,
            max_concurrent_per_provider=2,
            max_retries=2,
            base_cooldown_secs=0.7,
            rate_limit_grace_secs=0.5,
            rate_limit_abort_hits=2,
            auto_fallback=False,
            agents=[{"agent_id": "rl-agent-1", "prompt": "run check"}],
            store=bus_store,
        )
        assert res["launched"] == ["rl-agent-1"]

        done = await _wait_until(
            lambda: orch.agent_states["rl-agent-1"]["status"] == "completed", timeout_s=10.0
        )
        assert done, f"Agent failed to complete: {orch.agent_states['rl-agent-1']}"

        st = orch.agent_states["rl-agent-1"]
        assert st["rc"] == 0
        assert st["retry_attempt"] == 1
        assert st["rate_limit_hits"] >= 2
        assert st["session_id"] == "ses_mockabc123456"
        assert await bus_store.redis.get("mesi:lease:billing.py:charge") is None

        log_text = Path(st["log_file"]).read_text(encoding="utf-8")
        assert "RETRY ATTEMPT 1" in log_text
        assert "Resumed session ses_mockabc123456 cleanly" in log_text

        events = await bus_store.redis.xrange("stream:bus:events", "-", "+")
        rl_types = [
            fields.get("type")
            for _, fields in events
            if json.loads(fields.get("payload", "{}")).get("agent_id") == "rl-agent-1"
        ]
        assert "AGENT_RATE_LIMITED" in rl_types
        assert "AGENT_COOLDOWN" in rl_types
        assert "AGENT_RETRYING" in rl_types
        assert "AGENT_EXITED" in rl_types
    finally:
        await bus_store.redis.delete("mesi:lease:billing.py:charge")
        await orch.shutdown()


@pytest.mark.asyncio
async def test_fleet_stagger_cap_and_model_fallback_rotation(
    tmp_path: Path, bus_store: BusStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("MESI_LOG_DIR", str(tmp_path / "logs"))

    shim = _write_mock_cli(
        tmp_path,
        """
        import sys, time
        args = sys.argv[1:]
        model = args[args.index("--model") + 1]
        if model == "nvidia/primary-model":
            print('Provider request failed with HTTP 429: {"status":429,"title":"Too Many Requests"} retry in 1s', flush=True)
            sys.exit(1)
        print(f"Succeeded on fallback model {model}", flush=True)
        time.sleep(0.05)
        sys.exit(0)
        """,
    )

    orch = AgentOrchestrator(repo_root=repo)
    monkeypatch.setattr(orch, "_discover_opencode_exe", lambda: sys.executable)
    monkeypatch.setattr(
        AgentOrchestrator,
        "_build_agent_command",
        staticmethod(
            lambda exe, model, prompt, session_id="", session_title="": [
                exe,
                str(shim),
                "--model",
                model,
                prompt,
            ]
        ),
    )

    try:
        res = await orch.launch_fleet(
            repo_dir=str(repo),
            count=3,
            model="nvidia/primary-model",
            timeout_secs=20,
            auto_setup_config=False,
            stagger_secs=0.15,
            max_concurrent_per_provider=1,
            max_retries=2,
            base_cooldown_secs=0.6,
            rate_limit_grace_secs=0.5,
            auto_fallback=True,
            fallback_after_attempt=1,
            fallback_models=["nvidia/primary-model", "opencode/backup-free"],
            agents=[
                {"agent_id": "fb-agent-1", "prompt": "t1"},
                {"agent_id": "fb-agent-2", "prompt": "t2"},
                {"agent_id": "fb-agent-3", "prompt": "t3"},
            ],
            store=bus_store,
        )
        assert set(res["launched"]) == {"fb-agent-1", "fb-agent-2", "fb-agent-3"}
        # Initial concurrency cap = 1 on nvidia guarantees at least 2 agents started queued
        statuses = {a["id"]: a["status"] for a in res["agents"]}
        assert sum(1 for v in statuses.values() if v == "queued") >= 1

        done = await _wait_until(
            lambda: all(
                orch.agent_states[aid]["status"] == "completed"
                for aid in ("fb-agent-1", "fb-agent-2", "fb-agent-3")
            ),
            timeout_s=15.0,
        )
        assert done, f"States: { {k: v['status'] for k, v in orch.agent_states.items()} }"
        for aid in ("fb-agent-1", "fb-agent-2", "fb-agent-3"):
            assert orch.agent_states[aid]["model"] == "opencode/backup-free"
            assert orch.agent_states[aid]["retry_attempt"] >= 1
    finally:
        await orch.shutdown()


@pytest.mark.asyncio
async def test_fatal_error_fails_without_retrying_and_stop_cancels_cooldown(
    tmp_path: Path, bus_store: BusStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("MESI_LOG_DIR", str(tmp_path / "logs"))

    shim = _write_mock_cli(
        tmp_path,
        """
        import sys
        args = sys.argv[1:]
        prompt = args[-1]
        if "fatal" in prompt:
            print("Provider request failed with HTTP 401: Invalid API key", flush=True)
            sys.exit(1)
        print('Provider request failed with HTTP 429: {"status":429,"title":"Too Many Requests"}', flush=True)
        sys.exit(1)
        """,
    )

    orch = AgentOrchestrator(repo_root=repo)
    monkeypatch.setattr(orch, "_discover_opencode_exe", lambda: sys.executable)
    monkeypatch.setattr(
        AgentOrchestrator,
        "_build_agent_command",
        staticmethod(
            lambda exe, model, prompt, session_id="", session_title="": [
                exe,
                str(shim),
                "--model",
                model,
                prompt,
            ]
        ),
    )

    try:
        # 1) Fatal 401 must exit failed on attempt 0 without wasting cooldown retries
        await orch.launch_fleet(
            repo_dir=str(repo),
            count=1,
            model="nvidia/test",
            timeout_secs=15,
            auto_setup_config=False,
            stagger_secs=0.0,
            max_retries=3,
            base_cooldown_secs=1.0,
            agents=[{"agent_id": "fatal-agent", "prompt": "trigger fatal auth"}],
            store=bus_store,
        )
        assert await _wait_until(
            lambda: orch.agent_states["fatal-agent"]["status"] == "failed", timeout_s=5.0
        )
        assert orch.agent_states["fatal-agent"]["retry_attempt"] == 0

        # 2) Killing an agent mid-cooldown stops it immediately and prevents respawn
        await orch.launch_fleet(
            repo_dir=str(repo),
            count=1,
            model="nvidia/test",
            timeout_secs=15,
            auto_setup_config=False,
            stagger_secs=0.0,
            max_retries=3,
            base_cooldown_secs=60.0,
            agents=[{"agent_id": "cd-stop-agent", "prompt": "trigger 429 cooldown"}],
            store=bus_store,
        )
        assert await _wait_until(
            lambda: orch.agent_states["cd-stop-agent"]["status"] == "cooling_down",
            timeout_s=5.0,
        )
        await orch.stop_agent("cd-stop-agent", store=bus_store)
        await asyncio.sleep(0.25)
        assert orch.agent_states["cd-stop-agent"]["status"] == "killed"
        assert "cd-stop-agent" not in orch.monitor_tasks
    finally:
        await orch.shutdown()


# ---------------------------------------------------------------------------
# Dashboard API Route & WebSocket Stability Tests
# ---------------------------------------------------------------------------


def test_dashboard_routes_and_state_signature_stability() -> None:
    app = create_app()
    paths = {getattr(r, "path", "") for r in app.routes}
    assert "/api/ratelimits" in paths
    assert "/api/fs/browse" in paths
    assert "/api/agents/launch" in paths
    assert "/api/graph" in paths
    assert "/api/agents/{agent_id}/pause" in paths
    assert "/api/agents/{agent_id}/resume" in paths
    assert "/api/guide" in paths

    base_snap: dict[str, Any] = {
        "agents": [
            {
                "id": "a1",
                "state": "shared",
                "last_seen": 100.0,
                "elapsed_s": 5.0,
                "cooldown_until": None,
            }
        ],
        "managed_agents": [
            {
                "id": "a1",
                "status": "cooling_down",
                "elapsed_s": 5.0,
                "cooldown_remaining_s": 25.0,
                "cooldown_until": 1000.0,
            }
        ],
        "rate_limits": {
            "providers": {
                "nvidia": {
                    "provider": "nvidia",
                    "cooldown_until": 1000.0,
                    "cooldown_remaining_s": 25.0,
                    "consecutive_429": 1,
                }
            }
        },
        "leases": [{"file": "a.py", "symbol": "f", "holder": "a1", "pttl_ms": 20000}],
    }
    # Countdown/elapsed changes alone must NOT trigger spurious STATE_UPDATE diffs
    tick_snap = json.loads(json.dumps(base_snap))
    tick_snap["agents"][0]["last_seen"] = 101.0
    tick_snap["agents"][0]["elapsed_s"] = 6.0
    tick_snap["managed_agents"][0]["elapsed_s"] = 6.0
    tick_snap["managed_agents"][0]["cooldown_remaining_s"] = 24.0
    tick_snap["rate_limits"]["providers"]["nvidia"]["cooldown_remaining_s"] = 24.0
    tick_snap["leases"][0]["pttl_ms"] = 19000
    assert _state_signature(base_snap) == _state_signature(tick_snap)

    # Real transition (status or retry/cooldown_until) MUST invalidate signature immediately
    changed_snap = json.loads(json.dumps(tick_snap))
    changed_snap["managed_agents"][0]["status"] = "running"
    assert _state_signature(base_snap) != _state_signature(changed_snap)


def test_workspace_selection_no_recommendations_and_directory_browsing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("MESI_DEFAULT_REPO", raising=False)
    monkeypatch.delenv("MESI_REPO_ROOT", raising=False)
    orch = AgentOrchestrator(repo_root=tmp_path)

    cfg = orch.get_config()
    assert cfg["default_repo"] == ""
    assert cfg["presets"] == []
    assert cfg["home_dir"]

    # Build a synthetic directory tree to browse
    proj_git = tmp_path / "alpha-project"
    proj_git.mkdir()
    (proj_git / ".git").mkdir()
    (proj_git / "package.json").write_text("{}", encoding="utf-8")
    proj_py = tmp_path / "beta-py"
    proj_py.mkdir()
    (proj_py / "pyproject.toml").write_text("[project]\nname='x'\n", encoding="utf-8")
    (tmp_path / ".hidden").mkdir()
    some_file = tmp_path / "notes.txt"
    some_file.write_text("hi", encoding="utf-8")

    listing = orch.browse_directories(str(tmp_path))
    assert listing["current_path"] == str(tmp_path.resolve()).replace("\\", "/")
    assert listing["roots"]
    names = [e["name"] for e in listing["entries"]]
    assert names == ["alpha-project", "beta-py"]
    assert listing["entries"][0]["is_git"] is True
    assert listing["entries"][0]["has_package_json"] is True
    assert listing["entries"][1]["has_pyproject"] is True

    with pytest.raises(HTTPException) as exc_missing:
        orch.browse_directories(str(tmp_path / "does-not-exist"))
    assert exc_missing.value.status_code == 400

    with pytest.raises(HTTPException) as exc_file:
        orch.browse_directories(str(some_file))
    assert exc_file.value.status_code == 400

    # Scaffolding isolates MESI_SQLITE_PATH to the selected workspace
    orch._scaffold_config(proj_git)
    oc_cfg = json.loads((proj_git / "opencode.json").read_text(encoding="utf-8"))
    srv_env = oc_cfg["mcp"]["servers"]["mesi-bus"]["environment"]
    expected_posix = str(proj_git.resolve()).replace("\\", "/")
    assert srv_env["MESI_REPO_ROOT"] == expected_posix
    assert srv_env["MESI_SQLITE_PATH"] == f"{expected_posix}/.mesi/state.db"


def test_orchestrator_banners_ignored_and_cross_provider_fallback_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    banner_chunk = (
        '[MESI ORCHESTRATOR] Rate limit detected (Provider request failed with HTTP 429: {"status":429,"Retry-After: 90"}). '
        "Entering cooldown for 180.0s before retry 2/3 (next_model=nvidia/x)...\n"
        "===== [MESI ORCHESTRATOR] RETRY ATTEMPT 2 (model=nvidia/x, session=fresh) =====\n"
        "[MESI ORCHESTRATOR] Queued agent-2 (model=nvidia/x)\n"
    )
    info = inspect_log_chunk(banner_chunk)
    assert info["rate_limit_hits"] == 0
    assert info["transient_hits"] == 0
    assert info["fatal_errors"] == []
    assert info["retry_after_s"] is None

    orch = AgentOrchestrator(repo_root=tmp_path)
    monkeypatch.setattr(
        orch,
        "_get_models_fast",
        lambda: [
            "nvidia/m1",
            "nvidia/m2",
            "nvidia/m3",
            "opencode/free-backup",
            "anthropic/claude-haiku",
        ],
    )
    # Auto-discovered fallback prioritizes cross-provider models ahead of same-provider models
    auto_chain = orch._build_fallback_chain("nvidia/m1", None, True)
    assert auto_chain == [
        "nvidia/m1",
        "opencode/free-backup",
        "anthropic/claude-haiku",
        "nvidia/m2",
        "nvidia/m3",
    ]
    # Caller-provided explicit fallback order stays intact
    explicit_chain = orch._build_fallback_chain(
        "nvidia/m1", ["nvidia/m2", "opencode/free-backup"], True
    )
    assert explicit_chain == ["nvidia/m1", "nvidia/m2", "opencode/free-backup"]


@pytest.mark.asyncio
async def test_retry_log_offset_does_not_retrigger_on_cooldown_banner(
    tmp_path: Path, bus_store: BusStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("MESI_LOG_DIR", str(tmp_path / "logs"))

    state_file = tmp_path / "calls.txt"
    shim = _write_mock_cli(
        tmp_path,
        f"""
        from pathlib import Path
        import sys
        p = Path(r"{state_file}")
        count = int(p.read_text(encoding="utf-8")) if p.exists() else 0
        count += 1
        p.write_text(str(count), encoding="utf-8")
        if count == 1:
            print('Provider request failed with HTTP 429: {{"status":429,"title":"Too Many Requests"}}', flush=True)
            sys.exit(1)
        print("Attempt 2 succeeded cleanly without throttling", flush=True)
        sys.exit(0)
        """,
    )

    orch = AgentOrchestrator(repo_root=repo)
    monkeypatch.setattr(orch, "_discover_opencode_exe", lambda: sys.executable)
    monkeypatch.setattr(
        AgentOrchestrator,
        "_build_agent_command",
        staticmethod(
            lambda exe, model, prompt, session_id="", session_title="": [
                exe,
                str(shim),
                "--model",
                model,
                prompt,
            ]
        ),
    )

    try:
        await orch.launch_fleet(
            repo_dir=str(repo),
            count=1,
            model="nvidia/primary",
            timeout_secs=15,
            auto_setup_config=False,
            auto_fallback=False,
            stagger_secs=0.0,
            max_retries=2,
            base_cooldown_secs=0.5,
            rate_limit_grace_secs=0.5,
            agents=[{"agent_id": "banner-safe", "prompt": "run twice"}],
            store=bus_store,
        )
        done = await _wait_until(
            lambda: orch.agent_states["banner-safe"]["status"] == "completed",
            timeout_s=10.0,
        )
        assert done, f"State: {orch.agent_states['banner-safe']}"
        log_text = Path(orch.agent_states["banner-safe"]["log_file"]).read_text(encoding="utf-8")
        assert "[MESI ORCHESTRATOR] Rate limit detected" in log_text
        assert orch.agent_states["banner-safe"]["retry_attempt"] == 1
        assert orch.agent_states["banner-safe"]["rate_limit_hits"] == 1
    finally:
        await orch.shutdown()


@pytest.mark.asyncio
async def test_discover_session_id_reads_sqlite_without_spawning_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "debate_ws"
    other = tmp_path / "other_ws"
    repo.mkdir()
    other.mkdir()

    db_path = tmp_path / "opencode.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, title TEXT, directory TEXT, time_updated INTEGER)"
    )
    conn.execute(
        "INSERT INTO session_v2 VALUES (?, ?, ?, ?)",
        ("ses_wrong_dir", "mesi:agent-1:abcd1234", str(other.resolve()).replace("\\", "/"), 200),
    )
    conn.execute(
        "INSERT INTO session_v2 VALUES (?, ?, ?, ?)",
        ("ses_older_match", "mesi:agent-1:abcd1234", str(repo.resolve()).replace("\\", "/"), 100),
    )
    conn.execute(
        "INSERT INTO session_v2 VALUES (?, ?, ?, ?)",
        ("ses_latest_match", "mesi:agent-1:abcd1234", str(repo.resolve()).replace("\\", "/"), 300),
    )
    conn.commit()
    conn.close()

    async def _forbid_subprocess(*args, **kwargs):
        raise AssertionError("Must not invoke opencode CLI subprocess")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _forbid_subprocess)

    sid = await AgentOrchestrator._discover_session_id(
        r"C:\bin\opencode.exe", repo, "mesi:agent-1:abcd1234", db_path=db_path
    )
    assert sid == "ses_latest_match"

    missing = await AgentOrchestrator._discover_session_id(
        r"C:\bin\opencode.exe", repo, "mesi:agent-missing:0000", db_path=db_path
    )
    assert missing == ""


@pytest.mark.asyncio
async def test_phase4_dashboard_graph_pause_resume_and_guide_endpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify /api/graph, /api/agents/{id}/pause|resume, /api/guide, and snapshot telemetry live."""
    import subprocess
    import urllib.request

    repo = tmp_path / "ui_control_repo"
    repo.mkdir()
    (repo / "billing.py").write_text(
        "def calc(x: int) -> int:\n    return x * 2\n", encoding="utf-8"
    )
    (repo / "app.py").write_text(
        "from .billing import calc\n\ndef main() -> int:\n    return calc(5)\n",
        encoding="utf-8",
    )

    env = os.environ.copy()
    env.pop("VIRTUAL_ENV", None)
    env["MESI_DEFAULT_REPO"] = str(repo)
    env["MESI_SQLITE_PATH"] = str(repo / ".mesi" / "state.db")
    env["MESI_REDIS_URL"] = "none"

    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "mesi_mcp.dashboard_server:app",
            "--host",
            "127.0.0.1",
            "--port",
            "18771",
        ],
        cwd=str(Path(__file__).resolve().parent.parent),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        ready = await _wait_until(
            lambda: _http_ok("http://127.0.0.1:18771/api/snapshot"),
            timeout_s=8.0,
            interval_s=0.15,
        )
        assert ready, "Ephemeral test server on 18771 failed to become ready"

        with urllib.request.urlopen(
            f"http://127.0.0.1:18771/api/graph?repo_dir={repo}", timeout=3.0
        ) as r:
            g = json.loads(r.read().decode("utf-8"))
            node_ids = {n["id"] for n in g["nodes"]}
            assert "sym:billing.py:calc" in node_ids
            assert any(e["kind"] in ("CALLS", "IMPORTS") for e in g["edges"])

        def _post(url: str, payload: dict[str, Any]) -> dict[str, Any]:
            req = urllib.request.Request(
                url,
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                return json.loads(resp.read().decode("utf-8"))

        p_res = _post("http://127.0.0.1:18771/api/agents/op-test/pause", {})
        assert p_res == {"agent_id": "op-test", "paused": True}

        g_res = _post(
            "http://127.0.0.1:18771/api/guide",
            {
                "msg": "Switch to strict mode immediately",
                "target": "op-test",
                "fact_key": "ops/mode",
                "fact_val": "strict",
            },
        )
        assert g_res["status"] == "published"

        with urllib.request.urlopen("http://127.0.0.1:18771/api/snapshot", timeout=3.0) as r:
            snap = json.loads(r.read().decode("utf-8"))
            assert "op-test" in snap["paused_agents"]
            assert any(f["k"] == "ops/mode" for f in snap["wal_facts"])
            assert "telemetry" in snap and "graph_nodes" in snap["telemetry"]
            assert any(e["type"] == "GUIDANCE" and e["payload"].get("agent_id") == "human-operator" for e in snap["events"])

        r_res = _post("http://127.0.0.1:18771/api/agents/op-test/resume", {})
        assert r_res == {"agent_id": "op-test", "paused": False}

        rst_res = _post("http://127.0.0.1:18771/api/bus/reset", {"keep_symbols": True, "clear_roster": True})
        assert rst_res["status"] == "reset"
    finally:
        AgentOrchestrator._kill_process_tree(proc)


def _http_ok(url: str) -> bool:
    import urllib.request

    try:
        with urllib.request.urlopen(url, timeout=1.0) as r:
            return r.status == 200
    except Exception:
        return False


@pytest.mark.asyncio
async def test_orchestrator_v2_bugfix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Covers namespaced _emit_bus_event/_release_agent_leases, opencode.json merge, monitor_tasks identity, watcher logs, and TelemetryStore switching."""
    from mesi_mcp.dashboard_server import TelemetryStore

    repo = tmp_path / "orch_repo"
    repo_b = tmp_path / "orch_repo_b"
    repo.mkdir()
    repo_b.mkdir()
    log_dir = tmp_path / "logs"
    monkeypatch.setenv("MESI_LOG_DIR", str(log_dir))

    # Pre-existing opencode.json with custom server and extra env variable must be merged, not clobbered
    oc_path = repo / "opencode.json"
    oc_path.write_text(
        json.dumps(
            {
                "theme": "custom",
                "mcp": {
                    "servers": {
                        "custom-other": {"type": "local", "command": ["echo"]},
                        "mesi-bus": {"environment": {"CUSTOM_FLAG": "keep"}},
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    orch = AgentOrchestrator(repo_root=tmp_path)
    orch._scaffold_config(repo)
    merged = json.loads(oc_path.read_text(encoding="utf-8"))
    assert merged["theme"] == "custom"
    assert "custom-other" in merged["mcp"]["servers"]
    mesi_env = merged["mcp"]["servers"]["mesi-bus"]["environment"]
    assert mesi_env["CUSTOM_FLAG"] == "keep"
    assert mesi_env["MESI_SQLITE_PATH"].endswith("/.mesi/state.db")

    # TelemetryStore in embedded mode tracks workspace changes dynamically across repo & repo_b
    monkeypatch.delenv("MESI_SQLITE_PATH", raising=False)
    tstore = TelemetryStore(redis_url="none", sqlite_path=str(tmp_path / "fallback.db"))
    await tstore.connect()
    try:
        orch.active_repo_dir = str(repo).replace("\\", "/")
        tstore.ensure_backend(orch)
        await orch._emit_bus_event(tstore, "TEST_NS_EV", {"agent_id": "a1"})
        await tstore.redis.set(f"{tstore.active_key_prefix(orch)}:lease:x.py:fn", "a1")
        ns_events = await tstore.redis.xrevrange(tstore.active_stream_key(orch), "+", "-", count=10)
        assert len(ns_events) == 1
        assert await tstore.redis.xrevrange("stream:bus:events", "+", "-", count=10) == []

        await orch._release_agent_leases(tstore, "a1")
        assert await tstore.redis.keys(f"{tstore.active_key_prefix(orch)}:lease:*") == []

        # Switch active repo to repo_b -> embedded backend switches cleanly to repo_b's state.db
        orch.active_repo_dir = str(repo_b).replace("\\", "/")
        tstore.ensure_backend(orch)
        assert tstore._active_embedded_db.endswith("orch_repo_b\\.mesi\\state.db") or tstore._active_embedded_db.endswith("orch_repo_b/.mesi/state.db")
        assert await tstore.redis.xrevrange(tstore.active_stream_key(orch), "+", "-", count=10) == []

        # monitor_tasks.pop guard must NOT evict a newer task registered for the same agent_id
        shim = _write_mock_cli(tmp_path, "import sys; sys.exit(0)\n")
        monkeypatch.setattr(orch, "_discover_opencode_exe", lambda: sys.executable)
        monkeypatch.setattr(
            AgentOrchestrator,
            "_build_agent_command",
            staticmethod(lambda exe, model, prompt, session_id="", session_title="": [exe, str(shim), prompt]),
        )
        # Verify restart_watcher writes stderr to _get_log_dir() / "watcher.log" and shutdown cleans up
        w_info = await orch.restart_watcher(str(repo))
        assert w_info["log_file"].endswith("watcher.log")
        assert Path(w_info["log_file"]).exists()
        await orch.shutdown()

        # Verify current_task identity guard directly cleanly
        sentinel = asyncio.create_task(asyncio.sleep(1.0))
        orch.monitor_tasks["same-id"] = sentinel
        try:
            async def _old_coro():
                try:
                    return
                finally:
                    if orch.monitor_tasks.get("same-id") is asyncio.current_task():
                        orch.monitor_tasks.pop("same-id", None)
            await asyncio.create_task(_old_coro())
            assert orch.monitor_tasks.get("same-id") is sentinel
        finally:
            sentinel.cancel()
            try:
                await sentinel
            except asyncio.CancelledError:
                pass
    finally:
        await tstore.close()


def test_ws_live_isolated_last_id_and_shared_broadcaster(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ws_live must not let flat stream:bus:events IDs shadow an empty namespaced stream, and shared broadcaster must push STATE_UPDATE."""
    from fastapi.testclient import TestClient
    from mesi_mcp.dashboard_server import TelemetryStore

    repo = tmp_path / "ws_isolated_repo"
    repo.mkdir()
    db_path = repo / ".mesi" / "state.db"

    async def _seed_legacy_stream() -> None:
        s = TelemetryStore(redis_url="none", sqlite_path=str(db_path))
        await s.connect()
        try:
            for idx in range(5):
                await s.redis.xadd(
                    "stream:bus:events",
                    {"type": "GUIDANCE", "payload": json.dumps({"msg": f"legacy-{idx}"})},
                )
        finally:
            await s.close()

    asyncio.run(_seed_legacy_stream())

    monkeypatch.setenv("MESI_DEFAULT_REPO", str(repo))
    monkeypatch.setenv("MESI_SQLITE_PATH", str(db_path))
    monkeypatch.setenv("MESI_REDIS_URL", "none")

    app = create_app()
    with TestClient(app) as client:
        with client.websocket_connect("/ws/live") as ws:
            snap_msg = ws.receive_json()
            assert snap_msg["type"] == "SNAPSHOT"

            post_resp = client.post(
                "/api/guide",
                json={
                    "msg": "isolated ws check",
                    "target": "all",
                    "fact_key": "ws/isolated",
                    "fact_val": "verified",
                },
            )
            assert post_resp.status_code == 200

            seen_bus_event = False
            seen_state_update = False
            for _ in range(10):
                msg = ws.receive_json()
                if msg.get("type") == "BUS_EVENT":
                    ev = msg.get("event", {})
                    if ev.get("payload", {}).get("fact_key") == "ws/isolated":
                        seen_bus_event = True
                elif msg.get("type") == "STATE_UPDATE":
                    facts = msg.get("data", {}).get("wal_facts", [])
                    if any(f.get("k") == "ws/isolated" for f in facts):
                        seen_state_update = True
                if seen_bus_event and seen_state_update:
                    break

            assert seen_bus_event, "ws_live missed BUS_EVENT seq=1 due to flat stream last_id leak"
            assert seen_state_update, "Shared lifespan broadcaster did not emit STATE_UPDATE"


