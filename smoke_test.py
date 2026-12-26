"""Live 3-scenario end-to-end smoke test for MESI-MCP.

Scenarios:
  1. MESI Semantic Preemption on a live signature edit.
  2. Zero-poll Peer Guidance piggybacking.
  3. Cold-Start Token Failover hydration.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent
PROXY_ENTRY = REPO_ROOT / "src" / "mesi_mcp" / "proxy.py"
MOCK_SERVER = REPO_ROOT / "tests" / "mock_upstream_server.py"


def run_scenario_1():
    """Scenario 1: MESI Semantic Preemption on a live signature edit.

    agent-a holds a lease on src/foo.py:sig. An invalidation is injected for
    agent-b on that path. agent-b's write_file must return SEMANTIC_CONFLICT.
    """
    print("=== Scenario 1: MESI Semantic Preemption ===")
    proc = subprocess.Popen(
        [sys.executable, str(PROXY_ENTRY), "agent-b", sys.executable, str(MOCK_SERVER)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    try:
        # Wait for startup.
        import time
        time.sleep(0.75)

        if proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(f"Proxy exited early: stdout={out}, stderr={err[:500]}")

        def send(msg):
            proc.stdin.write(json.dumps(msg) + "\n")
            proc.stdin.flush()

        def recv():
            line = proc.stdout.readline()
            return json.loads(line) if line else None

        # Inject invalidation into Redis for agent-b on src/foo.py.
        import redis
        r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True, protocol=2)
        r.hset(
            "mesi:invalid:agent-b",
            "src/foo.py:sig",
            "def sig(x): -> def sig(x, y):",
        )

        send({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "write_file", "arguments": {"file": "src/foo.py", "content": "x"}},
        })
        resp = recv()
        assert resp is not None, "No response from proxy"
        assert "error" not in resp, f"Unexpected JSON-RPC error: {resp}"
        assert resp["result"]["isError"] is True, f"Expected isError=True, got: {resp}"
        texts = [c["text"] for c in resp["result"]["content"] if c.get("type") == "text"]
        assert any("SEMANTIC_CONFLICT" in t for t in texts), f"Expected SEMANTIC_CONFLICT, got: {resp}"
        print("  PASS: agent-b received SEMANTIC_CONFLICT on stale write")
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def run_scenario_2():
    """Scenario 2: Zero-poll Peer Guidance piggybacking.

    agent-a calls bus_guide (publishes GUIDANCE event). agent-b's next routine
    read_file must include [BUS_DELTA] without agent-b polling.
    """
    print("=== Scenario 2: Zero-poll Peer Guidance ===")
    proc_a = subprocess.Popen(
        [sys.executable, str(PROXY_ENTRY), "agent-a", sys.executable, str(MOCK_SERVER)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, bufsize=1,
    )
    proc_b = subprocess.Popen(
        [sys.executable, str(PROXY_ENTRY), "agent-b", sys.executable, str(MOCK_SERVER)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, bufsize=1,
    )
    try:
        import time
        time.sleep(0.75)

        if proc_a.poll() is not None or proc_b.poll() is not None:
            out_a, err_a = proc_a.communicate()
            out_b, err_b = proc_b.communicate()
            raise RuntimeError(f"Proxy exited early: a=({out_a}, {err_a[:200]}), b=({out_b}, {err_b[:200]})")

        def send(p, msg):
            p.stdin.write(json.dumps(msg) + "\n")
            p.stdin.flush()

        def recv(p):
            line = p.stdout.readline()
            return json.loads(line) if line else None

        # agent-a calls bus_guide.
        send(proc_a, {
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "bus_guide", "arguments": {"msg": "review this now"}},
        })
        recv(proc_a)

        # agent-b does a routine read_file; must get [BUS_DELTA].
        send(proc_b, {
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "read_file", "arguments": {"file": "src/foo.py"}},
        })
        resp = recv(proc_b)
        assert resp is not None, "No response from proxy"
        content = resp["result"]["content"]
        texts = [c["text"] for c in content if c.get("type") == "text"]
        assert any("[BUS_DELTA]" in t for t in texts), f"Expected [BUS_DELTA], got: {texts}"
        print("  PASS: agent-b received [BUS_DELTA] on routine read_file (zero-poll)")
    finally:
        proc_a.terminate()
        proc_b.terminate()
        proc_a.wait(timeout=5)
        proc_b.wait(timeout=5)


def run_scenario_3():
    """Scenario 3: Cold-Start Token Failover hydration.

    Seed facts/tombstones into the default SQLite DB. A fresh agent-c's first
    read_file must contain the [COLD_START_REGISTER_DUMP].
    """
    print("=== Scenario 3: Cold-Start Token Failover ===")
    import redis
    import sqlite3
    import time

    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True, protocol=2)

    # Seed facts and tombstones into the default DB path used by proxy.py.
    db_path = ".mesi_wal.db"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS wal_facts (k TEXT PRIMARY KEY, v TEXT NOT NULL, author TEXT, ts REAL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS tombstones (id INTEGER PRIMARY KEY AUTOINCREMENT, summary TEXT, error_sig TEXT, ts REAL)"
    )
    conn.execute(
        "INSERT OR REPLACE INTO wal_facts (k, v, author, ts) VALUES (?, ?, ?, ?)",
        ("arch/invariant", "use-async-io", "agent-a", time.time()),
    )
    conn.execute(
        "INSERT INTO tombstones (summary, error_sig, ts) VALUES (?, ?, ?)",
        ("dead-end: sync approach", "E_TIMEOUT", time.time()),
    )
    conn.commit()
    conn.close()

    proc = subprocess.Popen(
        [sys.executable, str(PROXY_ENTRY), "agent-c", sys.executable, str(MOCK_SERVER)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, bufsize=1,
    )
    try:
        import time
        time.sleep(0.75)

        if proc.poll() is not None:
            out, err = proc.communicate()
            raise RuntimeError(f"Proxy exited early: stdout={out}, stderr={err[:500]}")

        def send(msg):
            proc.stdin.write(json.dumps(msg) + "\n")
            proc.stdin.flush()

        def recv():
            line = proc.stdout.readline()
            return json.loads(line) if line else None

        send({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "read_file", "arguments": {"file": "src/foo.py"}},
        })
        resp = recv()
        assert resp is not None, "No response from proxy"
        content = resp["result"]["content"]
        texts = [c["text"] for c in content if c.get("type") == "text"]
        joined = "\n".join(texts)
        assert "[COLD_START_REGISTER_DUMP]" in joined, f"Expected cold-start dump, got: {joined}"
        assert "use-async-io" in joined, f"Expected WAL invariant, got: {joined}"
        assert "dead-end: sync approach" in joined, f"Expected tombstone, got: {joined}"
        print("  PASS: agent-c received Cold-Start Register Dump on first call")
    finally:
        proc.terminate()
        proc.wait(timeout=5)
        # Cleanup default DB.
        for suffix in ("", "-wal", "-shm"):
            p = db_path + suffix
            if os.path.exists(p):
                try:
                    os.unlink(p)
                except PermissionError:
                    pass


def main():
    # Verify Redis is up.
    import redis
    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True, protocol=2)
    assert r.ping(), "Redis not reachable at 127.0.0.1:6379"

    run_scenario_1()
    run_scenario_2()
    run_scenario_3()
    print("\nAll 3 smoke test scenarios PASSED.")


if __name__ == "__main__":
    main()
