"""Integration tests for the MESI-MCP transparent MCP multiplexer proxy."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import pytest
import pytest_asyncio

from mesi_mcp.proxy import MesiProxy, _resolve_agent_id
from mesi_mcp.store import BusStore

MOCK_SERVER = Path(__file__).parent / "mock_upstream_server.py"
PROXY_ENTRY = Path(__file__).parent.parent / "src" / "mesi_mcp" / "proxy.py"


@pytest_asyncio.fixture
async def store():
    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    s = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=db_path)
    await s.connect()
    yield s
    await s.close()
    os.unlink(db_path)


class ProxyProcess:
    """Spawns proxy.py as a subprocess and communicates via stdin/stdout pipes."""

    def __init__(
        self,
        agent_id: str,
        store: BusStore,
        env: dict[str, str] | None = None,
        extra_upstream_args: list[str] | None = None,
    ) -> None:
        self.agent_id = agent_id
        self.store = store
        self.env = env
        self.extra_upstream_args = extra_upstream_args or []
        self._proc: subprocess.Popen | None = None

    async def start(self) -> None:
        proc_env = os.environ.copy()
        if self.env:
            proc_env.update(self.env)
        self._proc = subprocess.Popen(
            [
                sys.executable,
                str(PROXY_ENTRY),
                self.agent_id,
                sys.executable,
                str(MOCK_SERVER),
                *self.extra_upstream_args,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=proc_env,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        # Give the proxy a moment to spawn the upstream server.
        await asyncio.sleep(0.5)

    def send(self, message: dict) -> None:
        assert self._proc is not None and self._proc.stdin is not None
        self._proc.stdin.write(json.dumps(message) + "\n")
        self._proc.stdin.flush()

    def recv(self) -> dict | None:
        assert self._proc is not None and self._proc.stdout is not None
        line = self._proc.stdout.readline()
        if not line:
            return None
        return json.loads(line)

    def stop(self) -> None:
        if self._proc is not None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()


@pytest.mark.asyncio
async def test_tools_list_includes_virtual_tools(store):
    """tools/list response includes all 3 virtual tools."""
    client = ProxyProcess("agent-a", store)
    await client.start()
    try:
        client.send({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        resp = client.recv()
        assert resp is not None
        assert resp["jsonrpc"] == "2.0"
        assert resp["id"] == 1
        tool_names = {t["name"] for t in resp["result"]["tools"]}
        assert "bus_intent" in tool_names
        assert "bus_guide" in tool_names
        assert "bus_tombstone" in tool_names
    finally:
        client.stop()


@pytest.mark.asyncio
async def test_semantic_conflict_on_stale_write(store):
    """agent-b gets SEMANTIC_CONFLICT when writing after invalidation injected."""
    client_b = ProxyProcess("agent-b", store)
    await client_b.start()
    try:
        # Inject an invalidation into Redis for agent-b on src/foo.py.
        await store.invalidate_peer(
            "agent-b", "src/foo.py", "bar", "def bar(x):", "def bar(x, y):"
        )

        client_b.send(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"file": "src/foo.py", "content": "..."}},
            }
        )
        resp = client_b.recv()
        assert resp is not None
        assert "error" not in resp
        assert resp["result"]["resultType"] == "complete"
        assert resp["result"]["isError"] is True
        texts = [c["text"] for c in resp["result"]["content"] if c.get("type") == "text"]
        assert any("SEMANTIC_CONFLICT" in t for t in texts)
    finally:
        client_b.stop()


@pytest.mark.asyncio
async def test_bus_delta_piggybacking(store):
    """agent-b receives [BUS_DELTA] on a routine read_file after agent-a calls bus_guide."""
    client_a = ProxyProcess("agent-a", store)
    client_b = ProxyProcess("agent-b", store)
    await client_a.start()
    await client_b.start()
    try:
        # agent-a calls bus_guide (publishes GUIDANCE event).
        client_a.send(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "bus_guide", "arguments": {"msg": "review this"}},
            }
        )
        client_a.recv()

        # agent-b does a routine read_file; should get [BUS_DELTA].
        client_b.send(
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"file": "src/foo.py"}},
            }
        )
        resp = client_b.recv()
        assert resp is not None
        content = resp["result"]["content"]
        texts = [c["text"] for c in content if c.get("type") == "text"]
        assert any("[BUS_DELTA]" in t for t in texts)
    finally:
        client_a.stop()
        client_b.stop()


@pytest.mark.asyncio
async def test_cold_start_register_dump(store):
    """Fresh agent-c's first read_file contains the Cold-Start Register Dump."""
    # Seed facts and tombstones into the proxy's default SQLite DB (.mesi_wal.db)
    # so the proxy's own BusStore instance can see them.
    proxy_store = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=".mesi_wal.db")
    await proxy_store.connect()
    proxy_store.upsert_fact("arch/invariant", "use-async-io", "agent-a")
    proxy_store.add_tombstone("dead-end: sync approach", "E_TIMEOUT")
    await proxy_store.close()

    client_c = ProxyProcess("agent-c", store)
    await client_c.start()
    try:
        client_c.send(
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"file": "src/foo.py"}},
            }
        )
        resp = client_c.recv()
        assert resp is not None
        content = resp["result"]["content"]
        texts = [c["text"] for c in content if c.get("type") == "text"]
        joined = "\n".join(texts)
        assert "[COLD_START_REGISTER_DUMP]" in joined
        assert "use-async-io" in joined
        assert "dead-end: sync approach" in joined
    finally:
        client_c.stop()
        # Clean up the proxy's default DB (may be locked briefly on Windows).
        import os as _os
        import time as _time
        for _ in range(5):
            try:
                if _os.path.exists(".mesi_wal.db"):
                    _os.unlink(".mesi_wal.db")
                if _os.path.exists(".mesi_wal.db-wal"):
                    _os.unlink(".mesi_wal.db-wal")
                if _os.path.exists(".mesi_wal.db-shm"):
                    _os.unlink(".mesi_wal.db-shm")
                break
            except PermissionError:
                _time.sleep(0.2)


@pytest.mark.asyncio
async def test_notifications_do_not_deadlock(store):
    """Notifications (no id) are forwarded without blocking on upstream stdout."""
    client = ProxyProcess(f"agent-notif-{uuid.uuid4().hex[:6]}", store)
    await client.start()
    try:
        client.send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        init_resp = client.recv()
        assert init_resp is not None
        assert init_resp["id"] == 1
        assert init_resp["result"] == {"protocolVersion": "2024-11-05", "capabilities": {}}

        # Notification without "id" key must not deadlock or shift subsequent responses.
        client.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        client.send({"jsonrpc": "2.0", "id": 2, "method": "ping"})
        ping_resp = client.recv()
        assert ping_resp == {"jsonrpc": "2.0", "id": 2, "result": {}}
    finally:
        client.stop()


@pytest.mark.asyncio
async def test_only_tools_call_is_intercepted_and_hydrated(store):
    """initialize, ping, resources/*, prompts/* are never mutated; hydration waits for tools/call."""
    agent_id = f"agent-hdr-{uuid.uuid4().hex[:6]}"
    client = ProxyProcess(agent_id, store)
    await client.start()
    try:
        for req_id, method, expected_result in [
            (1, "initialize", {"protocolVersion": "2024-11-05", "capabilities": {}}),
            (2, "ping", {}),
            (3, "resources/list", {"resources": []}),
            (4, "prompts/list", {"prompts": []}),
        ]:
            client.send({"jsonrpc": "2.0", "id": req_id, "method": method, "params": {}})
            resp = client.recv()
            assert resp == {"jsonrpc": "2.0", "id": req_id, "result": expected_result}

        client.send({"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}})
        list_resp = client.recv()
        assert list_resp is not None
        assert "content" not in list_resp["result"]

        # First tools/call should now receive the cold-start register dump.
        client.send(
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"file": "src/app.py"}},
            }
        )
        call_resp = client.recv()
        assert call_resp is not None
        texts = [c["text"] for c in call_resp["result"]["content"] if c.get("type") == "text"]
        assert any("[COLD_START_REGISTER_DUMP]" in t for t in texts)
    finally:
        client.stop()
        await store.redis.delete(f"mesi:readers:src/app.py", f"mesi:cursor:{agent_id}")


@pytest.mark.asyncio
async def test_virtual_tools_return_standard_mcp_result_shape(store):
    """bus_intent, bus_guide, bus_tombstone return valid MCP content/isError shapes."""
    suffix = uuid.uuid4().hex[:6]
    agent_a = f"agent-vt-a-{suffix}"
    agent_b = f"agent-vt-b-{suffix}"
    lease_file = f"virt_{suffix}.py"
    client_a = ProxyProcess(agent_a, store)
    client_b = ProxyProcess(agent_b, store)
    await client_a.start()
    await client_b.start()
    try:
        # 1. bus_intent granted -> isError False
        client_a.send(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "bus_intent",
                    "arguments": {"file": lease_file, "symbol": "fn", "plan": "refactor"},
                },
            }
        )
        resp_a = client_a.recv()
        assert resp_a is not None
        assert resp_a["id"] == 10
        assert resp_a["result"]["resultType"] == "complete"
        assert resp_a["result"]["isError"] is False
        assert resp_a["result"]["content"][0]["type"] == "text"
        payload_a = json.loads(resp_a["result"]["content"][0]["text"])
        assert payload_a["status"] == "LEASE_GRANTED"

        # 2. bus_intent denied -> isError True
        client_b.send(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "bus_intent",
                    "arguments": {"file": lease_file, "symbol": "fn", "plan": "edit"},
                },
            }
        )
        resp_b = client_b.recv()
        assert resp_b is not None
        assert resp_b["id"] == 11
        assert resp_b["result"]["resultType"] == "complete"
        assert resp_b["result"]["isError"] is True
        payload_b = json.loads(resp_b["result"]["content"][0]["text"])
        assert payload_b["status"] == "LEASE_DENIED"
        assert payload_b["holder"] == agent_a

        # 3. bus_guide -> isError False
        client_a.send(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {"name": "bus_guide", "arguments": {"msg": "use async"}},
            }
        )
        resp_guide = client_a.recv()
        assert resp_guide is not None
        assert resp_guide["result"]["resultType"] == "complete"
        assert resp_guide["result"]["isError"] is False
        assert json.loads(resp_guide["result"]["content"][0]["text"])["status"] == "GUIDANCE_PUBLISHED"

        # 4. bus_tombstone -> isError False
        client_a.send(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {
                    "name": "bus_tombstone",
                    "arguments": {"summary": "bad idea", "error_sig": "E_FAIL"},
                },
            }
        )
        resp_tomb = client_a.recv()
        assert resp_tomb is not None
        assert resp_tomb["result"]["resultType"] == "complete"
        assert resp_tomb["result"]["isError"] is False
        assert json.loads(resp_tomb["result"]["content"][0]["text"])["status"] == "TOMBSTONE_RECORDED"
    finally:
        client_a.stop()
        client_b.stop()
        await store.redis.delete(f"mesi:lease:{lease_file}:fn")


@pytest.mark.asyncio
async def test_semantic_conflict_deletes_only_matching_file_invalidations(store):
    """SEMANTIC_CONFLICT preserves invalidation state until fresh read of that file clears only that file."""
    agent_id = f"agent-sc-{uuid.uuid4().hex[:6]}"
    await store.invalidate_peer(agent_id, "src/foo.py", "bar", "def bar():", "def bar(x):")
    await store.invalidate_peer(agent_id, "src/foo.py", "baz", "def baz():", "def baz(x):")
    await store.invalidate_peer(agent_id, "src/other.py", "qux", "def qux():", "def qux(y):")

    client = ProxyProcess(agent_id, store)
    await client.start()
    try:
        # 1. Blocked stale write MUST NOT delete invalidation for src/foo.py.
        client.send(
            {
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"file": "src/foo.py", "content": "x"}},
            }
        )
        resp1 = client.recv()
        assert resp1 is not None
        assert resp1["result"]["isError"] is True
        assert "SEMANTIC_CONFLICT" in resp1["result"]["content"][0]["text"]
        still_invalid = await store.redis.hgetall(f"mesi:invalid:{agent_id}")
        assert "src/foo.py:bar" in still_invalid and "src/other.py:qux" in still_invalid

        # 2. Second blind write to src/foo.py is STILL blocked cleanly.
        client.send(
            {
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"file": "src/foo.py", "content": "x"}},
            }
        )
        resp2 = client.recv()
        assert resp2 is not None and resp2["result"]["isError"] is True
        assert "SEMANTIC_CONFLICT" in resp2["result"]["content"][0]["text"]

        # 3. Re-reading src/foo.py clears ONLY src/foo.py; src/other.py remains blocked!
        client.send(
            {
                "jsonrpc": "2.0",
                "id": 22,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"file": "src/foo.py"}},
            }
        )
        assert client.recv() is not None
        remaining = await store.redis.hgetall(f"mesi:invalid:{agent_id}")
        assert remaining == {"src/other.py:qux": "def qux(): -> def qux(y):"}

        client.send(
            {
                "jsonrpc": "2.0",
                "id": 23,
                "method": "tools/call",
                "params": {"name": "write_file", "arguments": {"file": "src/other.py", "content": "y"}},
            }
        )
        resp3 = client.recv()
        assert resp3 is not None and resp3["result"]["isError"] is True
        assert "SEMANTIC_CONFLICT" in resp3["result"]["content"][0]["text"]
    finally:
        client.stop()
        await store.redis.delete(f"mesi:invalid:{agent_id}", f"mesi:readers:src/foo.py", f"mesi:cursor:{agent_id}", store.stream_key)


@pytest.mark.asyncio
async def test_path_normalization_with_env_and_inferred_root(store):
    """Paths from file/file_path/path are normalized to relative POSIX paths."""
    suffix = uuid.uuid4().hex[:6]
    with tempfile.TemporaryDirectory() as tmpdir:
        repo = Path(tmpdir).resolve()
        (repo / "src").mkdir()
        (repo / "billing.py").write_text("def pay(): pass\n", encoding="utf-8")
        (repo / "src" / "app.py").write_text("def run(): pass\n", encoding="utf-8")

        # 1. Infer repo root from last upstream arg when it is an existing directory.
        agent_inferred = f"agent-inf-{suffix}"
        proxy_inferred = MesiProxy(
            [sys.executable, str(MOCK_SERVER), str(repo)],
            agent_inferred,
            store,
        )
        assert proxy_inferred._extract_file_path(
            {"file_path": str(repo / "src" / "app.py")}
        ) == "src/app.py"
        assert proxy_inferred._extract_file_path(
            {"path": ".\\billing.py"}
        ) == "billing.py"

        # 2. End-to-end with MESI_REPO_ROOT env var: add_reader, acquire_lease, and SEMANTIC_CONFLICT.
        agent_env = f"agent-env-{suffix}"
        repo_store = BusStore(redis_url="redis://127.0.0.1:6379", repo_root=repo)
        await repo_store.connect()
        await repo_store.invalidate_peer(agent_env, "src/app.py", "run", "def run():", "def run(x):")
        client = ProxyProcess(agent_env, repo_store, env={"MESI_REPO_ROOT": str(repo)})
        await client.start()
        try:
            # Read unrelated file using Windows-style absolute path and file_path key.
            win_billing = str(repo / "billing.py").replace("/", "\\")
            client.send(
                {
                    "jsonrpc": "2.0",
                    "id": 30,
                    "method": "tools/call",
                    "params": {"name": "read_file", "arguments": {"file_path": win_billing}},
                }
            )
            r_read = client.recv()
            assert r_read is not None
            assert agent_env in await repo_store.get_readers("billing.py")
            # Unrelated read MUST NOT wipe pending invalidation on src/app.py!
            assert await repo_store.get_file_invalidations(agent_env, "src/app.py") != []

            # Lease using Windows-style path.
            win_app = str(repo / "src" / "app.py").replace("/", "\\")
            client.send(
                {
                    "jsonrpc": "2.0",
                    "id": 31,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_intent",
                        "arguments": {"file": win_app, "symbol": "run", "plan": "edit"},
                    },
                }
            )
            r_lease = client.recv()
            assert r_lease is not None
            assert r_lease["result"]["isError"] is False
            assert await repo_store.redis.get(repo_store.key("lease", "src/app.py", "run")) == agent_env

            # Writing src/app.py WITHOUT having re-read src/app.py is STILL blocked by SEMANTIC_CONFLICT.
            client.send(
                {
                    "jsonrpc": "2.0",
                    "id": 32,
                    "method": "tools/call",
                    "params": {"name": "write_file", "arguments": {"file_path": win_app, "content": "x"}},
                }
            )
            r_write = client.recv()
            assert r_write is not None
            assert r_write["result"]["isError"] is True
            assert "SEMANTIC_CONFLICT" in r_write["result"]["content"][0]["text"]
        finally:
            client.stop()
            await repo_store.redis.delete(
                repo_store.key("readers", "billing.py"),
                repo_store.key("lease", "src/app.py", "run"),
                repo_store.key("invalid", agent_env),
                repo_store.key("cursor", agent_env),
                repo_store.stream_key,
            )
            await repo_store.close()


@pytest.mark.asyncio
async def test_upstream_utf8_io(store):
    """Upstream UTF-8 payloads work without Windows cp1252 decode errors."""
    agent_id = f"agent-utf8-{uuid.uuid4().hex[:6]}"
    client = ProxyProcess(agent_id, store)
    await client.start()
    try:
        client.send(
            {
                "jsonrpc": "2.0",
                "id": 40,
                "method": "tools/call",
                "params": {
                    "name": "read_file",
                    "arguments": {"file": "utf8.py", "content": "# π → ∞ — café"},
                },
            }
        )
        resp = client.recv()
        assert resp is not None
        texts = [c["text"] for c in resp["result"]["content"] if c.get("type") == "text"]
        assert any("π → ∞ — café" in t for t in texts)
    finally:
        client.stop()
        await store.redis.delete(f"mesi:readers:utf8.py", f"mesi:cursor:{agent_id}")


def test_resolve_agent_id(monkeypatch):
    """_resolve_agent_id treats '' and 'auto' as unset, falling back to MESI_AGENT_ID then PID."""
    assert _resolve_agent_id("explicit-agent") == "explicit-agent"
    assert _resolve_agent_id("  trimmed-agent  ") == "trimmed-agent"

    monkeypatch.setenv("MESI_AGENT_ID", "opencode-architect")
    assert _resolve_agent_id("") == "opencode-architect"
    assert _resolve_agent_id("auto") == "opencode-architect"
    assert _resolve_agent_id("  auto  ") == "opencode-architect"

    monkeypatch.delenv("MESI_AGENT_ID", raising=False)
    assert _resolve_agent_id("auto") == f"agent-{os.getpid()}"
    assert _resolve_agent_id("") == f"agent-{os.getpid()}"


@pytest.mark.asyncio
async def test_tools_list_survives_interleaved_upstream_messages(store):
    """Virtual tools are still injected when upstream emits notifications/requests before replying to tools/list."""
    agent_id = f"agent-interleave-{uuid.uuid4().hex[:6]}"
    client = ProxyProcess(agent_id, store, extra_upstream_args=["--interleave"])
    await client.start()
    try:
        client.send({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        m1 = client.recv()
        m2 = client.recv()
        m3 = client.recv()

        assert m1 == {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}
        assert m2 == {"jsonrpc": "2.0", "id": 1, "method": "roots/list", "params": {}}
        assert m3 is not None
        assert m3["id"] == 1
        tool_names = {t["name"] for t in m3["result"]["tools"]}
        assert {"read_file", "write_file", "bus_intent", "bus_guide", "bus_tombstone"} <= tool_names
    finally:
        client.stop()


@pytest.mark.asyncio
async def test_write_gate_blocks_peer_with_lease_conflict(store):
    """Hard write-gate rejects peer writes when another agent holds an active lease on that file."""
    suffix = uuid.uuid4().hex[:6]
    a1 = f"agent-lease-owner-{suffix}"
    a2 = f"agent-lease-intruder-{suffix}"
    target_file = f"locked_{suffix}.py"

    c1 = ProxyProcess(a1, store)
    c2 = ProxyProcess(a2, store)
    await c1.start()
    await c2.start()
    try:
        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 100,
                "method": "tools/call",
                "params": {
                    "name": "bus_intent",
                    "arguments": {"file": target_file, "symbol": "update_tax", "plan": "modify tax"},
                },
            }
        )
        r1 = c1.recv()
        assert r1 is not None and r1["result"]["isError"] is False

        c2.send(
            {
                "jsonrpc": "2.0",
                "id": 101,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": {"file": target_file, "content": "overwrite"},
                },
            }
        )
        r2 = c2.recv()
        assert r2 is not None
        assert r2["result"]["resultType"] == "complete"
        assert r2["result"]["isError"] is True
        assert "LEASE_CONFLICT" in r2["result"]["content"][0]["text"]
        assert a1 in r2["result"]["content"][0]["text"]
    finally:
        c1.stop()
        c2.stop()
        await store.redis.delete(store.key("lease", target_file, "update_tax"))


@pytest.mark.asyncio
async def test_lease_heartbeat_renews_and_releases_on_exit(store):
    """MesiProxy background heartbeat keeps short-TTL leases alive and releases them on shutdown."""
    import io

    suffix = uuid.uuid4().hex[:6]
    agent_id = f"agent-hb-{suffix}"
    r_fd, w_fd = os.pipe()
    stdin_reader = os.fdopen(r_fd, "r", encoding="utf-8")
    stdin_writer = os.fdopen(w_fd, "w", encoding="utf-8")
    stdout_buf = io.StringIO()

    proxy = MesiProxy(
        [sys.executable, str(MOCK_SERVER)],
        agent_id,
        store,
        stdin=stdin_reader,
        stdout=stdout_buf,
        heartbeat_interval=0.1,
        lease_ttl_ms=350,
    )
    run_task = asyncio.create_task(proxy.run())
    try:
        await asyncio.sleep(0.25)
        stdin_writer.write(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_intent",
                        "arguments": {"file": "hb.py", "symbol": "tick", "plan": "hold"},
                    },
                }
            )
            + "\n"
        )
        stdin_writer.flush()
        await asyncio.sleep(0.65)  # Exceeds 350ms TTL; only survives via heartbeat renewals!
        assert await store.redis.get(store.key("lease", "hb.py", "tick")) == agent_id
    finally:
        stdin_writer.close()
        await asyncio.wait_for(run_task, timeout=5.0)
        stdin_reader.close()

    assert await store.redis.get(store.key("lease", "hb.py", "tick")) is None


@pytest.mark.asyncio
async def test_phase3_bus_context_handoff_and_immune_tombstone(tmp_path):
    """Tests bus_context budget slicing, bus_handoff capsule + lease transfer, scoped bus_guide, and [IMMUNE_TOMBSTONE]."""
    repo = tmp_path / "phase3_repo"
    (repo / "backend").mkdir(parents=True)
    (repo / "frontend").mkdir(parents=True)

    filler = "\n".join(f"def helper_{i}(n: int) -> int:\n    return n + {i}\n" for i in range(45))
    (repo / "backend" / "billing.py").write_text(
        filler
        + "\ndef charge_card(amount: float, currency: str = 'USD') -> bool:\n"
        + "    return amount > 0\n",
        encoding="utf-8",
    )
    (repo / "backend" / "invoice.py").write_text(
        "from .billing import charge_card\n\n"
        "def finalize_invoice(total: float) -> bool:\n"
        "    return charge_card(total, currency='USD')\n",
        encoding="utf-8",
    )
    (repo / "frontend" / "ui.py").write_text("def render_badge():\n    return '<ok/>'\n", encoding="utf-8")

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()

    suffix = uuid.uuid4().hex[:6]
    a1 = f"agent-ctx-{suffix}"
    a2 = f"agent-fresh-{suffix}"

    c1 = ProxyProcess(a1, store, env={"MESI_REPO_ROOT": str(repo), "MESI_REDIS_URL": "none"})
    await c1.start()
    try:
        # 1. Scoped bus_guide + tombstone recording
        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 201,
                "method": "tools/call",
                "params": {
                    "name": "bus_guide",
                    "arguments": {
                        "msg": "backend currency invariant",
                        "fact_key": "backend/currency",
                        "fact_val": "always pass currency str",
                        "scope_glob": "backend/**",
                    },
                },
            }
        )
        assert (c1.recv())["result"]["isError"] is False

        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 202,
                "method": "tools/call",
                "params": {
                    "name": "bus_guide",
                    "arguments": {
                        "msg": "frontend rule",
                        "fact_key": "frontend/theme",
                        "fact_val": "cyan badge",
                        "scope_glob": "frontend/**",
                    },
                },
            }
        )
        assert (c1.recv())["result"]["isError"] is False

        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 203,
                "method": "tools/call",
                "params": {
                    "name": "bus_tombstone",
                    "arguments": {
                        "summary": "Never call charge_card with None currency",
                        "error_sig": "TypeError: invalid_currency_none",
                        "rel_path": "backend/billing.py",
                    },
                },
            }
        )
        assert (c1.recv())["result"]["isError"] is False

        # 2. Claim lease then invoke bus_context
        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 204,
                "method": "tools/call",
                "params": {
                    "name": "bus_intent",
                    "arguments": {"file": "backend/billing.py", "symbol": "charge_card", "plan": "refactor"},
                },
            }
        )
        assert (c1.recv())["result"]["isError"] is False

        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 205,
                "method": "tools/call",
                "params": {
                    "name": "bus_context",
                    "arguments": {
                        "query": "charge_card finalize_invoice",
                        "seed_files": ["backend/billing.py"],
                        "token_budget": 950,
                    },
                },
            }
        )
        ctx_resp = c1.recv()
        assert ctx_resp is not None
        assert ctx_resp["result"]["resultType"] == "complete"
        assert ctx_resp["result"]["isError"] is False
        ctx_text = ctx_resp["result"]["content"][0]["text"]
        assert "charge_card" in ctx_text
        assert "finalize_invoice" in ctx_text
        assert "backend/currency" in ctx_text
        assert "frontend/theme" not in ctx_text
        assert ctx_resp["result"]["_meta"]["tokens_used"] <= 950
        assert ctx_resp["result"]["_meta"]["tokens_saved_est"] > 0

        # 3. bus_partition divides target files cleanly
        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 206,
                "method": "tools/call",
                "params": {
                    "name": "bus_partition",
                    "arguments": {
                        "target_files": ["backend/billing.py", "backend/invoice.py", "frontend/ui.py"],
                        "num_agents": 2,
                    },
                },
            }
        )
        part_resp = c1.recv()
        part_data = json.loads(part_resp["result"]["content"][0]["text"])
        assert part_data["status"] == "PARTITIONED"
        clusters = part_data["clusters"]
        assert set(clusters["agent-1"]) | set(clusters["agent-2"]) == {
            "backend/billing.py",
            "backend/invoice.py",
            "frontend/ui.py",
        }
        assert set(clusters["agent-1"]).isdisjoint(set(clusters["agent-2"]))

        # 4. bus_handoff compiles <800-token capsule and transfers lease to agent-fresh
        c1.send(
            {
                "jsonrpc": "2.0",
                "id": 207,
                "method": "tools/call",
                "params": {
                    "name": "bus_handoff",
                    "arguments": {
                        "summary": "Added currency param spec to billing.py",
                        "next_step": "Update tests in backend/invoice.py",
                        "target_agent": a2,
                    },
                },
            }
        )
        ho_resp = c1.recv()
        ho_data = json.loads(ho_resp["result"]["content"][0]["text"])
        assert ho_data["status"] == "HANDOFF_COMPILED"
        assert ho_data["tokens_est"] < 800
        assert "backend/billing.py:charge_card" in ho_data["capsule"]["transferred_leases"]
    finally:
        c1.stop()

    # 5. Fresh replacement agent boots, receives capsule on Turn 1, keeps transferred lease,
    #    and gets [IMMUNE_TOMBSTONE] when an upstream tool throws matching error!
    assert await store.redis.get(store.key("lease", "backend/billing.py", "charge_card")) == a2
    c2 = ProxyProcess(a2, store, env={"MESI_REPO_ROOT": str(repo), "MESI_REDIS_URL": "none"})
    await c2.start()
    try:
        # First call can write to transferred leased file without LEASE_CONFLICT and gets capsule hydration
        c2.send(
            {
                "jsonrpc": "2.0",
                "id": 301,
                "method": "tools/call",
                "params": {
                    "name": "write_file",
                    "arguments": {
                        "file": "backend/billing.py",
                        "simulate_error": "TypeError: invalid_currency_none in charge_card",
                    },
                },
            }
        )
        err_resp = c2.recv()
        assert err_resp is not None
        joined = "\n".join(c["text"] for c in err_resp["result"]["content"] if c.get("type") == "text")
        assert "[COLD_START_REGISTER_DUMP]" in joined
        assert "HANDOFF_CAPSULES:" in joined
        assert "Update tests in backend/invoice.py" in joined
        assert "[IMMUNE_TOMBSTONE]" in joined
        assert "invalid_currency_none" in joined
    finally:
        c2.stop()
        await store.close()


@pytest.mark.asyncio
async def test_proxy_breakpoint_pause_and_resume(tmp_path):
    """Paused agent holds tools/call until Mission Control clears pause flag."""
    repo = tmp_path / "pause_repo"
    repo.mkdir()
    (repo / "mod.py").write_text("def x(): pass\n", encoding="utf-8")

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()
    agent_id = f"agent-brk-{uuid.uuid4().hex[:6]}"
    await store.set_agent_paused(agent_id, True)

    client = ProxyProcess(agent_id, store, env={"MESI_REPO_ROOT": str(repo), "MESI_REDIS_URL": "none"})
    await client.start()
    try:
        client.send(
            {
                "jsonrpc": "2.0",
                "id": 901,
                "method": "tools/call",
                "params": {"name": "read_file", "arguments": {"file": "mod.py"}},
            }
        )
        # Keep a single reader task so resuming does not race two threads on stdout.readline()
        recv_task = asyncio.create_task(asyncio.to_thread(client.recv))
        done, _pending = await asyncio.wait({recv_task}, timeout=0.45)
        assert not done, "Expected tools/call to stay paused while breakpoint is active"

        # Resume in store -> single pending read unblocks immediately
        await store.set_agent_paused(agent_id, False)
        resp = await asyncio.wait_for(recv_task, timeout=2.0)
        assert resp is not None
        assert resp["id"] == 901
    finally:
        client.stop()
        await store.close()


@pytest.mark.asyncio
async def test_proxy_context_hydration_multiread_handoff_heartbeat_and_cpg_sync(tmp_path):
    """Covers bus_context Turn-1 hydration, read_multiple_files, transferred-lease heartbeat, and write CPG sync."""
    import io

    repo = tmp_path / "proxy_v2_fixes"
    repo.mkdir()
    (repo / "a.py").write_text("def alpha():\n    return 1\n", encoding="utf-8")
    (repo / "b.py").write_text("def beta():\n    return 2\n", encoding="utf-8")
    (repo / "c.py").write_text("def gamma():\n    return 3\n", encoding="utf-8")

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()
    agent_id = f"agent-hb-ho-{uuid.uuid4().hex[:6]}"
    store.upsert_fact("arch/global", "keep interfaces stable", author="lead")
    store.save_capsule("cap_init", "lead", agent_id, "Refactored a.py", "Check b.py", {})
    await store.invalidate_peer(agent_id, "b.py", "beta", "def beta():", "def beta(x):")
    await store.invalidate_peer(agent_id, "c.py", "gamma", "def gamma():", "def gamma(x):")
    # Simulate transferred lease waiting for `agent_id` before proxy boots
    await store.acquire_lease("b.py", "beta", agent_id, ttl_ms=350)

    r_fd, w_fd = os.pipe()
    stdin_reader = os.fdopen(r_fd, "r", encoding="utf-8")
    stdin_writer = os.fdopen(w_fd, "w", encoding="utf-8")
    stdout_buf = io.StringIO()

    proxy = MesiProxy(
        [sys.executable, str(MOCK_SERVER)],
        agent_id,
        store,
        stdin=stdin_reader,
        stdout=stdout_buf,
        repo_root=repo,
        heartbeat_interval=0.1,
        lease_ttl_ms=350,
    )
    run_task = asyncio.create_task(proxy.run())
    try:
        await asyncio.sleep(0.35)
        # 1. Calling bus_context on Turn 1 hydrates [COLD_START_REGISTER_DUMP] & HANDOFF_CAPSULES
        ctx_res = await proxy._handle_virtual_tool(
            "bus_context", {"query": "alpha", "seed_files": ["a.py"], "token_budget": 1200}
        )
        assert proxy._hydrated is True
        assert "[COLD_START_REGISTER_DUMP]" in ctx_res["_raw_text"]
        assert "HANDOFF_CAPSULES:" in ctx_res["_raw_text"]
        assert "Check b.py" in ctx_res["_raw_text"]

        # 2. Heartbeat renewed the handoff-transferred lease past its 350ms TTL!
        await asyncio.sleep(0.45)
        assert await store.redis.get(store.key("lease", "b.py", "beta")) == agent_id

        # 3. read_multiple_files tracks & clears ALL paths in `paths` list while preserving c.py
        req_multi = {
            "jsonrpc": "2.0",
            "id": 401,
            "method": "tools/call",
            "params": {
                "name": "read_multiple_files",
                "arguments": {"paths": [str(repo / "a.py"), str(repo / "b.py")]},
            },
        }
        assert await proxy._intercept_request(req_multi) is None
        assert agent_id in await store.get_readers("a.py")
        assert agent_id in await store.get_readers("b.py")
        await proxy._intercept_response(
            {"jsonrpc": "2.0", "id": 401, "result": {"content": [{"type": "text", "text": "ok"}]}},
            req_meta={"is_read": True, "is_write": False, "file_paths": ["a.py", "b.py"]},
        )
        assert await store.get_file_invalidations(agent_id, "b.py") == []
        assert await store.get_file_invalidations(agent_id, "c.py") != []

        # 4. Successful write response immediately updates CPG without watcher
        (repo / "a.py").write_text(
            "def alpha():\n    return 1\n\ndef brand_new_symbol_xyz(x: int) -> int:\n    return x\n",
            encoding="utf-8",
        )
        await proxy._intercept_response(
            {"jsonrpc": "2.0", "id": 402, "result": {"content": [{"type": "text", "text": "wrote"}]}},
            req_meta={"is_read": False, "is_write": True, "file_paths": ["a.py"]},
        )
        follow_ctx = await proxy._handle_virtual_tool(
            "bus_context", {"query": "brand_new_symbol_xyz", "token_budget": 1000}
        )
        assert "brand_new_symbol_xyz" in follow_ctx["_raw_text"]
    finally:
        stdin_writer.close()
        await asyncio.wait_for(run_task, timeout=5.0)
        stdin_reader.close()
        await store.close()
