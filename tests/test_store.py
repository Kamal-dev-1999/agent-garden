"""Unit tests for the MESI-MCP BusStore storage layer."""

from __future__ import annotations

import os
import tempfile

import pytest
import pytest_asyncio

from mesi_mcp.store import BusStore


@pytest_asyncio.fixture
async def store():
    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    s = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=db_path)
    await s.connect()
    yield s
    await s.close()
    os.unlink(db_path)


@pytest.mark.asyncio
async def test_lease_acquire_and_conflict(store):
    """Agent A acquires a lease; agent B is denied; agent A re-entrantly renews."""
    try:
        assert await store.acquire_lease("src/foo.py", "bar", "agent-a") is True
        assert await store.acquire_lease("src/foo.py", "bar", "agent-b") is False
        # Re-entrant renewal by the same agent succeeds.
        assert await store.acquire_lease("src/foo.py", "bar", "agent-a") is True
    finally:
        await store.release_lease("src/foo.py", "bar", "agent-a")


@pytest.mark.asyncio
async def test_drain_delta_cursor_and_filtering(store):
    """drain_delta advances cursor, filters self-events and other-agent targets."""
    try:
        await store.acquire_lease("src/foo.py", "bar", "agent-a")

        # Publish a self-authored event (should be filtered).
        await store.publish_event("INTENT", {"agent_id": "agent-a", "msg": "self"})
        # Publish an event targeted at agent-b (should be filtered for agent-a).
        await store.publish_event("GUIDANCE", {"agent_id": "agent-b", "target": "agent-b", "msg": "for b"})
        # Publish a broadcast event (should be delivered to agent-a).
        await store.publish_event("AST_SIG_CHANGED", {"agent_id": "agent-b", "msg": "broadcast"})

        delta1 = await store.drain_delta("agent-a")
        assert "[BUS_EVENT]" in delta1
        assert "self" not in delta1
        assert "for b" not in delta1

        cursor_after_first = await store.get_cursor("agent-a")

        # Draining again with no new events yields empty.
        delta2 = await store.drain_delta("agent-a")
        assert delta2 == ""

        # New event after cursor is delivered.
        await store.publish_event("GUIDANCE", {"agent_id": "agent-b", "msg": "second"})
        delta3 = await store.drain_delta("agent-a")
        assert "second" in delta3
        assert await store.get_cursor("agent-a") != cursor_after_first
    finally:
        await store.release_lease("src/foo.py", "bar", "agent-a")
        await store.redis.delete(store.key("cursor", "agent-a"), store.stream_key)


@pytest.mark.asyncio
async def test_drain_delta_invalidations(store):
    """drain_delta emits [MESI_INVALIDATE] once without wiping mesi:invalid:{agent}."""
    await store.invalidate_peer("agent-a", "src/foo.py", "bar", "old", "new")
    delta = await store.drain_delta("agent-a")
    assert "[MESI_INVALIDATE]" in delta
    assert "src/foo.py:bar" in delta

    # Subsequent drain_delta does not repeat the already-delivered event,
    # YET persistent write-gate invalidation state remains intact until cleared for that file.
    delta2 = await store.drain_delta("agent-a")
    assert "[MESI_INVALIDATE]" not in delta2
    assert await store.get_file_invalidations("agent-a", "src/foo.py") != []

    # Clearing an unrelated file keeps src/foo.py write-gated.
    await store.clear_file_invalidations("agent-a", "src/other.py")
    assert await store.get_file_invalidations("agent-a", "src/foo.py") != []

    # Re-reading / clearing src/foo.py lifts only src/foo.py's write-gate.
    await store.clear_file_invalidations("agent-a", "src/foo.py")
    assert await store.get_file_invalidations("agent-a", "src/foo.py") == []


@pytest.mark.asyncio
async def test_wal_compaction(store):
    """Upserting the same key twice leaves exactly 1 row with the latest value."""
    store.upsert_fact("arch/invariant", "v1", "agent-a")
    store.upsert_fact("arch/invariant", "v2", "agent-b")
    rows = store.sqlite.execute("SELECT k, v, author FROM wal_facts").fetchall()
    assert len(rows) == 1
    assert rows[0][1] == "v2"
    assert rows[0][2] == "agent-b"


@pytest.mark.asyncio
async def test_build_register_dump(store):
    """build_register_dump includes facts, tombstones, and recent events."""
    store.upsert_fact("arch/invariant", "use-async", "agent-a")
    store.add_tombstone("dead-end: sync approach", "E_TIMEOUT")
    await store.publish_event("AST_SIG_CHANGED", {"agent_id": "agent-b", "msg": "sig changed"})

    dump = store.build_register_dump("agent-c")
    assert "[COLD_START_REGISTER_DUMP]" in dump
    assert "WAL_INVARIANTS:" in dump
    assert "arch/invariant = use-async" in dump
    assert "TOMBSTONES:" in dump
    assert "dead-end: sync approach" in dump
    assert "[/COLD_START_REGISTER_DUMP]" in dump


@pytest.mark.asyncio
async def test_redis_protocol_v2(store):
    """BusStore connects using RESP2 (protocol=2) to silence RESP3 fallback warnings."""
    assert store.redis.connection_pool.connection_kwargs.get("protocol") == 2


@pytest.mark.asyncio
async def test_embedded_sqlite_fallback_cross_store(tmp_path):
    """When Redis is unavailable/disabled, BusStore coordinates across instances via SQLite WAL."""
    repo = tmp_path / "embedded_repo"
    repo.mkdir()
    store_a = BusStore(redis_url="none", repo_root=repo)
    store_b = BusStore(redis_url="redis://127.0.0.1:16399", repo_root=repo)
    await store_a.connect()
    await store_b.connect()
    try:
        assert store_a.using_embedded_backend is True
        assert store_b.using_embedded_backend is True

        # Leases synchronize atomically between separate BusStore handles
        assert await store_a.acquire_lease("app.py", "run", "agent-a", ttl_ms=5000) is True
        assert await store_b.acquire_lease("app.py", "run", "agent-b", ttl_ms=5000) is False
        assert await store_b.find_conflicting_lease("app.py", "agent-b") == ("run", "agent-a")

        # Broadcast GUIDANCE arrives in peer's drain_delta; invalidations persist across drains
        await store_a.publish_event("GUIDANCE", {"agent_id": "agent-a", "msg": "contract v1"})
        await store_a.invalidate_peer("agent-b", "app.py", "run", "def run():", "def run(x):")
        delta = await store_b.drain_delta("agent-b")
        assert "contract v1" in delta
        assert "[MESI_INVALIDATE]" in delta
        assert await store_b.get_file_invalidations("agent-b", "app.py") != []

        await store_a.release_lease("app.py", "run", "agent-a")
        assert await store_b.acquire_lease("app.py", "run", "agent-b", ttl_ms=5000) is True
    finally:
        await store_a.close()
        await store_b.close()


@pytest.mark.asyncio
async def test_workspace_namespacing_isolation(tmp_path):
    """Separate repositories get distinct repo_hash namespaces and .mesi/state.db files."""
    repo_1 = tmp_path / "repo_one"
    repo_2 = tmp_path / "repo_two"
    repo_1.mkdir()
    repo_2.mkdir()
    (repo_1 / ".git").mkdir()

    s1 = BusStore(redis_url="redis://127.0.0.1:6379", repo_root=repo_1)
    s2 = BusStore(redis_url="redis://127.0.0.1:6379", repo_root=repo_2)
    await s1.connect()
    await s2.connect()
    try:
        assert s1.repo_hash != s2.repo_hash
        assert len(s1.repo_hash) == 8
        assert s1.sqlite_path.endswith(".mesi\\state.db") or s1.sqlite_path.endswith(".mesi/state.db")
        assert ".mesi/" in (repo_1 / ".gitignore").read_text(encoding="utf-8")

        assert await s1.acquire_lease("shared.py", "fn", "a1") is True
        # Same file path in a different repo is completely isolated
        assert await s2.acquire_lease("shared.py", "fn", "b1") is True
        assert await s1.redis.get(s1.key("lease", "shared.py", "fn")) == "a1"
        assert await s2.redis.get(s2.key("lease", "shared.py", "fn")) == "b1"
    finally:
        await s1.release_lease("shared.py", "fn", "a1")
        await s2.release_lease("shared.py", "fn", "b1")
        await s1.close()
        await s2.close()


@pytest.mark.asyncio
async def test_scope_glob_doublestar_and_atomic_lua_lease(store):
    """scope_glob with `/**/` matches root-level files and Redis Lua lease acquisition is atomic."""
    import asyncio
    import uuid

    store.upsert_fact("py/rule", "use typing", author="arch", scope_glob="src/**/*.py")
    assert len(store.get_latest_facts(limit=10, scope_paths=["src/app.py"])) == 1
    assert len(store.get_latest_facts(limit=10, scope_paths=["src/sub/app.py"])) == 1
    assert len(store.get_latest_facts(limit=10, scope_paths=["other/app.py"])) == 0

    suffix = uuid.uuid4().hex[:6]
    fpath = f"race_{suffix}.py"
    agents = [f"racer-{i}-{suffix}" for i in range(8)]
    try:
        results = await asyncio.gather(
            *[store.acquire_lease(fpath, "fn", aid, ttl_ms=5000) for aid in agents]
        )
        assert results.count(True) == 1
        winner = agents[results.index(True)]
        # Wildcard check in Lua denies different agent on specific symbol when wildcard held
        wfile = f"wild_{suffix}.py"
        assert await store.acquire_lease(wfile, "*", winner, ttl_ms=5000) is True
        assert await store.acquire_lease(wfile, "specific", f"other-{suffix}", ttl_ms=5000) is False
    finally:
        for a in agents:
            await store.release_lease(fpath, "fn", a)
            await store.release_lease(f"wild_{suffix}.py", "*", a)
