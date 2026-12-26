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
    assert await store.acquire_lease("src/foo.py", "bar", "agent-a") is True
    assert await store.acquire_lease("src/foo.py", "bar", "agent-b") is False
    # Re-entrant renewal by the same agent succeeds.
    assert await store.acquire_lease("src/foo.py", "bar", "agent-a") is True


@pytest.mark.asyncio
async def test_drain_delta_cursor_and_filtering(store):
    """drain_delta advances cursor, filters self-events and other-agent targets."""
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


@pytest.mark.asyncio
async def test_drain_delta_invalidations(store):
    """drain_delta returns and clears mesi:invalid entries."""
    await store.invalidate_peer("agent-a", "src/foo.py", "bar", "old", "new")
    delta = await store.drain_delta("agent-a")
    assert "[MESI_INVALIDATE]" in delta
    assert "src/foo.py:bar" in delta
    # Invalidations cleared after drain.
    delta2 = await store.drain_delta("agent-a")
    assert "[MESI_INVALIDATE]" not in delta2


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
