"""Unit & integration tests for the MESI-MCP AST watcher."""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import pytest
import pytest_asyncio

from mesi_mcp.store import BusStore
from mesi_mcp.watcher import extract_signatures, run_watcher


@pytest.fixture
def tmp_py_file():
    fd, path = tempfile.mkstemp(suffix=".py")
    os.close(fd)
    yield path
    os.unlink(path)


def test_extract_signatures_body_edit_no_hash_change(tmp_py_file):
    """Modifying a function body does not change its signature hash."""
    Path(tmp_py_file).write_text("def add(a, b):\n    return a + b\n")
    sigs_before = extract_signatures(Path(tmp_py_file))

    Path(tmp_py_file).write_text("def add(a, b):\n    return a - b\n")
    sigs_after = extract_signatures(Path(tmp_py_file))

    assert sigs_before == sigs_after


def test_extract_signatures_param_change_hash_changes(tmp_py_file):
    """Modifying a function's parameters changes its signature hash."""
    Path(tmp_py_file).write_text("def add(a, b):\n    return a + b\n")
    sigs_before = extract_signatures(Path(tmp_py_file))

    Path(tmp_py_file).write_text("def add(a, b, c):\n    return a + b + c\n")
    sigs_after = extract_signatures(Path(tmp_py_file))

    assert sigs_before["add"][1] != sigs_after["add"][1]


def test_extract_signatures_name_change_hash_changes(tmp_py_file):
    """Renaming a function changes its signature hash."""
    Path(tmp_py_file).write_text("def add(a, b):\n    return a + b\n")
    sigs_before = extract_signatures(Path(tmp_py_file))

    Path(tmp_py_file).write_text("def sum_two(a, b):\n    return a + b\n")
    sigs_after = extract_signatures(Path(tmp_py_file))

    assert sigs_before["add"][1] != sigs_after["sum_two"][1]


def test_extract_signatures_skips_min_js():
    """Minified .min.js bundles are ignored during signature extraction."""
    with tempfile.TemporaryDirectory() as tmpdir:
        min_js = Path(tmpdir) / "pdf-lib.min.js"
        min_js.write_text("function bundledFn(a, b) { return a + b; }\n", encoding="utf-8")
        assert extract_signatures(min_js) == {}


@pytest.mark.asyncio
async def test_run_watcher_invalidates_peer_on_signature_change():
    """run_watcher populates mesi:invalid:{peer} within 500ms on signature change."""
    tmpdir = tempfile.mkdtemp()
    target = Path(tmpdir) / "module.py"
    target.write_text("def compute(x):\n    return x * 2\n")

    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    store = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=db_path)
    await store.connect()

    try:
        # Register a mock peer reader for the file.
        await store.add_reader("module.py", "agent-b")
        # Lease holder is agent-a (the watcher's agent).
        lease_holder = "agent-a"

        watcher_task = asyncio.create_task(run_watcher(tmpdir, store, lease_holder=lease_holder))

        try:
            # Wait briefly for the watcher to establish baseline.
            await asyncio.sleep(0.5)

            # Modify the signature on disk.
            target.write_text("def compute(x, y):\n    return x * y\n")

            # Poll for invalidation within 500ms.
            deadline = asyncio.get_event_loop().time() + 0.5
            invalid = None
            while asyncio.get_event_loop().time() < deadline:
                invalid = await store.redis.hgetall("mesi:invalid:agent-b")
                if invalid:
                    break
                await asyncio.sleep(0.05)

            assert invalid, "Expected mesi:invalid:agent-b to be populated"
            assert any("compute" in k for k in invalid)
        finally:
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass
    finally:
        await store.close()
        os.unlink(db_path)
        # Clean up temp dir files.
        for f in Path(tmpdir).iterdir():
            f.unlink()
        os.rmdir(tmpdir)


@pytest.mark.asyncio
async def test_run_watcher_dynamic_lease_lookup():
    """run_watcher reads mesi:lease:{rel_path}:{symbol} dynamically when lease_holder is None."""
    tmpdir = tempfile.mkdtemp()
    target = Path(tmpdir) / "billing.py"
    target.write_text("def charge(amount):\n    return amount\n", encoding="utf-8")

    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    store = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=db_path)
    await store.connect()

    suffix = uuid.uuid4().hex[:6]
    holder_id = f"holder-{suffix}"
    peer_id = f"peer-{suffix}"

    try:
        await store.add_reader("billing.py", holder_id)
        await store.add_reader("billing.py", peer_id)
        await store.acquire_lease("billing.py", "charge", holder_id)

        watcher_task = asyncio.create_task(run_watcher(tmpdir, store))
        try:
            await asyncio.sleep(0.5)
            target.write_text("def charge(amount, currency):\n    return amount\n", encoding="utf-8")

            deadline = asyncio.get_event_loop().time() + 1.0
            peer_invalid = {}
            while asyncio.get_event_loop().time() < deadline:
                peer_invalid = await store.redis.hgetall(f"mesi:invalid:{peer_id}")
                if peer_invalid:
                    break
                await asyncio.sleep(0.05)

            assert peer_invalid, "Expected peer invalidation on signature change"
            assert any("billing.py:charge" in k for k in peer_invalid)
            assert await store.redis.hgetall(f"mesi:invalid:{holder_id}") == {}
        finally:
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass
    finally:
        await store.redis.delete(
            "mesi:readers:billing.py",
            "mesi:lease:billing.py:charge",
            f"mesi:invalid:{peer_id}",
            f"mesi:invalid:{holder_id}",
        )
        await store.close()
        os.unlink(db_path)
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_watch_filter_excludes_ignored_and_non_source():
    """awatch filter skips .mesi, node_modules, .next, and non-source extensions."""
    from mesi_mcp.watcher import _watch_filter

    assert _watch_filter(None, "/repo/.mesi/state.db-wal") is False
    assert _watch_filter(None, "/repo/node_modules/pkg/index.js") is False
    assert _watch_filter(None, "/repo/frontend/.next/server/app.js") is False
    assert _watch_filter(None, "/repo/README.md") is False
    assert _watch_filter(None, "/repo/public/pdf.worker.min.mjs") is False
    assert _watch_filter(None, "/repo/src/billing.py") is True
    assert _watch_filter(None, "/repo/frontend/app.tsx") is True


@pytest.mark.asyncio
async def test_watcher_outer_class_lease_and_symbol_and_file_deletion(tmp_path):
    """Class/wildcard leases prevent self-invalidation; deleted symbols and deleted files clean up and blast-invalidate."""
    repo = tmp_path / "watcher_del_repo"
    repo.mkdir()
    svc = repo / "service.py"
    caller = repo / "caller.py"
    svc.write_text(
        "class OrderSvc:\n"
        "    def submit(self, amt: int) -> int:\n"
        "        return amt\n\n"
        "def helper_old(x: int) -> int:\n"
        "    return x\n",
        encoding="utf-8",
    )
    caller.write_text(
        "from service import helper_old\n\n"
        "def run() -> int:\n"
        "    return helper_old(1)\n",
        encoding="utf-8",
    )

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()
    try:
        # agent-owner holds outer-class lease `OrderSvc` and wildcard/specific tests cleanly
        await store.acquire_lease("service.py", "OrderSvc", "agent-owner")
        await store.add_reader("service.py", "agent-owner")
        await store.add_reader("service.py", "agent-peer")
        await store.add_reader("caller.py", "agent-caller")

        watcher_task = asyncio.create_task(run_watcher(repo, store))
        try:
            await asyncio.sleep(0.55)

            # 1. Edit OrderSvc.submit while holding outer OrderSvc lease + delete helper_old
            svc.write_text(
                "class OrderSvc:\n"
                "    def submit(self, amt: int, currency: str = 'USD') -> int:\n"
                "        return amt\n",
                encoding="utf-8",
            )
            deadline = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline:
                if await store.redis.hgetall(store.key("invalid", "agent-caller")):
                    break
                await asyncio.sleep(0.05)

            # agent-owner did NOT self-invalidate on OrderSvc.submit; deleted helper_old cleared sym key & blasted caller
            owner_invs = await store.redis.hgetall(store.key("invalid", "agent-owner"))
            assert not any("OrderSvc.submit" in k for k in owner_invs)
            assert await store.read_symbol("service.py", "helper_old") == {}
            assert await store.get_file_invalidations("agent-caller", "caller.py") != []
            assert await store.get_file_invalidations("agent-peer", "service.py") != []

            # Clear caller invalidation and test full file deletion
            await store.clear_file_invalidations("agent-caller", "caller.py")
            await store.clear_file_invalidations("agent-peer", "service.py")
            svc.unlink()

            deadline2 = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline2:
                if await store.get_file_invalidations("agent-peer", "service.py"):
                    break
                await asyncio.sleep(0.05)

            assert await store.get_file_invalidations("agent-peer", "service.py") != []
            assert await store.read_symbol("service.py", "OrderSvc") == {}
        finally:
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_watcher_cli_entrypoint():
    """python -m mesi_mcp.watcher <repo_root> starts, logs to stderr, and watches files."""
    tmpdir = tempfile.mkdtemp()
    target = Path(tmpdir) / "cli_mod.py"
    target.write_text("def greet():\n    return 'hi'\n", encoding="utf-8")

    db_fd, db_path = tempfile.mkstemp(suffix=".db")
    os.close(db_fd)
    store = BusStore(redis_url="redis://127.0.0.1:6379", sqlite_path=db_path, repo_root=tmpdir)
    await store.connect()

    peer_id = f"cli-peer-{uuid.uuid4().hex[:6]}"
    await store.add_reader("cli_mod.py", peer_id)

    proc = subprocess.Popen(
        [sys.executable, "-m", "mesi_mcp.watcher", tmpdir],
        cwd=tmpdir,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    )
    try:
        await asyncio.sleep(0.9)
        assert proc.poll() is None, "Watcher exited unexpectedly"

        target.write_text("def greet(name):\n    return name\n", encoding="utf-8")
        deadline = asyncio.get_event_loop().time() + 1.5
        invalid = {}
        while asyncio.get_event_loop().time() < deadline:
            invalid = await store.redis.hgetall(store.key("invalid", peer_id))
            if invalid:
                break
            await asyncio.sleep(0.05)

        assert invalid, "Expected CLI watcher to populate mesi:invalid for peer"
        assert any("cli_mod.py:greet" in k for k in invalid)
    finally:
        proc.terminate()
        out, err = proc.communicate(timeout=5)
        assert out == ""
        assert "[mesi-watcher]" in err
        await store.redis.delete(
            store.key("readers", "cli_mod.py"),
            store.key("invalid", peer_id),
            store.key("sym", "cli_mod.py", "greet"),
            store.stream_key,
        )
        await store.close()
        os.unlink(db_path)
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_watch_filter_excludes_ignored_and_non_source():
    """awatch filter skips .mesi, node_modules, .next, and non-source extensions."""
    from mesi_mcp.watcher import _watch_filter

    assert _watch_filter(None, "/repo/.mesi/state.db-wal") is False
    assert _watch_filter(None, "/repo/node_modules/pkg/index.js") is False
    assert _watch_filter(None, "/repo/frontend/.next/server/app.js") is False
    assert _watch_filter(None, "/repo/README.md") is False
    assert _watch_filter(None, "/repo/public/pdf.worker.min.mjs") is False
    assert _watch_filter(None, "/repo/src/billing.py") is True
    assert _watch_filter(None, "/repo/frontend/app.tsx") is True


@pytest.mark.asyncio
async def test_watcher_outer_class_lease_and_symbol_and_file_deletion(tmp_path):
    """Class/wildcard leases prevent self-invalidation; deleted symbols and deleted files clean up and blast-invalidate."""
    repo = tmp_path / "watcher_del_repo"
    repo.mkdir()
    svc = repo / "service.py"
    caller = repo / "caller.py"
    svc.write_text(
        "class OrderSvc:\n"
        "    def submit(self, amt: int) -> int:\n"
        "        return amt\n\n"
        "def helper_old(x: int) -> int:\n"
        "    return x\n",
        encoding="utf-8",
    )
    caller.write_text(
        "from service import helper_old\n\n"
        "def run() -> int:\n"
        "    return helper_old(1)\n",
        encoding="utf-8",
    )

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()
    try:
        # agent-owner holds outer-class lease `OrderSvc` and wildcard/specific tests cleanly
        await store.acquire_lease("service.py", "OrderSvc", "agent-owner")
        await store.add_reader("service.py", "agent-owner")
        await store.add_reader("service.py", "agent-peer")
        await store.add_reader("caller.py", "agent-caller")

        watcher_task = asyncio.create_task(run_watcher(repo, store))
        try:
            await asyncio.sleep(0.55)

            # 1. Edit OrderSvc.submit while holding outer OrderSvc lease + delete helper_old
            svc.write_text(
                "class OrderSvc:\n"
                "    def submit(self, amt: int, currency: str = 'USD') -> int:\n"
                "        return amt\n",
                encoding="utf-8",
            )
            deadline = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline:
                if await store.redis.hgetall(store.key("invalid", "agent-caller")):
                    break
                await asyncio.sleep(0.05)

            # agent-owner did NOT self-invalidate on OrderSvc.submit; deleted helper_old cleared sym key & blasted caller
            owner_invs = await store.redis.hgetall(store.key("invalid", "agent-owner"))
            assert not any("OrderSvc.submit" in k for k in owner_invs)
            assert await store.read_symbol("service.py", "helper_old") == {}
            assert await store.get_file_invalidations("agent-caller", "caller.py") != []
            assert await store.get_file_invalidations("agent-peer", "service.py") != []

            # Clear caller invalidation and test full file deletion
            await store.clear_file_invalidations("agent-caller", "caller.py")
            await store.clear_file_invalidations("agent-peer", "service.py")
            svc.unlink()

            deadline2 = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline2:
                if await store.get_file_invalidations("agent-peer", "service.py"):
                    break
                await asyncio.sleep(0.05)

            assert await store.get_file_invalidations("agent-peer", "service.py") != []
            assert await store.read_symbol("service.py", "OrderSvc") == {}
        finally:
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass
    finally:
        await store.close()
