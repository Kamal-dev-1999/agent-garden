"""Unit & integration tests for the Local Code Property Graph (CPG) + DSA algorithms."""

from __future__ import annotations

import asyncio
from pathlib import Path
import time

import pytest

from mesi_mcp.graph import (
    CodePropertyGraph,
    estimate_tokens,
    extract_file_signatures,
)
from mesi_mcp.store import BusStore
from mesi_mcp.watcher import run_watcher


def test_multiline_ast_signatures_across_languages(tmp_path: Path) -> None:
    """Extracts multi-line signatures for Python, TypeScript/TSX, JavaScript, and Rust."""
    py_file = tmp_path / "billing.py"
    py_file.write_text(
        '@trace\n'
        'async def compute_invoice(\n'
        '    amount: float,\n'
        '    currency: str = "USD",\n'
        ') -> float:\n'
        '    return amount * 1.1\n\n'
        'class LedgerService(BaseService):\n'
        '    def record(self, tx_id: str) -> bool:\n'
        '        return True\n',
        encoding="utf-8",
    )
    py_sigs = extract_file_signatures(py_file)
    assert "compute_invoice" in py_sigs
    assert "currency: str" in py_sigs["compute_invoice"][0]
    assert "-> float" in py_sigs["compute_invoice"][0]
    assert "LedgerService" in py_sigs
    assert "LedgerService.record" in py_sigs

    # Body-only edit must keep sig_hash invariant; multi-line return type change must mutate hash
    old_hash = py_sigs["compute_invoice"][1]
    py_file.write_text(
        '@trace\n'
        'async def compute_invoice(\n'
        '    amount: float,\n'
        '    currency: str = "USD",\n'
        ') -> float:\n'
        '    return amount * 2.0\n',
        encoding="utf-8",
    )
    assert extract_file_signatures(py_file)["compute_invoice"][1] == old_hash

    py_file.write_text(
        '@trace\n'
        'async def compute_invoice(\n'
        '    amount: float,\n'
        '    currency: str = "EUR",\n'
        ') -> float:\n'
        '    return amount * 2.0\n',
        encoding="utf-8",
    )
    assert extract_file_signatures(py_file)["compute_invoice"][1] != old_hash

    ts_file = tmp_path / "policy.ts"
    ts_file.write_text(
        'export interface OriginConfig {\n'
        '  allowlist: string[];\n'
        '  strict: boolean;\n'
        '}\n'
        'export type Role = "admin" | "viewer";\n'
        'export const checkAccess = async (\n'
        '  origin: string,\n'
        '  cfg: OriginConfig,\n'
        '): Promise<boolean> => {\n'
        '  return cfg.allowlist.includes(origin);\n'
        '};\n',
        encoding="utf-8",
    )
    ts_sigs = extract_file_signatures(ts_file)
    assert {"OriginConfig", "Role", "checkAccess"} <= set(ts_sigs.keys())
    assert "strict: boolean" in ts_sigs["OriginConfig"][0]
    assert "Promise<boolean>" in ts_sigs["checkAccess"][0]

    js_file = tmp_path / "audit.js"
    js_file.write_text(
        'exports.auditOrigin = (origin, ok) => {\n'
        '  return { origin, ok };\n'
        '};\n',
        encoding="utf-8",
    )
    js_sigs = extract_file_signatures(js_file)
    assert "auditOrigin" in js_sigs

    # Minified JS/MJS bundles must be skipped by CPG indexer
    min_mjs = tmp_path / "pdf.worker.min.mjs"
    min_mjs.write_text("export function bundledWorker(x) { return x; }\n", encoding="utf-8")
    assert extract_file_signatures(min_mjs) == {}

    rs_file = tmp_path / "lib.rs"
    rs_file.write_text(
        'pub struct Wallet { pub cents: u64 }\n'
        'impl Wallet {\n'
        '    pub fn deposit(&mut self, amt: u64) -> u64 { self.cents + amt }\n'
        '}\n',
        encoding="utf-8",
    )
    rs_sigs = extract_file_signatures(rs_file)
    assert "Wallet" in rs_sigs
    assert "Wallet.deposit" in rs_sigs


@pytest.mark.asyncio
async def test_reverse_bfs_blast_radius_invalidation(tmp_path: Path) -> None:
    """2-hop reverse BFS invalidates transitive callers/importers while skipping unrelated files."""
    repo = tmp_path / "repo"
    (repo / "lib").mkdir(parents=True)
    (repo / "api").mkdir(parents=True)

    cors = repo / "lib" / "cors.py"
    auth = repo / "lib" / "auth.py"
    routes = repo / "api" / "routes.py"
    unrelated = repo / "api" / "health.py"

    cors.write_text("def is_origin_allowed(origin: str) -> bool:\n    return True\n", encoding="utf-8")
    auth.write_text(
        "from .cors import is_origin_allowed\n\n"
        "def verify_request(origin: str) -> bool:\n"
        "    return is_origin_allowed(origin)\n",
        encoding="utf-8",
    )
    routes.write_text(
        "from lib.auth import verify_request\n\n"
        "def handle_upload(origin: str) -> str:\n"
        "    return 'ok' if verify_request(origin) else 'deny'\n",
        encoding="utf-8",
    )
    unrelated.write_text("def ping() -> str:\n    return 'pong'\n", encoding="utf-8")

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()
    try:
        # Simulate peers reading different layers of the dependency chain
        await store.add_reader("lib/cors.py", "agent-direct")
        await store.add_reader("lib/auth.py", "agent-1hop")
        await store.add_reader("lib/cors.py", "agent-2hop")
        await store.add_reader("api/routes.py", "agent-2hop")
        await store.add_reader("api/health.py", "agent-unrelated")
        await store.acquire_lease("lib/cors.py", "is_origin_allowed", "agent-editor")

        watcher_task = asyncio.create_task(run_watcher(repo, store))
        try:
            await asyncio.sleep(0.6)
            # Mutate signature of hop-0 function while holding lease
            cors.write_text(
                "def is_origin_allowed(origin: str, strict: bool = True) -> bool:\n"
                "    return bool(origin and strict)\n",
                encoding="utf-8",
            )

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if await store.redis.hgetall(store.key("invalid", "agent-2hop")):
                    break
                await asyncio.sleep(0.05)

            assert await store.get_file_invalidations("agent-direct", "lib/cors.py") != []
            inv_1hop = await store.get_file_invalidations("agent-1hop", "lib/auth.py")
            inv_2hop = await store.get_file_invalidations("agent-2hop", "api/routes.py")
            assert inv_1hop, "1-hop dependent reader must be invalidated"
            assert inv_2hop, "2-hop transitive caller reader must be invalidated"
            assert "affects lib/auth.py" in inv_1hop[0][1]
            assert "affects api/routes.py" in inv_2hop[0][1]
            assert await store.redis.hgetall(store.key("invalid", "agent-unrelated")) == {}
            assert await store.redis.hgetall(store.key("invalid", "agent-editor")) == {}
        finally:
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_ppr_bus_context_budget_and_token_savings(tmp_path: Path) -> None:
    """bus_context slices target code + neighbor signatures within strict token_budget (>70% savings)."""
    repo = tmp_path / "big_repo"
    (repo / "src").mkdir(parents=True)

    # Create bloated modules where brute-force reading wastes thousands of tokens
    filler = "\n".join(
        f"def unused_helper_{i}(x: int) -> int:\n    return x + {i}\n" for i in range(60)
    )
    (repo / "src" / "policy.py").write_text(
        filler
        + "\ndef is_origin_allowed(origin: str, strict: bool = False) -> bool:\n"
        + "    return origin.startswith('https://')\n",
        encoding="utf-8",
    )
    (repo / "src" / "middleware.py").write_text(
        "from .policy import is_origin_allowed\n\n"
        + filler
        + "\ndef cors_guard(req_origin: str) -> bool:\n"
        + "    return is_origin_allowed(req_origin, strict=True)\n",
        encoding="utf-8",
    )
    (repo / "src" / "handler.py").write_text(
        "from .middleware import cors_guard\n\n"
        + filler
        + "\ndef serve_request(req_origin: str) -> int:\n"
        + "    return 200 if cors_guard(req_origin) else 403\n",
        encoding="utf-8",
    )

    store = BusStore(redis_url="none", repo_root=repo)
    await store.connect()
    try:
        store.upsert_fact("security/cors", "strict mode must be true in prod", author="architect", scope_glob="src/**")
        store.upsert_fact("unrelated/ui", "button color is cyan", author="ui-dev", scope_glob="frontend/**")
        store.add_tombstone("Do not regex-match origin suffixes", "SPOOF_BYPASS", rel_path="src/policy.py")

        cpg = CodePropertyGraph(repo, conn=store.sqlite)
        stats = cpg.build_or_refresh()
        assert stats["files_indexed"] == 3
        assert stats["nodes"] > 100

        res = cpg.query_context(
            query="is_origin_allowed cors_guard",
            seed_files=["src/policy.py"],
            token_budget=900,
            store=store,
        )
        assert res["tokens_used"] <= 900
        assert res["tokens_saved_est"] > 0
        # Achieved >70% reduction compared to reading all involved raw files
        assert res["tokens_used"] < 0.30 * res["raw_tokens_est"]
        ctx = res["context_markdown"]
        assert "is_origin_allowed" in ctx
        assert "cors_guard" in ctx
        assert "security/cors" in ctx
        assert "unrelated/ui" not in ctx
        assert "SPOOF_BYPASS" in ctx

        # Tight budget compliance still strictly enforced
        tight = cpg.query_context("is_origin_allowed", seed_files=["src/policy.py"], token_budget=220, store=store)
        assert tight["tokens_used"] <= 220
        assert estimate_tokens(tight["context_markdown"]) == tight["tokens_used"]
    finally:
        await store.close()


def test_min_cut_task_partitioning_disjoint(tmp_path: Path) -> None:
    """partition_tasks yields disjoint agent file ownership sets keeping coupled clusters together."""
    repo = tmp_path / "part_repo"
    repo.mkdir()

    # Cluster 1: billing_a <-> billing_b
    (repo / "billing_a.py").write_text("from .billing_b import calc_tax\ndef invoice(): return calc_tax()\n", encoding="utf-8")
    (repo / "billing_b.py").write_text("def calc_tax(): return 10\n", encoding="utf-8")
    # Cluster 2: auth_a <-> auth_b
    (repo / "auth_a.py").write_text("from .auth_b import check_jwt\ndef login(): return check_jwt()\n", encoding="utf-8")
    (repo / "auth_b.py").write_text("def check_jwt(): return True\n", encoding="utf-8")
    # Cluster 3: standalone health.py
    (repo / "health.py").write_text("def status(): return 'ok'\n", encoding="utf-8")

    cpg = CodePropertyGraph(repo)
    try:
        cpg.build_or_refresh()
        files = ["billing_a.py", "billing_b.py", "auth_a.py", "auth_b.py", "health.py"]
        parts = cpg.partition_tasks(files, num_agents=3)
        assert set(parts.keys()) == {"agent-1", "agent-2", "agent-3"}
        assigned = [f for flist in parts.values() for f in flist]
        assert len(assigned) == len(files)
        assert set(assigned) == set(files)

        # Verify connected clusters stay unsplit when #components == num_agents
        buckets_sets = [set(v) for v in parts.values()]
        assert {"billing_a.py", "billing_b.py"} in buckets_sets
        assert {"auth_a.py", "auth_b.py"} in buckets_sets
        assert {"health.py"} in buckets_sets
    finally:
        cpg.close()


def test_graph_zero_hit_repo_map_incoming_edges_and_dataclass_schemas(tmp_path: Path) -> None:
    """Zero-hit query_context surfaces REPO_MAP_FALLBACK; update_file heals incoming edges; dataclasses hash fields."""
    repo = tmp_path / "schema_repo"
    repo.mkdir()
    schema_py = repo / "models.py"
    svc_py = repo / "service.py"

    schema_py.write_text(
        "from dataclasses import dataclass\n"
        "from pydantic import BaseModel\n\n"
        "@dataclass\n"
        "class OrderRow:\n"
        "    order_id: str\n"
        "    qty: int = 1\n\n"
        "class PaymentCfg(BaseModel):\n"
        "    currency: str\n",
        encoding="utf-8",
    )
    # Deliberately imports a symbol `calc_discount` BEFORE `models.py` defines it!
    svc_py.write_text(
        "from models import calc_discount\n\n"
        "def price_order(v: float) -> float:\n"
        "    return calc_discount(v)\n",
        encoding="utf-8",
    )

    cpg = CodePropertyGraph(repo)
    try:
        cpg.build_or_refresh()
        old_sigs = extract_file_signatures(schema_py)
        assert "OrderRow" in old_sigs and "PaymentCfg" in old_sigs
        assert "qty: int = 1" in old_sigs["OrderRow"][0]
        assert "currency: str" in old_sigs["PaymentCfg"][0]

        # Zero-hit query falls back to top highest-degree REPO_MAP_FALLBACK within budget
        fb = cpg.query_context("completely_absent_xyz_symbol", token_budget=400)
        assert fb["tokens_used"] <= 400
        assert "## REPO_MAP_FALLBACK" in fb["context_markdown"]
        assert fb["nodes_included"]

        # Mutate dataclass field AND define `calc_discount` in models.py
        schema_py.write_text(
            "from dataclasses import dataclass\n"
            "from pydantic import BaseModel\n\n"
            "@dataclass\n"
            "class OrderRow:\n"
            "    order_id: str\n"
            "    qty: float = 1.0\n\n"
            "class PaymentCfg(BaseModel):\n"
            "    currency: str\n"
            "    strict: bool = True\n\n"
            "def calc_discount(v: float) -> float:\n"
            "    return v * 0.9\n",
            encoding="utf-8",
        )
        new_sigs = extract_file_signatures(schema_py)
        assert new_sigs["OrderRow"][1] != old_sigs["OrderRow"][1]
        assert new_sigs["PaymentCfg"][1] != old_sigs["PaymentCfg"][1]

        # Incrementally updating models.py MUST re-resolve service.py's incoming CALLS/IMPORTS edges!
        cpg.update_file("models.py")
        blast = cpg.blast_radius("models.py", symbol="calc_discount", max_hops=2)
        assert any(h["rel_path"] == "service.py" for h in blast)
    finally:
        cpg.close()
