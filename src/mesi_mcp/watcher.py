"""MESI-MCP OS + Tree-sitter AST Watcher + Code Property Graph Updater."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
from typing import Any

from watchfiles import awatch

# Allow running as a script: python src\mesi_mcp\watcher.py ...
if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from mesi_mcp.graph import (
        CodePropertyGraph,
        EXTENSION_TO_LANGUAGE,
        IGNORE_DIRS,
        SUPPORTED_EXTENSIONS,
        extract_file_signatures,
        is_ignored_path,
        is_supported_source,
    )
    from mesi_mcp.store import BusStore
else:
    from .graph import (
        CodePropertyGraph,
        EXTENSION_TO_LANGUAGE,
        IGNORE_DIRS,
        SUPPORTED_EXTENSIONS,
        extract_file_signatures,
        is_ignored_path,
        is_supported_source,
    )
    from .store import BusStore


def _is_ignored(path: Path) -> bool:
    return is_ignored_path(path)


def _is_supported_source(path: Path) -> bool:
    return is_supported_source(path)


def _watch_filter(_change: Any, raw_path: str) -> bool:
    """Filter out IGNORE_DIRS (e.g. .mesi/, node_modules/) and unsupported files before OS events wake loop."""
    path = Path(raw_path)
    return (not _is_ignored(path)) and _is_supported_source(path)


def extract_signatures(file_path: Path) -> dict[str, tuple[str, str]]:
    """Extract symbol signature headers (including multi-line signatures) from a source file."""
    return extract_file_signatures(file_path)


async def _find_file_lease_holders(store: BusStore, rel_path: str) -> set[str]:
    holders: set[str] = set()
    prefix = store.key("lease", rel_path) + ":"
    for lkey in await store.redis.keys(f"{prefix}*"):
        val = await store.redis.get(lkey)
        if val:
            holders.add(val)
    return holders


async def _resolve_effective_holder(
    store: BusStore,
    rel_path: str,
    symbol: str,
    lease_holder: str | None = None,
) -> str | None:
    """Look up active lease holder matching symbol, wildcard `*`, or enclosing class."""
    candidates = [symbol, "*"]
    if "." in symbol:
        outer = symbol.split(".", 1)[0]
        if outer and outer not in candidates:
            candidates.append(outer)
    for cand in candidates:
        holder = await store.redis.get(store.key("lease", rel_path, cand))
        if holder:
            return holder
    return lease_holder


async def _invalidate_and_publish(
    *,
    store: BusStore,
    rel_path: str,
    symbol: str,
    old_sig: str,
    new_sig: str,
    effective_holder: str | None,
    blast_hits: list[dict[str, str]],
    deleted: bool = False,
) -> None:
    affected_files = [rel_path] + [h["rel_path"] for h in blast_hits]
    blast_paths = [h["path"] for h in blast_hits]

    target_entries: list[tuple[str, str]] = [(rel_path, "")]
    for hit in blast_hits:
        target_entries.append((hit["rel_path"], hit["path"]))

    invalidated_pairs: set[tuple[str, str]] = set()
    for target_rel, causal_path in target_entries:
        peers = await store.get_readers(target_rel)
        peers |= await _find_file_lease_holders(store, target_rel)
        for peer in peers:
            if peer == effective_holder:
                continue
            pair = (peer, target_rel)
            if pair in invalidated_pairs:
                continue
            invalidated_pairs.add(pair)
            await store.invalidate_peer(
                peer,
                target_rel,
                symbol,
                old_sig,
                new_sig,
                reason=causal_path,
                publish_notice=True,
            )

    payload: dict[str, Any] = {
        "rel_path": rel_path,
        "symbol": symbol,
        "old_sig": old_sig,
        "new_sig": new_sig,
        "agent_id": effective_holder or "watcher",
        "affected_files": affected_files,
        "blast_paths": blast_paths,
    }
    if deleted:
        payload["deleted"] = True
    await store.publish_event("AST_SIG_CHANGED", payload)


async def run_watcher(
    repo_root: str | Path,
    store: BusStore,
    lease_holder: str | None = None,
    poll_interval: float = 0.2,
) -> None:
    """Run incremental CPG indexer + Tree-sitter AST watcher + reverse-BFS invalidation loop."""
    repo_root = Path(repo_root).resolve()
    cpg = CodePropertyGraph(repo_root, conn=store.sqlite)
    cpg.build_or_refresh()

    previous: dict[tuple[str, str], str] = {}
    for node in cpg.nodes.values():
        if node.id.startswith("sym:"):
            previous[(node.rel_path, node.name)] = node.sig_hash
            await store.write_symbol(node.rel_path, node.name, node.sig_hash, node.signature)

    async for changes in awatch(
        str(repo_root), debounce=200, watch_filter=_watch_filter
    ):
        seen_paths: set[Path] = set()
        for _change_type, raw_file_path in changes:
            path = Path(raw_file_path).resolve()
            if path in seen_paths:
                continue
            seen_paths.add(path)

            if _is_ignored(path) or not _is_supported_source(path):
                continue

            try:
                rel_path = path.relative_to(repo_root).as_posix()
            except ValueError:
                continue

            # Snapshot prior symbols and reverse-BFS blast radius BEFORE mutating CPG nodes
            old_sigs = {
                node.name: (node.signature, node.sig_hash)
                for nid in list(cpg.nodes_by_file.get(rel_path, []))
                if (node := cpg.nodes.get(nid)) is not None and node.id.startswith("sym:")
            }

            if not path.is_file():
                # File deleted: gather blast radius per symbol (or file-level fallback) before removing
                file_blast = cpg.blast_radius(rel_path, symbol=None, max_hops=2)
                sym_items = list(old_sigs.items())
                if not sym_items:
                    tracked_syms = [
                        sym for (rp, sym) in list(previous.keys()) if rp == rel_path
                    ]
                    sym_items = [(sym, ("", "")) for sym in tracked_syms]
                sym_blasts = {
                    sym: (cpg.blast_radius(rel_path, symbol=sym, max_hops=2) or file_blast)
                    for sym, _ in sym_items
                }
                cpg.remove_file(rel_path)

                if not sym_items:
                    effective_holder = await _resolve_effective_holder(
                        store, rel_path, "*", lease_holder
                    )
                    if file_blast or await store.get_readers(rel_path):
                        await _invalidate_and_publish(
                            store=store,
                            rel_path=rel_path,
                            symbol="*",
                            old_sig=rel_path,
                            new_sig="<deleted>",
                            effective_holder=effective_holder,
                            blast_hits=file_blast,
                            deleted=True,
                        )
                    continue

                for sym, (old_sig, _old_h) in sym_items:
                    previous.pop((rel_path, sym), None)
                    await store.redis.delete(store.key("sym", rel_path, sym))
                    if not old_sig:
                        old_sym = await store.read_symbol(rel_path, sym)
                        old_sig = old_sym.get("signature", "") if old_sym else ""
                    effective_holder = await _resolve_effective_holder(
                        store, rel_path, sym, lease_holder
                    )
                    await _invalidate_and_publish(
                        store=store,
                        rel_path=rel_path,
                        symbol=sym,
                        old_sig=old_sig,
                        new_sig="<deleted>",
                        effective_holder=effective_holder,
                        blast_hits=sym_blasts.get(sym, file_blast),
                        deleted=True,
                    )
                continue

            pre_file_blast = cpg.blast_radius(rel_path, symbol=None, max_hops=2)
            pre_sym_blasts = {
                sym: cpg.blast_radius(rel_path, symbol=sym, max_hops=2)
                for sym in old_sigs
            }

            cpg.update_file(rel_path)

            sigs: dict[str, tuple[str, str]] = {}
            for nid in cpg.nodes_by_file.get(rel_path, []):
                node = cpg.nodes.get(nid)
                if node is not None and node.id.startswith("sym:"):
                    sigs[node.name] = (node.signature, node.sig_hash)

            # Handle symbols deleted from an existing file
            deleted_symbols = set(old_sigs) - set(sigs)
            for sym in sorted(deleted_symbols):
                old_sig, _ = old_sigs[sym]
                previous.pop((rel_path, sym), None)
                await store.redis.delete(store.key("sym", rel_path, sym))
                effective_holder = await _resolve_effective_holder(
                    store, rel_path, sym, lease_holder
                )
                await _invalidate_and_publish(
                    store=store,
                    rel_path=rel_path,
                    symbol=sym,
                    old_sig=old_sig,
                    new_sig="<deleted>",
                    effective_holder=effective_holder,
                    blast_hits=pre_sym_blasts.get(sym) or pre_file_blast,
                    deleted=True,
                )

            # Handle added or mutated symbols
            for symbol, (header, sig_hash) in sigs.items():
                track_key = (rel_path, symbol)
                old_hash = previous.get(track_key)
                if old_hash is None:
                    previous[track_key] = sig_hash
                    await store.write_symbol(rel_path, symbol, sig_hash, header)
                    continue

                if old_hash == sig_hash:
                    continue

                old_sig = old_sigs.get(symbol, ("", ""))[0]
                if not old_sig:
                    old_sym = await store.read_symbol(rel_path, symbol)
                    old_sig = old_sym.get("signature", "") if old_sym else ""

                await store.write_symbol(rel_path, symbol, sig_hash, header)
                previous[track_key] = sig_hash

                effective_holder = await _resolve_effective_holder(
                    store, rel_path, symbol, lease_holder
                )
                blast_hits = cpg.blast_radius(rel_path, symbol=symbol, max_hops=2)
                await _invalidate_and_publish(
                    store=store,
                    rel_path=rel_path,
                    symbol=symbol,
                    old_sig=old_sig,
                    new_sig=header,
                    effective_holder=effective_holder,
                    blast_hits=blast_hits,
                )


def main() -> None:
    """CLI entry point: python -m mesi_mcp.watcher [repo_root] [lease_holder]"""
    repo_root = sys.argv[1] if len(sys.argv) > 1 else "."
    lease_holder = sys.argv[2] if len(sys.argv) > 2 else None
    resolved_root = Path(repo_root).resolve()

    async def _run() -> None:
        store = BusStore(repo_root=resolved_root)
        await store.connect()
        print(
            f"[mesi-watcher] watching {resolved_root} (ns={store.repo_hash or 'default'})",
            file=sys.stderr,
            flush=True,
        )
        try:
            await run_watcher(resolved_root, store, lease_holder=lease_holder)
        finally:
            await store.close()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
