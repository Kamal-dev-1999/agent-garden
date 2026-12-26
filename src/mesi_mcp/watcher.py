"""MESI-MCP OS + Tree-sitter AST watcher."""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
from pathlib import Path
from typing import Callable

from tree_sitter import Parser

import tree_sitter_language_pack as tslp
from watchfiles import awatch

# Allow running as a script: python src\mesi_mcp\watcher.py ...
if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from mesi_mcp.store import BusStore
else:
    from .store import BusStore

SUPPORTED_EXTENSIONS = {".py", ".ts", ".js", ".rs"}
EXTENSION_TO_LANGUAGE = {
    ".py": "python",
    ".ts": "typescript",
    ".js": "javascript",
    ".rs": "rust",
}
IGNORE_DIRS = {".git", "node_modules", ".venv", "venv", "__pycache__", ".next", "dist", "build"}


def _is_ignored(path: Path) -> bool:
    return any(part in IGNORE_DIRS for part in path.parts)


def _is_supported_source(path: Path) -> bool:
    name = path.name.lower()
    if name.endswith(".min.js"):
        return False
    return path.suffix.lower() in SUPPORTED_EXTENSIONS


def extract_signatures(file_path: Path) -> dict[str, tuple[str, str]]:
    """Extract top-level symbol signature headers from a source file.

    Returns a mapping of symbol name -> (signature_header_line, sig_hash).
    Only the first line (signature header) of each AST node is hashed so
    internal body edits do not trigger false-positive invalidations.
    """
    if not _is_supported_source(file_path):
        return {}

    language_name = EXTENSION_TO_LANGUAGE[file_path.suffix.lower()]
    try:
        language = tslp.get_language(language_name)
    except Exception:
        return {}

    try:
        source = file_path.read_bytes()
    except OSError:
        return {}

    parser = Parser(language)
    tree = parser.parse(source)

    results: dict[str, tuple[str, str]] = {}
    root = tree.root_node

    # Top-level declaration node types per language.
    top_level_types = {
        "function_definition",
        "class_definition",
        "function_declaration",
        "interface_declaration",
        "function_item",
        "struct_item",
    }

    def walk(node) -> None:
        if node.type in top_level_types:
            # Signature header = first line of the node's source span.
            start_line = node.start_point[0]
            first_line = source.splitlines()[start_line] if start_line < len(source.splitlines()) else b""
            header = first_line.decode("utf-8", errors="replace").strip()
            sig_hash = hashlib.sha256(header.encode("utf-8")).hexdigest()[:16]
            # Symbol name: first child that is an identifier.
            name = _extract_symbol_name(node)
            if name:
                results[name] = (header, sig_hash)
        for child in node.children:
            walk(child)

    walk(root)
    return results


def _extract_symbol_name(node) -> str | None:
    """Extract the symbol name from a top-level declaration node."""
    for child in node.children:
        if child.type in {"identifier", "type_identifier"}:
            return child.text.decode("utf-8", errors="replace")
    return None


async def run_watcher(
    repo_root: str | Path,
    store: BusStore,
    lease_holder: str | None = None,
    poll_interval: float = 0.2,
) -> None:
    """Run the filesystem watcher loop.

    On signature mutation of a top-level symbol:
      - Update mesi:sym:{rel_path}:{symbol} with new hash + signature.
      - For every peer reader (except the lease holder), write old->new diff
        into mesi:invalid:{peer}.
      - Publish AST_SIG_CHANGED event to stream:bus:events.
    """
    repo_root = Path(repo_root).resolve()
    # Track previous hashes per (rel_path, symbol).
    previous: dict[tuple[str, str], str] = {}

    # Seed baseline from all existing files so the first change after startup
    # is detected as a mutation rather than a first sighting.
    for root, dirs, files in os.walk(repo_root):
        dirs[:] = [d for d in dirs if d not in IGNORE_DIRS]
        for fname in files:
            path = Path(root) / fname
            if not _is_supported_source(path):
                continue
            try:
                rel_path = path.relative_to(repo_root).as_posix()
            except ValueError:
                continue
            for symbol, (header, sig_hash) in extract_signatures(path).items():
                previous[(rel_path, symbol)] = sig_hash
                await store.write_symbol(rel_path, symbol, sig_hash, header)

    async for changes in awatch(str(repo_root), debounce=200):
        for change_type, file_path in changes:
            path = Path(file_path).resolve()
            if _is_ignored(path) or not _is_supported_source(path):
                continue

            try:
                rel_path = path.relative_to(repo_root).as_posix()
            except ValueError:
                continue

            sigs = extract_signatures(path)
            for symbol, (header, sig_hash) in sigs.items():
                track_key = (rel_path, symbol)
                old_hash = previous.get(track_key)
                if old_hash is None:
                    # First sighting: record baseline, no invalidation.
                    previous[track_key] = sig_hash
                    await store.write_symbol(rel_path, symbol, sig_hash, header)
                    continue

                if old_hash == sig_hash:
                    continue  # No signature change.

                # Signature mutated: fetch old signature for the diff.
                old_sym = await store.read_symbol(rel_path, symbol)
                old_sig = old_sym.get("signature", "") if old_sym else ""

                # Update the symbol record.
                await store.write_symbol(rel_path, symbol, sig_hash, header)
                previous[track_key] = sig_hash

                # Look up active lease holder dynamically, falling back to lease_holder param.
                active_holder = await store.redis.get(f"mesi:lease:{rel_path}:{symbol}")
                effective_holder = active_holder or lease_holder

                # Invalidate all peer readers except the lease holder.
                readers = await store.get_readers(rel_path)
                for peer in readers:
                    if peer == effective_holder:
                        continue
                    await store.invalidate_peer(peer, rel_path, symbol, old_sig, header)

                # Publish AST_SIG_CHANGED event.
                await store.publish_event(
                    "AST_SIG_CHANGED",
                    {
                        "rel_path": rel_path,
                        "symbol": symbol,
                        "old_sig": old_sig,
                        "new_sig": header,
                        "agent_id": effective_holder or "watcher",
                    },
                )


def main() -> None:
    """CLI entry point: python -m mesi_mcp.watcher [repo_root] [lease_holder]"""
    repo_root = sys.argv[1] if len(sys.argv) > 1 else "."
    lease_holder = sys.argv[2] if len(sys.argv) > 2 else None
    resolved_root = Path(repo_root).resolve()

    async def _run() -> None:
        store = BusStore()
        await store.connect()
        print(
            f"[mesi-watcher] watching {resolved_root}",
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
