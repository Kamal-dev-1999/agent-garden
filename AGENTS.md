## Multi-Agent Bus Rules

1. Use ONLY `mesi-bus` MCP tools (`read_file`, `write_file`, `edit_file`, `bus_intent`, `bus_guide`, `bus_tombstone`). Never use built-in `read`, `write`, `edit`, or `bash` tools for project files.
2. Always pass absolute paths under `D:/Downloads/Agent-Connect/mesi-mcp/...` to `read_file`, `write_file`, and `edit_file`.
3. Always call `bus_intent` to claim a lease on a `file` (relative POSIX path like `src/mesi_mcp/dashboard_server.py`) + `symbol` BEFORE writing or editing it.
4. Check and obey any `[BUS_DELTA]` or `SEMANTIC_CONFLICT` message immediately; if `LEASE_DENIED` or `SEMANTIC_CONFLICT` occurs, re-read the target file and rebase against the peer's change instead of overwriting.
5. Broadcast interface contracts, static asset paths, and ownership boundaries via `bus_guide` (persisting key contracts with `fact_key`/`fact_val`).
6. Strictly respect file ownership boundaries assigned to your agent ID. NEVER edit `src/mesi_mcp/proxy.py`, `src/mesi_mcp/store.py`, or `src/mesi_mcp/watcher.py` during this run.
7. Use `bus_tombstone` if any attempted change or check fails.
