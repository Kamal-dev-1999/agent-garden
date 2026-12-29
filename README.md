# MESI-MCP & Swarm Studio

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

**Stop concurrent AI coding agents from overwriting each other, burning tokens on whole-file reads, and editing against stale code.**

`mesi-mcp` is a local-first **Code Property Graph (CPG)** context engine, **MESI cache-coherency MCP proxy**, **Tree-sitter AST blast-radius watcher**, and **Swarm Studio** orchestrator for running multiple AI coding agents (**OpenCode**, **Claude Code**, **Cursor**, or any stdio MCP client) concurrently on one repository—**with Redis or in zero-dependency Embedded SQLite mode**.

Inspired by **CPU MESI cache-coherency** (`Modified / Exclusive / Shared / Invalidated`), it wraps any upstream MCP filesystem server via stdio, intercepts tool traffic cleanly, slices surgical graph context instead of entire files, and preempts stale or conflicting writes before disk corruption occurs.

---

## Why MESI-MCP?

When multiple autonomous coding agents run simultaneously on a shared codebase, they hit four structural failure modes:

1. **Silent stale-signature overwrites:** Agent A modifies `compute_invoice(amount, currency)` while Agent B writes callers against the signature it read 20 seconds earlier.
2. **Duplicate work & file collisions:** Uncoordinated agents gravitate toward the same central entry files (`app.py`, `index.ts`, `README.md`).
3. **Cold-start amnesia & token bloat:** Reading entire files wastes context windows, while fresh or swapped agents repeat dead ends peers already hit.
4. **Rate-limit storms & blind execution:** Unpaced multi-agent runs slam provider HTTP `429` limits simultaneously with no live visibility, concurrency pacing, or mid-flight intervention.

### Architecture (v2)

```mermaid
flowchart LR
  A1["Agent 1 (OpenCode / Claude)"] <-->|stdio MCP| P1["mesi_mcp.proxy (write-gate + CPG)"]
  A2["Agent 2 (OpenCode / Claude)"] <-->|stdio MCP| P2["mesi_mcp.proxy (write-gate + CPG)"]
  P1 & P2 <--> FS["Upstream MCP (@modelcontextprotocol/server-filesystem)"]
  P1 & P2 <--> CPG[("Tree-sitter CPG\nPPR slicing · min-cut partitioning")]
  P1 & P2 <--> HOT[("Hot Bus Plane\nRedis OR Embedded SQLite WAL")]
  P1 & P2 <--> COLD[("Cold Plane (.mesi/state.db)\nWAL_INVARIANTS · TOMBSTONES_FTS · CAPSULES")]
  W["mesi_mcp.watcher (AST + BFS)"] -->|watches .py .ts .tsx .js .jsx .rs| FS
  W -->|2-hop blast-radius invalidation| HOT
  D["Swarm Studio (:8765)"] <-->|WS + orchestrator| HOT & COLD & A1 & A2
```

### Core Capabilities

- **Surgical `bus_context` Graph Slicing (`graph.py`):** Builds a Tree-sitter Code Property Graph (`DEFINES`, `CALLS`, `INHERITS`, `IMPORTS`, `TESTS`) across Python, TypeScript/TSX, JavaScript/JSX, and Rust (including `@dataclass`, `BaseModel`, `TypedDict`, and `NamedTuple` schema fields). Uses Personalized PageRank to return target symbol bodies plus 1–2 hop neighbor signatures, glob-scoped WAL facts, and FTS5 failure warnings inside `token_budget` (with `## REPO_MAP_FALLBACK` when zero seeds match).
- **2-Hop Blast-Radius AST Preemption (`watcher.py` & `proxy.py`):** Tracks file readers (`read*`, `read_multiple_files`, `bus_context`). When a signature mutates—or a symbol/file is deleted—`watcher.py` invalidates direct and downstream 2-hop dependents while skipping self-invalidation for the active lease holder (exact symbol, `*`, or outer class). Stale writes fail fast with `SEMANTIC_CONFLICT` until the agent re-reads.
- **Atomic Edit Leases & Auto-Heartbeat (`store.py` & `proxy.py`):** `bus_intent` claims a 30s exclusive lease (`_ACQUIRE_LEASE_LUA` in Redis or lock-protected SQLite). Conflicting writes return `LEASE_CONFLICT` (`isError: true`). A background heartbeat renews active leases while agents stay alive and cleans up on exit.
- **Zero-Poll `[BUS_DELTA]` & Immune Tombstones:** Routine MCP responses silently prepend unread `INTENT`, `GUIDANCE`, `AST_SIG_CHANGED`, `MESI_INVALIDATE`, and `HANDOFF` events plus FTS5-matched `[IMMUNE_TOMBSTONE]` failure warnings on tool errors or cold start.
- **Disjoint Partitioning & Session Handoffs:** `bus_partition` runs min-cut clustering across target files to assign non-overlapping agent scopes; `bus_handoff` compiles a `<800`-token Execution Capsule and transfers or releases leases cleanly (which the receiving agent's heartbeat picks up automatically).
- **Zero-Redis Embedded Mode & Multi-Repo Isolation:** Runs against Redis (`127.0.0.1:6379`, RESP2) or automatically falls back to `EmbeddedSqliteBusBackend` inside `<repo>/.mesi/state.db` (`MESI_REDIS_URL=none` to force embedded mode). All bus keys and event streams are workspace-hashed (`compute_repo_hash`) so multiple repositories never bleed state.
- **Swarm Studio & Rate-Limit Governance (`dashboard_server.py` & `orchestrator.py`):** Launch `1–8` `--standalone` OpenCode agents from the browser with per-provider concurrency caps, launch stagger, `429` exponential backoff cooldowns, circuit breaker, cross-provider fallback model rotation, live pause/resume breakpoints, and **Operator Injection** (`POST /api/guide`).

---

## Prerequisites

Install on your laptop:

- **Python `3.11+`** and **[`uv`](https://docs.astral.sh/uv/)**
- **Node.js + `npx`** (for `@modelcontextprotocol/server-filesystem`)
- **OpenCode CLI** (or another stdio MCP coding agent such as Claude Code)
- **Redis** on `127.0.0.1:6379` *(optional — omit Redis or set `MESI_REDIS_URL=none` to run in Zero-Redis Embedded SQLite mode)*

---

## Quick Start (Laptop Setup)

### 1. Clone & install dependencies

```bash
git clone https://github.com/Kamal-dev-1999/mesi-agents.git
cd mesi-agents
uv sync
```

### 2. Choose Bus Mode (Redis or Zero-Redis Embedded)

**Option A — Zero-Redis Embedded Mode (simplest):** No database daemon needed; `BusStore` automatically creates and shares `<repo>/.mesi/state.db` in SQLite WAL mode across proxy, watcher, and dashboard. To force embedded mode explicitly:

```powershell
# PowerShell
$env:MESI_REDIS_URL = "none"
```

```bash
# macOS / Linux
export MESI_REDIS_URL=none
```

**Option B — Local Redis Hot Plane (recommended for highest throughput):**

```bash
docker compose up -d
# or: redis-server --save "" --appendonly no --bind 127.0.0.1 --port 6379
redis-cli -h 127.0.0.1 -p 6379 ping
# PONG
```

### 3. Launch Swarm Studio

```bash
uv run python -m mesi_mcp.dashboard_server --host 127.0.0.1 --port 8765
```

Open **http://127.0.0.1:8765** in your browser:

1. Click **⚡ Simulate** in the top command bar to inspect a 4-second live multi-agent lease, AST blast-radius invalidation, and rebase demo with zero LLM calls.
2. Under **Swarm Launcher**, click **Browse** (or paste any local repository path) and click **Check**.
   - Keep **Auto-init MCP config** checked to create or cleanly merge `opencode.json` (`mcp.servers["mesi-bus"]`, preserving existing config keys) and create `AGENTS.md` if absent.
   - Keep **Sync AST watcher** checked to point `mesi_mcp.watcher` at that workspace.
3. Choose agent count (`1–8`), expand **Rate-Limit Guard & Pacing** or **Customize Individual Agent Slots** if needed, optionally enter a **Swarm Objective**, and click **Launch Agents**.
4. Monitor and steer live across four tabs:
   - **Communication Graph:** Live agent-to-agent edges, lease states, file cache cards, and clickable Inspector.
   - **Peer Sequence & Threads:** Time-ordered inter-agent sequence diagram and handoff/guidance threads.
   - **Live Console:** Per-agent real-time log tail, **Pause/Resume** breakpoints, **Relaunch**, and **Stop Agent** / **Stop All**.
   - **Locks & WAL Vault:** Active TTL-tracked leases, Cache-Line Matrix, glob-scoped **WAL Invariants**, and **Tombstones**—plus the right-rail **Operator Injection** bar to push live guidance or WAL contracts directly into agents' next `[BUS_DELTA]`.

---

## Manual CLI Setup (OpenCode `--standalone` / Claude Code)

### 1. Start the AST Watcher for your target repository

```bash
uv --directory /path/to/mesi-agents run python -m mesi_mcp.watcher /path/to/your-repo
```

### 2. Configure `opencode.json` in your target repository (OpenCode v2 schema)

Save as **UTF-8 without BOM** in `/path/to/your-repo/opencode.json`.

**Windows:**

```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "servers": {
      "mesi-bus": {
        "type": "local",
        "codemode": false,
        "command": [
          "uv",
          "--directory",
          "D:/path/to/mesi-agents",
          "run",
          "python",
          "-m",
          "mesi_mcp.proxy",
          "auto",
          "C:\\Windows\\System32\\cmd.exe",
          "/c",
          "npx",
          "--prefer-offline",
          "-y",
          "@modelcontextprotocol/server-filesystem",
          "D:/path/to/your-repo"
        ],
        "environment": {
          "MESI_REPO_ROOT": "D:/path/to/your-repo",
          "MESI_SQLITE_PATH": "D:/path/to/your-repo/.mesi/state.db"
        }
      }
    }
  }
}
```

**macOS / Linux:**

Replace `"C:\\Windows\\System32\\cmd.exe", "/c", "npx"` with `"npx"`:

```json
"command": [
  "uv",
  "--directory",
  "/path/to/mesi-agents",
  "run",
  "python",
  "-m",
  "mesi_mcp.proxy",
  "auto",
  "npx",
  "--prefer-offline",
  "-y",
  "@modelcontextprotocol/server-filesystem",
  "/path/to/your-repo"
]
```

> **Why `"auto"`?** Passing `"auto"` instructs `mesi_mcp.proxy` to resolve `MESI_AGENT_ID` from each process's environment (falling back to `agent-<pid>`), so concurrent terminals share one `opencode.json` while registering distinct bus identities.

### 3. Add `AGENTS.md` coordination rules in your target repository

```markdown
## Multi-Agent Bus Rules

1. Use ONLY `mesi-bus` MCP tools (`bus_context`, `bus_partition`, `list_directory`, `read_text_file`, `write_file`, `edit_file`, `bus_intent`, `bus_guide`, `bus_handoff`, `bus_tombstone`) for exploring, reading, and editing project files.
2. Call `bus_context` FIRST instead of reading whole files so you receive only the relevant subgraph + 1-2 hop signatures.
3. Always call `bus_intent` to claim a lease on a relative POSIX `file` path + `symbol` BEFORE editing or writing a file.
4. Obey any `[BUS_DELTA]`, `LEASE_CONFLICT`, `SEMANTIC_CONFLICT`, or `[IMMUNE_TOMBSTONE]` immediately; rebase cleanly instead of overwriting peers.
5. Use `bus_guide` (with optional `scope_glob`) to broadcast interface contracts, ownership boundaries, and progress (`fact_key` / `fact_val`). Call `bus_handoff` if approaching step/context limits.
6. Use `bus_tombstone` if an attempted change or verification fails.
```

### 4. Launch concurrent `--standalone` terminals

Pass `--standalone` in OpenCode so each terminal runs an isolated MCP proxy process with its own `MESI_AGENT_ID` instead of sharing a background daemon:

```powershell
# Terminal 1
cd D:\path\to\your-repo
Remove-Item Env:VIRTUAL_ENV -ErrorAction SilentlyContinue
$env:MESI_AGENT_ID = "agent-architect"
opencode --standalone run --auto "Call bus_partition on target files, publish ownership via bus_guide, and..."

# Terminal 2 (concurrent)
cd D:\path\to\your-repo
Remove-Item Env:VIRTUAL_ENV -ErrorAction SilentlyContinue
$env:MESI_AGENT_ID = "agent-worker"
opencode --standalone run --auto "Call bus_context first, obey peer bus_guide claims, and implement..."
```

*(Clearing `VIRTUAL_ENV` avoids `uv` virtual-environment mismatch warnings across directories.)*

### Claude Code / Generic Stdio MCP Client

```bash
claude mcp add mesi-bus --transport stdio -- \
  uv --directory /path/to/mesi-agents run python -m mesi_mcp.proxy agent-claude \
  npx --prefer-offline -y @modelcontextprotocol/server-filesystem /path/to/your-repo
```

---

## Virtual MCP Tools Exposed by `mesi-bus`

`mesi_mcp.proxy` uses JSON-RPC `id`-tracked `tools/list` interception to expose 6 virtual coordination tools alongside upstream filesystem tools:

| Tool | Args (`*` required) | Purpose |
|---|---|---|
| `bus_context` | `query*`, `seed_files`, `token_budget` (default `2500`) | Queries the Tree-sitter CPG via Personalized PageRank for a budgeted context slice (target bodies + 1–2 hop neighbor signatures + scoped `wal_facts` + `tombstones` + cold-start `HANDOFF_CAPSULES`), tracking tokens saved. |
| `bus_intent` | `file*`, `symbol*`, `plan*` | Atomically acquires a 30s auto-renewed MESI lease (`LEASE_GRANTED` or `LEASE_DENIED`) and publishes an `INTENT` event. |
| `bus_guide` | `msg*`, `target`, `fact_key`, `fact_val`, `scope_glob` | Broadcasts or targets a `GUIDANCE` message and optionally upserts a glob-scoped contract into SQLite `wal_facts` (`src/**/*.py` matches both `src/a.py` and `src/sub/b.py`). |
| `bus_tombstone` | `summary*`, `error_sig*`, `rel_path` | Records a failed debugging attempt into FTS5-indexed SQLite `tombstones` surfaced automatically as `[IMMUNE_TOMBSTONE]` warnings. |
| `bus_handoff` | `summary*`, `next_step*`, `target_agent` | Compiles a `<800`-token `Execution Capsule`, persists it in SQLite, and transfers (or releases) all held leases to `target_agent`. |
| `bus_partition` | `target_files*`, `num_agents` (default `3`), `persist_wal` (`true`) | Partitions target files into disjoint ownership clusters minimizing cross-file coupling and optionally records `partition/*` assignments in WAL. |

---

## Environment Variables & CLI Reference

| Variable / CLI | Default / Syntax | Used By | Purpose |
|---|---|---|---|
| `MESI_AGENT_ID` | `agent-<pid>` | `mesi_mcp.proxy` | Agent identity when CLI arg 1 is `"auto"` or empty. |
| `MESI_REPO_ROOT` | Last dir arg in upstream cmd | `mesi_mcp.proxy` | Normalizes Windows/POSIX file paths into repo-relative POSIX paths and enables workspace hashing. |
| `MESI_REDIS_URL` | `redis://127.0.0.1:6379` | `store.py`, `dashboard_server.py` | Redis URL (`protocol=2`); set to `none` (or `sqlite`/`embedded`/`memory`) to force Zero-Redis Embedded SQLite mode. |
| `MESI_SQLITE_PATH` | `<repo>/.mesi/state.db` | `store.py`, `dashboard_server.py` | SQLite WAL path (auto-tracks active workspace in dashboard when unset; falls back to `.mesi_wal.db` if already present). |
| `MESI_DEFAULT_REPO` | Unset (empty) | `orchestrator.py`, `dashboard_server.py` | Optional initial workspace preloaded on dashboard startup (`--repo`). |
| `MESI_LOG_DIR` | `<temp>/mesi_mcp_logs` | `orchestrator.py` | Directory for per-agent stdout/stderr logs and `watcher.log`. |
| `python -m mesi_mcp.proxy` | `<agent_id\|auto> <upstream_cmd...>` | — | Bidirectional `id`-correlated stdio MCP proxy with CPG context, write-gate, heartbeat, and pause gate. |
| `python -m mesi_mcp.watcher` | `[repo_root] [lease_holder]` | — | Tree-sitter AST + 2-hop BFS blast-radius watcher (`.py`, `.ts`, `.mts`, `.cts`, `.tsx`, `.js`, `.jsx`, `.mjs`, `.cjs`, `.rs`; filters `*.min.js`, `.mesi`, `node_modules`, `.next`, `dist`, `build`, `.venv`). |
| `python -m mesi_mcp.dashboard_server` | `[--host 127.0.0.1] [--port 8765] [--repo PATH]` | — | Launches Swarm Studio HTTP API + `/ws/live` WebSocket broadcaster. |

---

## Running Tests & Verification

```bash
redis-cli flushdb   # optional if using Redis; tests also cover Embedded SQLite mode
uv run pytest -v
uv run python smoke_test.py
```

- `uv run pytest -v` runs **55 tests** across [tests/test_graph.py](tests/test_graph.py), [tests/test_orchestrator.py](tests/test_orchestrator.py), [tests/test_proxy.py](tests/test_proxy.py), [tests/test_store.py](tests/test_store.py), and [tests/test_watcher.py](tests/test_watcher.py) covering AST extraction/blast-radius/PPR/min-cut partitioning, embedded SQLite + Lua atomic leases + namespace isolation, virtual tools + write-gate + handoff/heartbeat + pause gates, watcher deletions/filtering, rate-limit governance, and `/ws/live` broadcasting.
- `uv run python smoke_test.py` validates end-to-end Redis + proxy guarantees (`SEMANTIC_CONFLICT` preemption, zero-poll `[BUS_DELTA]` delivery, and `[COLD_START_REGISTER_DUMP]` cold-start failover).

---

## Project Layout

```text
src/mesi_mcp/
├── graph.py             # Tree-sitter Code Property Graph, Personalized PageRank bus_context, min-cut partitioner & 2-hop blast radius
├── proxy.py             # ID-correlated stdio MCP proxy, 6 virtual tools, write-gate, lease heartbeat & pause breakpoint gate
├── store.py             # Workspace-namespaced Redis/Embedded-SQLite Hot Plane + SQLite WAL Cold Plane (wal_facts, FTS5 tombstones, capsules)
├── watcher.py           # OS watch_filter + Tree-sitter signature/deletion detector & 2-hop blast-radius invalidator
├── orchestrator.py      # Standalone fleet launcher, rate-limit governor & model fallback, config merger & watcher lifecycle
├── dashboard_server.py  # FastAPI lifespan app, shared 500ms WS broadcaster & REST/control endpoints for Swarm Studio
└── ui/                  # Zero-build ES module frontend (index.html, styles.css, bus_canvas.js, app.js)
```

---

## Scope & Known Boundaries

- **MCP-layer preemption:** `SEMANTIC_CONFLICT` and `LEASE_CONFLICT` write blocks apply to file tool calls routed through `mesi-bus`. Direct edits made outside MCP still trigger `watcher.py` AST signature/deletion detection and invalidate peer readers on disk, though pre-write interception only fires on `mesi-bus` writes.
- **Heartbeat-backed leases:** Initial `bus_intent` leases carry a 30s TTL (`ttl_ms = 30000`) and are automatically extended while the owning proxy stays alive (covering transferred `bus_handoff` leases too), preventing crashed-agent deadlocks while supporting long edits.
- **Single-host local execution:** Designed for collaborating agents sharing one local filesystem and `.mesi/state.db` (plus optional local Redis on `127.0.0.1:6379`).

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.
