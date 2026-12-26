"""MESI-MCP Transparent MCP Multiplexer Proxy."""

from __future__ import annotations

import asyncio
import json
import os
import posixpath
import subprocess
import sys
from pathlib import Path
from typing import Any

# Allow running as a script: python src\mesi_mcp\proxy.py ...
if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mesi_mcp.store import BusStore

VIRTUAL_TOOL_NAMES = {"bus_intent", "bus_guide", "bus_tombstone"}

VIRTUAL_TOOLS = [
    {
        "name": "bus_intent",
        "description": "Broadcast an editing intent and acquire a 30s exclusive MESI lease.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "file": {"type": "string"},
                "symbol": {"type": "string"},
                "plan": {"type": "string"},
            },
            "required": ["file", "symbol", "plan"],
        },
    },
    {
        "name": "bus_guide",
        "description": "Publish a guidance message to peer agents; optionally upsert a WAL fact.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "msg": {"type": "string"},
                "target": {"type": "string"},
                "fact_key": {"type": "string"},
                "fact_val": {"type": "string"},
            },
            "required": ["msg"],
        },
    },
    {
        "name": "bus_tombstone",
        "description": "Persist a failed debugging attempt (tombstone) to the SQLite Cold Plane.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "summary": {"type": "string"},
                "error_sig": {"type": "string"},
            },
            "required": ["summary", "error_sig"],
        },
    },
]

WRITE_TOOL_KEYWORDS = ("write", "edit")
READ_TOOL_KEYWORDS = ("read",)


class MesiProxy:
    """Bidirectional stdio JSON-RPC 2.0 multiplexer between host agent and upstream MCP server.

    The proxy reads host messages from ``stdin``, forwards upstream-bound requests to the
    upstream subprocess, intercepts responses, and writes results back to ``stdout``.
    All diagnostics go to ``stderr`` to keep stdout pure for JSON-RPC framing.
    """

    def __init__(
        self,
        upstream_cmd: list[str],
        agent_id: str,
        store: BusStore,
        stdin: Any = None,
        stdout: Any = None,
        repo_root: str | Path | None = None,
    ) -> None:
        self.upstream_cmd = upstream_cmd
        self.agent_id = agent_id
        self.store = store
        self._stdin = stdin if stdin is not None else sys.stdin
        self._stdout = stdout if stdout is not None else sys.stdout
        self._proc: subprocess.Popen | None = None
        self._hydrated = False
        self._repo_root = self._resolve_repo_root(repo_root)
        self._pending_requests: dict[Any, str] = {}

    def _resolve_repo_root(self, repo_root: str | Path | None) -> Path | None:
        """Resolve repository root from explicit arg, MESI_REPO_ROOT env var, or last cmd arg."""
        if repo_root is not None:
            return Path(repo_root).resolve()
        env_root = os.environ.get("MESI_REPO_ROOT", "").strip()
        if env_root:
            return Path(env_root).resolve()
        if self.upstream_cmd:
            last_arg = self.upstream_cmd[-1]
            try:
                if Path(last_arg).is_dir():
                    return Path(last_arg).resolve()
            except OSError:
                pass
        return None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        """Spawn the upstream MCP server process."""
        self._proc = subprocess.Popen(
            self.upstream_cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=sys.stderr,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )

    def _log(self, message: str) -> None:
        """Write diagnostics strictly to stderr (stdout reserved for JSON-RPC)."""
        print(message, file=sys.stderr, flush=True)

    def _send_to_host(self, message: dict[str, Any]) -> None:
        """Write a JSON-RPC message back to the host agent on stdout."""
        assert self._stdout is not None
        self._stdout.write(json.dumps(message) + "\n")
        self._stdout.flush()

    def _send_to_upstream(self, message: dict[str, Any]) -> None:
        """Forward a JSON-RPC request to the upstream MCP server."""
        assert self._proc is not None and self._proc.stdin is not None
        self._proc.stdin.write(json.dumps(message) + "\n")
        self._proc.stdin.flush()

    def _recv_from_upstream(self) -> str | None:
        """Read a JSON-RPC response line from the upstream MCP server."""
        assert self._proc is not None and self._proc.stdout is not None
        line = self._proc.stdout.readline()
        if not line:
            return None
        return line.rstrip("\n")

    # ------------------------------------------------------------------
    # Virtual tool routing
    # ------------------------------------------------------------------
    async def _handle_virtual_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name == "bus_intent":
            file_path = self._extract_file_path(arguments)
            if file_path is None:
                file_path = self._normalize_path(arguments["file"])
            symbol = arguments["symbol"]
            plan = arguments["plan"]
            granted = await self.store.acquire_lease(file_path, symbol, self.agent_id)
            if granted:
                await self.store.publish_event(
                    "INTENT",
                    {"file": file_path, "symbol": symbol, "plan": plan, "agent_id": self.agent_id},
                )
                return {"status": "LEASE_GRANTED", "file": file_path, "symbol": symbol}
            holder = await self.store.redis.get(f"mesi:lease:{file_path}:{symbol}")
            return {
                "status": "LEASE_DENIED",
                "file": file_path,
                "symbol": symbol,
                "holder": holder,
            }

        if name == "bus_guide":
            msg = arguments["msg"]
            target = arguments.get("target")
            fact_key = arguments.get("fact_key")
            fact_val = arguments.get("fact_val")
            if fact_key is not None and fact_val is not None:
                self.store.upsert_fact(fact_key, fact_val, author=self.agent_id)
            await self.store.publish_event(
                "GUIDANCE",
                {"msg": msg, "target": target, "agent_id": self.agent_id},
            )
            return {"status": "GUIDANCE_PUBLISHED", "agent_id": self.agent_id}

        if name == "bus_tombstone":
            summary = arguments["summary"]
            error_sig = arguments["error_sig"]
            self.store.add_tombstone(summary, error_sig)
            return {"status": "TOMBSTONE_RECORDED"}

        raise ValueError(f"Unknown virtual tool: {name}")

    # ------------------------------------------------------------------
    # Request interception
    # ------------------------------------------------------------------
    def _is_read_tool(self, name: str) -> bool:
        return any(k in name.lower() for k in READ_TOOL_KEYWORDS)

    def _is_write_tool(self, name: str) -> bool:
        return any(k in name.lower() for k in WRITE_TOOL_KEYWORDS)

    def _normalize_path(self, raw_path: str) -> str:
        """Normalize a file path into a relative POSIX path when possible."""
        cleaned = raw_path.strip()
        if not cleaned:
            return ""
        posix_raw = cleaned.replace("\\", "/")
        if self._repo_root is not None:
            p = Path(posix_raw)
            candidate = p.resolve() if p.is_absolute() else (self._repo_root / p).resolve()
            try:
                return candidate.relative_to(self._repo_root).as_posix()
            except ValueError:
                pass
        return posixpath.normpath(posix_raw)

    def _extract_file_path(self, arguments: dict[str, Any]) -> str | None:
        for key in ("file", "file_path", "path", "filename"):
            if key in arguments and isinstance(arguments[key], str):
                normalized = self._normalize_path(arguments[key])
                return normalized or None
        return None

    async def _intercept_request(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Return a response dict if handled locally (virtual tool), or None to forward."""
        if message.get("method") != "tools/call":
            return None
        params = message.get("params", {}) or {}
        name = params.get("name", "")
        arguments = params.get("arguments", {}) or {}

        if name in VIRTUAL_TOOL_NAMES:
            result = await self._handle_virtual_tool(name, arguments)
            return {
                "jsonrpc": "2.0",
                "id": message.get("id"),
                "result": {
                    "resultType": "complete",
                    "content": [{"type": "text", "text": json.dumps(result)}],
                    "isError": result.get("status") == "LEASE_DENIED",
                },
            }

        # Upstream tool call: apply interception rules.
        if self._is_write_tool(name):
            file_path = self._extract_file_path(arguments)
            if file_path:
                invalid_key = f"mesi:invalid:{self.agent_id}"
                entries = await self.store.redis.hgetall(invalid_key)
                matching = [
                    (field, diff)
                    for field, diff in entries.items()
                    if field.rsplit(":", 1)[0] == file_path
                ]
                if matching:
                    await self.store.redis.hdel(
                        invalid_key, *[field for field, _ in matching]
                    )
                    sigs = "; ".join(f"{f}={d}" for f, d in matching)
                    return {
                        "jsonrpc": "2.0",
                        "id": message.get("id"),
                        "result": {
                            "resultType": "complete",
                            "content": [
                                {
                                    "type": "text",
                                    "text": f"SEMANTIC_CONFLICT: stale signatures for {file_path}: {sigs}",
                                }
                            ],
                            "isError": True,
                        },
                    }

        if self._is_read_tool(name):
            file_path = self._extract_file_path(arguments)
            if file_path:
                await self.store.add_reader(file_path, self.agent_id)

        return None

    # ------------------------------------------------------------------
    # Response interception
    # ------------------------------------------------------------------
    async def _intercept_response(self, response: dict[str, Any]) -> dict[str, Any]:
        """Prepend Cold-Start Register Dump (first call) and [BUS_DELTA]."""
        result = response.get("result")
        if not isinstance(result, dict):
            return response
        content: list[Any] = result.get("content", []) or []

        # Cold-Start hydration on first successful tool call.
        if not self._hydrated:
            dump = self.store.build_register_dump(self.agent_id)
            content.insert(0, {"type": "text", "text": dump})
            self._hydrated = True

        # Delta piggybacking on every tool call response.
        delta = await self.store.drain_delta(self.agent_id)
        if delta:
            content.insert(0, {"type": "text", "text": delta})

        result["content"] = content

        return response

    def _intercept_tools_list(self, response: dict[str, Any]) -> dict[str, Any]:
        """Append virtual tool definitions to tools/list response."""
        result = response.get("result")
        if isinstance(result, dict):
            tools = result.get("tools", [])
            existing_names = {t.get("name") for t in tools if isinstance(t, dict)}
            for vt in VIRTUAL_TOOLS:
                if vt["name"] not in existing_names:
                    tools.append(vt)
            result["tools"] = tools
        return response

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------
    async def _read_host_line(self, loop: asyncio.AbstractEventLoop) -> str | None:
        """Read one line from the host stdin (blocking, run in executor)."""
        line = await loop.run_in_executor(None, self._stdin.readline)
        if not line:
            return None
        return line.rstrip("\n")

    async def _read_upstream_line(self, loop: asyncio.AbstractEventLoop) -> str | None:
        """Read one line from upstream stdout (blocking, run in executor)."""
        return await loop.run_in_executor(None, self._recv_from_upstream)

    async def _host_to_upstream(self, loop: asyncio.AbstractEventLoop) -> None:
        """Read host JSON-RPC messages, handle local tools, and forward upstream requests."""
        try:
            while True:
                line = await self._read_host_line(loop)
                if line is None:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    self._log(f"WARNING: invalid JSON from host: {line[:80]}")
                    continue

                if not isinstance(message, dict):
                    self._log(f"WARNING: non-object JSON-RPC message from host: {line[:80]}")
                    continue

                # Forward notifications (no "id" key) without tracking a pending response.
                if "id" not in message:
                    self._send_to_upstream(message)
                    continue

                intercepted = await self._intercept_request(message)
                if intercepted is not None:
                    self._send_to_host(intercepted)
                    continue

                method = message.get("method")
                msg_id = message.get("id")
                if isinstance(method, str) and msg_id is not None:
                    self._pending_requests[msg_id] = method
                self._send_to_upstream(message)
        finally:
            if self._proc is not None and self._proc.stdin is not None and not self._proc.stdin.closed:
                try:
                    self._proc.stdin.close()
                except OSError:
                    pass

    async def _upstream_to_host(self, loop: asyncio.AbstractEventLoop) -> None:
        """Read upstream JSON-RPC messages, correlate responses by id, and forward to host."""
        while True:
            upstream_line = await self._read_upstream_line(loop)
            if upstream_line is None:
                self._log("WARNING: upstream closed stdout")
                break
            upstream_line = upstream_line.strip()
            if not upstream_line:
                continue
            try:
                upstream_msg = json.loads(upstream_line)
            except json.JSONDecodeError:
                self._log(f"WARNING: invalid JSON from upstream: {upstream_line[:80]}")
                continue

            if not isinstance(upstream_msg, dict):
                self._log(f"WARNING: non-object JSON-RPC message from upstream: {upstream_line[:80]}")
                continue

            # Server-initiated requests/notifications have "method" and must be forwarded untouched.
            if "method" in upstream_msg:
                self._send_to_host(upstream_msg)
                continue

            resp_id = upstream_msg.get("id")
            method = self._pending_requests.pop(resp_id, None) if resp_id is not None else None
            if method == "tools/list":
                upstream_msg = self._intercept_tools_list(upstream_msg)
            elif method == "tools/call":
                upstream_msg = await self._intercept_response(upstream_msg)

            self._send_to_host(upstream_msg)

    async def run(self) -> None:
        """Run bidirectional host<->upstream tasks with id-based response correlation."""
        await self.start()
        assert self._proc is not None
        assert self._proc.stdin is not None
        assert self._proc.stdout is not None

        loop = asyncio.get_event_loop()
        host_task = asyncio.create_task(self._host_to_upstream(loop))
        upstream_task = asyncio.create_task(self._upstream_to_host(loop))

        done, _pending = await asyncio.wait(
            {host_task, upstream_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if upstream_task in done:
            if not host_task.done():
                host_task.cancel()
                try:
                    await host_task
                except asyncio.CancelledError:
                    pass
        else:
            try:
                await asyncio.wait_for(upstream_task, timeout=2.0)
            except asyncio.TimeoutError:
                upstream_task.cancel()
                try:
                    await upstream_task
                except asyncio.CancelledError:
                    pass


def _resolve_agent_id(arg: str) -> str:
    """Resolve agent ID from CLI arg (treating '' and 'auto' as unset), MESI_AGENT_ID, or PID."""
    cleaned = arg.strip()
    if cleaned == "auto":
        cleaned = ""
    return cleaned or os.environ.get("MESI_AGENT_ID", "").strip() or f"agent-{os.getpid()}"


def main() -> None:
    """CLI entry point: python -m mesi_mcp.proxy <agent_id|auto> <upstream_cmd...>"""
    if len(sys.argv) < 3:
        print("usage: python -m mesi_mcp.proxy <agent_id|auto> <upstream_cmd> [args...]", file=sys.stderr)
        sys.exit(1)
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    agent_id = _resolve_agent_id(sys.argv[1])
    upstream_cmd = sys.argv[2:]
    store = BusStore()

    async def _run() -> None:
        await store.connect()
        proxy = MesiProxy(upstream_cmd, agent_id, store)
        try:
            await proxy.run()
        finally:
            await store.close()

    asyncio.run(_run())


if __name__ == "__main__":
    main()
