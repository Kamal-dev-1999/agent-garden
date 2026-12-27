"""Lightweight mock stdio MCP server for proxy integration tests."""

from __future__ import annotations

import json
import sys


def main() -> None:
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    interleave = "--interleave" in sys.argv[1:]

    while True:
        line = sys.stdin.readline()
        if not line:
            break
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue

        # Notifications have no "id" and must not receive a response.
        if "id" not in message:
            continue

        method = message.get("method")
        msg_id = message.get("id")
        params = message.get("params", {}) or {}

        if method == "initialize":
            resp = {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {"protocolVersion": "2024-11-05", "capabilities": {}},
            }
        elif method == "ping":
            resp = {"jsonrpc": "2.0", "id": msg_id, "result": {}}
        elif method == "resources/list":
            resp = {"jsonrpc": "2.0", "id": msg_id, "result": {"resources": []}}
        elif method == "prompts/list":
            resp = {"jsonrpc": "2.0", "id": msg_id, "result": {"prompts": []}}
        elif method == "tools/list":
            if interleave:
                for extra in (
                    {"jsonrpc": "2.0", "method": "notifications/tools/list_changed"},
                    {"jsonrpc": "2.0", "id": msg_id, "method": "roots/list", "params": {}},
                ):
                    sys.stdout.write(json.dumps(extra) + "\n")
                    sys.stdout.flush()
            resp = {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "tools": [
                        {
                            "name": "read_file",
                            "description": "Read a file",
                            "inputSchema": {
                                "type": "object",
                                "properties": {"file": {"type": "string"}},
                                "required": ["file"],
                            },
                        },
                        {
                            "name": "write_file",
                            "description": "Write a file",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "file": {"type": "string"},
                                    "content": {"type": "string"},
                                },
                                "required": ["file", "content"],
                            },
                        },
                    ]
                },
            }
        elif method == "tools/call":
            name = params.get("name", "")
            arguments = params.get("arguments", {}) or {}
            file_path = (
                arguments.get("file")
                or arguments.get("file_path")
                or arguments.get("path")
                or arguments.get("filename")
                or ""
            )
            content = arguments.get("content", "")
            if arguments.get("simulate_error"):
                result = {
                    "content": [{"type": "text", "text": str(arguments["simulate_error"])}],
                    "isError": True,
                }
            elif name == "read_file":
                result = {
                    "content": [
                        {
                            "type": "text",
                            "text": f"// contents of {file_path}\n{content or 'file contents'}\n",
                        }
                    ]
                }
            elif name == "write_file":
                result = {
                    "content": [
                        {"type": "text", "text": f"Wrote {len(content)} bytes to {file_path}"}
                    ]
                }
            else:
                result = {"content": [{"type": "text", "text": f"called {name}"}]}
            resp = {"jsonrpc": "2.0", "id": msg_id, "result": result}
        else:
            resp = {
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            }

        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
