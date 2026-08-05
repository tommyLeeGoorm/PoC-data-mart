#!/usr/bin/env python3
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, Optional


def load_server_config(server_name: str) -> Dict[str, Any]:
    config_path = Path.home() / ".mcp.json"
    if not config_path.exists():
        raise FileNotFoundError(f"MCP config not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as f:
        config = json.load(f)

    servers = config.get("mcpServers", {})
    if server_name not in servers:
        available = ", ".join(sorted(servers.keys())) or "(none)"
        raise KeyError(f"Server '{server_name}' not found. Available: {available}")

    server = servers[server_name]
    if "command" not in server:
        raise ValueError(f"Server '{server_name}' has no command")
    return server


def write_message(stdin, payload: Dict[str, Any]) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    header = f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
    stdin.write(header)
    stdin.write(body)
    stdin.flush()


def read_message(stdout) -> Dict[str, Any]:
    headers: Dict[str, str] = {}

    while True:
        line = stdout.readline()
        if not line:
            raise RuntimeError("Server closed stdout while reading headers")
        # Some servers emit LF-only separators while others use CRLF.
        if line in (b"\r\n", b"\n"):
            break

        decoded = line.decode("ascii", errors="replace").strip()
        if decoded == "":
            break
        if ":" not in decoded:
            continue
        key, value = decoded.split(":", 1)
        headers[key.strip().lower()] = value.strip()

    if "content-length" not in headers:
        raise RuntimeError("Missing Content-Length header")

    length = int(headers["content-length"])
    body = stdout.read(length)
    if len(body) != length:
        raise RuntimeError(f"Expected {length} bytes, got {len(body)}")

    return json.loads(body.decode("utf-8"))


def send_request(proc: subprocess.Popen, req_id: int, method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    request: Dict[str, Any] = {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": method,
    }
    if params is not None:
        request["params"] = params

    write_message(proc.stdin, request)

    while True:
        msg = read_message(proc.stdout)

        # Ignore notifications from server.
        if "id" not in msg:
            continue

        if msg.get("id") != req_id:
            # Ignore out-of-order responses for this minimal client.
            continue

        return msg


def send_notification(proc: subprocess.Popen, method: str, params: Optional[Dict[str, Any]] = None) -> None:
    notification: Dict[str, Any] = {
        "jsonrpc": "2.0",
        "method": method,
    }
    if params is not None:
        notification["params"] = params
    write_message(proc.stdin, notification)


def build_env(extra_env: Dict[str, str]) -> Dict[str, str]:
    env = os.environ.copy()
    env.update({k: str(v) for k, v in extra_env.items()})
    return env


def run_client(server_name: str, mode: str, tool_name: Optional[str], tool_args: Optional[str]) -> int:
    server = load_server_config(server_name)
    command = server["command"]
    args = server.get("args", [])
    env = build_env(server.get("env", {}))

    proc = subprocess.Popen(
        [command, *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )

    try:
        init_resp = send_request(
            proc,
            1,
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "local-stdio-client", "version": "0.1.0"},
            },
        )
        if "error" in init_resp:
            print(json.dumps(init_resp, ensure_ascii=False, indent=2))
            return 1

        send_notification(proc, "notifications/initialized")

        if mode == "list-tools":
            resp = send_request(proc, 2, "tools/list", {})
            print(json.dumps(resp, ensure_ascii=False, indent=2))
            return 0 if "error" not in resp else 1

        if mode == "call-tool":
            if not tool_name:
                raise ValueError("tool_name is required for call-tool mode")
            parsed_args: Dict[str, Any] = {}
            if tool_args:
                parsed_args = json.loads(tool_args)
            resp = send_request(
                proc,
                3,
                "tools/call",
                {
                    "name": tool_name,
                    "arguments": parsed_args,
                },
            )
            print(json.dumps(resp, ensure_ascii=False, indent=2))
            return 0 if "error" not in resp else 1

        raise ValueError(f"Unsupported mode: {mode}")
    finally:
        try:
            proc.terminate()
        except Exception:
            pass
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()


def main() -> int:
    parser = argparse.ArgumentParser(description="Minimal MCP stdio client for local servers")
    parser.add_argument("--server", required=True, help="mcpServers key from ~/.mcp.json")
    parser.add_argument("--mode", choices=["list-tools", "call-tool"], required=True)
    parser.add_argument("--tool", help="Tool name for call-tool mode")
    parser.add_argument("--args", help="JSON object string for tool arguments")
    args = parser.parse_args()

    try:
        return run_client(args.server, args.mode, args.tool, args.args)
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
