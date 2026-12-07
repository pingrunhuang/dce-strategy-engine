"""Reproduce TapGateway.connect() through its initial ping/readiness checks.

Usage: uv run python scripts/tap_ping.py [--host HOST] [--timeout-ms 10000]
Only sends ping; does not start strategies or register market-data subscriptions.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import time
import uuid

from dotenv import load_dotenv
import zmq


ENGINE_ROOT = Path(__file__).resolve().parents[1]


def env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value.strip())
    except ValueError:
        print(f"Invalid integer env var {name}={value!r}; using {default}", flush=True)
        return default


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=ENGINE_ROOT / ".env")
    parser.add_argument("--host", help="Override TAP_PROXY_HOST")
    parser.add_argument("--pub-port", type=int, help="Override TAP_PROXY_PUB_PORT")
    parser.add_argument("--rep-port", type=int, help="Override TAP_PROXY_REP_PORT")
    parser.add_argument("--timeout-ms", type=int, help="Override TAP_PROXY_COMMAND_TIMEOUT_MS")
    args = parser.parse_args(argv)
    # Match engine precedence: existing process environment wins over .env.
    load_dotenv(args.env_file, override=False)
    if args.host is None:
        args.host = os.getenv("TAP_PROXY_HOST", "127.0.0.1")
    for field, name, default in (
        ("pub_port", "TAP_PROXY_PUB_PORT", 5575),
        ("rep_port", "TAP_PROXY_REP_PORT", 5576),
        ("timeout_ms", "TAP_PROXY_COMMAND_TIMEOUT_MS", 10_000),
    ):
        if getattr(args, field) is None:
            setattr(args, field, env_int(name, default))
    if not args.host.strip():
        parser.error("host must not be empty")
    if not all(1 <= port <= 65535 for port in (args.pub_port, args.rep_port)):
        parser.error("ports must be between 1 and 65535")
    if args.timeout_ms <= 0:
        parser.error("timeout-ms must be positive")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    print(f"[TAP] env file: {args.env_file} (exists={args.env_file.is_file()})", flush=True)
    print(
        f"[TAP] Connecting to TAP Proxy PUB={args.host}:{args.pub_port} "
        f"REP={args.host}:{args.rep_port}; timeout={args.timeout_ms} ms",
        flush=True,
    )
    started = time.monotonic()
    context = zmq.Context()
    try:
        # Match the gateway's SUB-before-REQ setup. A successful ping only
        # verifies REP; it does not prove that PUB market data is flowing.
        with context.socket(zmq.SUB) as sub, context.socket(zmq.REQ) as command:
            sub.setsockopt(zmq.LINGER, 0)
            command.setsockopt(zmq.LINGER, 0)
            for topic in ("status.TAP", "errors.TAP", "marketdata.TAP.",
                          "orders.", "trades.", "account.", "positions."):
                sub.setsockopt_string(zmq.SUBSCRIBE, topic)
            sub.connect(f"tcp://{args.host}:{args.pub_port}")
            command.connect(f"tcp://{args.host}:{args.rep_port}")
            request = {"action": "ping", "request_id": uuid.uuid4().hex}
            print(f"[TAP] Request: {json.dumps(request)}", flush=True)
            started = time.monotonic()
            command.send_json(request)
            if not command.poll(args.timeout_ms):
                raise TimeoutError("TAP Proxy command timed out: ping")
            response = command.recv_json()
            elapsed_ms = (time.monotonic() - started) * 1000
            print(f"[TAP] Reply received in {elapsed_ms:.1f} ms:", flush=True)
            print(json.dumps(response, ensure_ascii=False, indent=2), flush=True)
            if not isinstance(response, dict):
                raise RuntimeError("TAP Proxy response must be a JSON object")
            version = int(response.get("schema_version", 0) or 0)
            if version > 1:
                raise RuntimeError(f"unsupported TAP Proxy schema_version={version}")
            if response.get("status") != "ok":
                error = response.get("error") or {}
                raise RuntimeError(
                    f"TAP Proxy command failed: ping: {error.get('message') or 'unknown error'}"
                )
            data = response.get("data")
            if not isinstance(data, dict):
                raise RuntimeError("TAP Proxy ping data must be a JSON object")
            if not data.get("ready"):
                raise RuntimeError("TAP Proxy transport is online but TAP session is not ready")
            if not data.get("database_ready"):
                raise RuntimeError("TAP Proxy trade database is not ready")
            print("[TAP] PASS: startup ping, TAP readiness and database checks passed.", flush=True)
            print("[TAP] PUB market-data delivery was not tested.", flush=True)
            return 0
    except Exception as exc:
        elapsed_ms = (time.monotonic() - started) * 1000
        print(f"[TAP] Proxy connection failed: {exc} (elapsed={elapsed_ms:.1f} ms)", flush=True)
        if isinstance(exc, TimeoutError):
            print(
                "[TAP] No reply: check REP reachability, the proxy command thread and database. "
                "This alone does not prove the container is stopped.",
                flush=True,
            )
        return 1
    finally:
        context.term()


if __name__ == "__main__":
    sys.exit(main())
