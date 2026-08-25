#!/usr/bin/env python3
"""
Load generator for the sync/async API demo.

Fires N requests at both /sync and /async, and -- because measuring
"time to callback" requires something to actually receive the
callback -- spins up a tiny local HTTP server to catch them.

Usage:
    python load_generator.py --host http://localhost:8000 --requests 200 --concurrency 20
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import threading
import time
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx

# ---------------------------------------------------------------------------
# Tiny local callback receiver
# ---------------------------------------------------------------------------

_callback_received_at: dict[str, float] = {}
_callback_lock = threading.Lock()


class _CallbackHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 - stdlib naming
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        try:
            import json

            data = json.loads(body)
            request_id = data.get("request_id")
            if request_id:
                with _callback_lock:
                    _callback_received_at[request_id] = time.time()
        except Exception:
            pass
        self.send_response(200)
        self.end_headers()

    def log_message(self, format: str, *args) -> None:  # silence default logging
        pass


def start_callback_server(port: int) -> HTTPServer:
    server = HTTPServer(("0.0.0.0", port), _CallbackHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


# ---------------------------------------------------------------------------
# Load generation
# ---------------------------------------------------------------------------


@dataclass
class Results:
    sync_latencies_ms: list[float] = field(default_factory=list)
    sync_success: int = 0
    sync_failure: int = 0
    async_accepted: int = 0
    async_rejected: int = 0
    async_time_to_callback_ms: list[float] = field(default_factory=list)
    async_sent_at: dict[str, float] = field(default_factory=dict)


def _percentile(data: list[float], pct: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    k = (len(s) - 1) * (pct / 100)
    f, c = int(k), min(int(k) + 1, len(s) - 1)
    if f == c:
        return s[f]
    return s[f] + (s[c] - s[f]) * (k - f)


async def _fire_sync(client: httpx.AsyncClient, host: str, results: Results, sem: asyncio.Semaphore) -> None:
    async with sem:
        start = time.perf_counter()
        try:
            resp = await client.post(f"{host}/sync", json={"text": f"load test payload {uuid.uuid4()}"})
            resp.raise_for_status()
            results.sync_success += 1
        except Exception:
            results.sync_failure += 1
        finally:
            results.sync_latencies_ms.append((time.perf_counter() - start) * 1000)


async def _fire_async(
    client: httpx.AsyncClient, host: str, callback_url: str, results: Results, sem: asyncio.Semaphore
) -> None:
    async with sem:
        try:
            resp = await client.post(
                f"{host}/async",
                json={"text": f"load test payload {uuid.uuid4()}", "callback_url": callback_url},
            )
            if resp.status_code == 202:
                results.async_accepted += 1
                request_id = resp.json()["request_id"]
                results.async_sent_at[request_id] = time.time()
            else:
                results.async_rejected += 1
        except Exception:
            results.async_rejected += 1


async def run(host: str, num_requests: int, concurrency: int, callback_url: str) -> Results:
    results = Results()
    sem = asyncio.Semaphore(concurrency)

    async with httpx.AsyncClient(timeout=30.0) as client:
        sync_tasks = [_fire_sync(client, host, results, sem) for _ in range(num_requests)]
        async_tasks = [
            _fire_async(client, host, callback_url, results, sem) for _ in range(num_requests)
        ]
        await asyncio.gather(*sync_tasks, *async_tasks)

    # Give async callbacks a window to land after the request burst.
    await asyncio.sleep(3.0)

    with _callback_lock:
        for request_id, sent_at in results.async_sent_at.items():
            received_at = _callback_received_at.get(request_id)
            if received_at:
                results.async_time_to_callback_ms.append((received_at - sent_at) * 1000)

    return results


def print_summary(results: Results) -> None:
    print("\n=== Sync ===")
    total = results.sync_success + results.sync_failure
    print(f"  total: {total}  success: {results.sync_success}  failure: {results.sync_failure}")
    if results.sync_latencies_ms:
        print(f"  latency p50: {_percentile(results.sync_latencies_ms, 50):.1f}ms")
        print(f"  latency p95: {_percentile(results.sync_latencies_ms, 95):.1f}ms")
        print(f"  latency p99: {_percentile(results.sync_latencies_ms, 99):.1f}ms")

    print("\n=== Async ===")
    print(f"  accepted: {results.async_accepted}  rejected (429/error): {results.async_rejected}")
    callbacks_received = len(results.async_time_to_callback_ms)
    print(f"  callbacks received: {callbacks_received} / {results.async_accepted}")
    if results.async_time_to_callback_ms:
        print(f"  time-to-callback p50: {_percentile(results.async_time_to_callback_ms, 50):.1f}ms")
        print(f"  time-to-callback p95: {_percentile(results.async_time_to_callback_ms, 95):.1f}ms")
        print(f"  time-to-callback p99: {_percentile(results.async_time_to_callback_ms, 99):.1f}ms")
    print()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load generator for sync/async API demo")
    parser.add_argument("--host", default="http://localhost:8000")
    parser.add_argument("--requests", type=int, default=200, help="requests per endpoint")
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--callback-port", type=int, default=9000)
    args = parser.parse_args()

    server = start_callback_server(args.callback_port)
    callback_url = f"http://host.docker.internal:{args.callback_port}" \
        if args.host.startswith("http://host.docker.internal") else \
        f"http://localhost:{args.callback_port}"

    print(f"Callback receiver listening on :{args.callback_port}")
    print(f"Target: {args.host}  requests/endpoint: {args.requests}  concurrency: {args.concurrency}")

    try:
        results = asyncio.run(run(args.host, args.requests, args.concurrency, callback_url))
        print_summary(results)
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
