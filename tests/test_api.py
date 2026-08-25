from __future__ import annotations

import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from app import security, worker


# ---------------------------------------------------------------------------
# Tiny local callback receiver, mirroring load_generator.py's approach, so
# the "async delivers a real callback" test exercises real HTTP delivery
# rather than mocking it away.
# ---------------------------------------------------------------------------


class _CallbackReceiver:
    def __init__(self) -> None:
        self.received: list[dict] = []
        self._server = HTTPServer(("127.0.0.1", 0), self._make_handler())
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def _make_handler(self):
        received = self.received

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                received.append(json.loads(body))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args) -> None:
                pass

        return Handler

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def shutdown(self) -> None:
        self._server.shutdown()


def _free_closed_port() -> int:
    """A port number nothing is listening on, so connecting to it fails
    fast with ECONNREFUSED instead of timing out."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _wait_for(predicate, timeout: float = 5.0, interval: float = 0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


# ---------------------------------------------------------------------------
# /healthz
# ---------------------------------------------------------------------------


def test_healthz(client):
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


# ---------------------------------------------------------------------------
# /sync
# ---------------------------------------------------------------------------


def test_sync_returns_result_inline_and_is_queryable(client):
    resp = client.post("/sync", json={"text": "hello world"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["result"]["word_count"] == 2

    stored = client.get(f"/requests/{body['request_id']}").json()
    assert stored["status"] == "completed"
    assert stored["mode"] == "sync"


# ---------------------------------------------------------------------------
# /async - happy path (real callback delivery)
# ---------------------------------------------------------------------------


def test_async_delivers_callback_with_result(client):
    receiver = _CallbackReceiver()
    try:
        resp = client.post(
            "/async", json={"text": "hello async world", "callback_url": receiver.url}
        )
        assert resp.status_code == 202
        request_id = resp.json()["request_id"]

        assert _wait_for(lambda: len(receiver.received) == 1)
        callback_body = receiver.received[0]
        assert callback_body["request_id"] == request_id
        assert callback_body["status"] == "completed"
        assert callback_body["result"]["word_count"] == 3

        stored = client.get(f"/requests/{request_id}").json()
        assert stored["status"] == "delivered"
        assert stored["delivered_at"] is not None
    finally:
        receiver.shutdown()


# ---------------------------------------------------------------------------
# /async - SSRF guard rejects unsafe callback_url up front
# ---------------------------------------------------------------------------


def test_async_rejects_unsafe_callback_url_before_enqueueing(client, monkeypatch):
    # conftest sets ALLOW_LOCAL_CALLBACKS=1 for the whole test session (so
    # the happy-path tests above can call back to a loopback receiver);
    # that flag disables the SSRF check entirely, so this test -- which
    # exists to prove the check fires -- has to turn it back on locally.
    monkeypatch.setattr(security, "ALLOW_LOCAL_CALLBACKS", False)

    resp = client.post(
        "/async",
        json={"text": "hello", "callback_url": "http://169.254.169.254/latest/meta-data/"},
    )
    assert resp.status_code == 400
    assert "unsafe callback_url" in resp.json()["detail"]

    # Nothing should have been persisted for a request we refused outright.
    assert client.get("/requests?mode=async").json() == []


# ---------------------------------------------------------------------------
# /async - callback delivery failure (callback URL down)
# ---------------------------------------------------------------------------


def test_async_marks_callback_failed_when_endpoint_is_down(client, monkeypatch):
    monkeypatch.setattr(worker, "CALLBACK_BACKOFF_BASE_S", 0.01)
    dead_url = f"http://127.0.0.1:{_free_closed_port()}"

    resp = client.post("/async", json={"text": "hello", "callback_url": dead_url})
    assert resp.status_code == 202
    request_id = resp.json()["request_id"]

    assert _wait_for(
        lambda: client.get(f"/requests/{request_id}").json()["status"] == "callback_failed",
        timeout=5.0,
    )
    stored = client.get(f"/requests/{request_id}").json()
    assert stored["callback_attempts"] == worker.CALLBACK_MAX_ATTEMPTS
    assert stored["error"]


# ---------------------------------------------------------------------------
# /async - backpressure (queue full -> 429)
# ---------------------------------------------------------------------------


def test_async_returns_429_when_queue_is_full(client, monkeypatch):
    async def fake_enqueue(*args, **kwargs):
        return False

    monkeypatch.setattr(worker, "enqueue", fake_enqueue)

    resp = client.post(
        "/async", json={"text": "hello", "callback_url": "http://127.0.0.1:9000"}
    )
    assert resp.status_code == 429
    assert "Retry-After" in resp.headers

    stored = client.get("/requests?mode=async").json()
    assert stored[0]["status"] == "rejected"
