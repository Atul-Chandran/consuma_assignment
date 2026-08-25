"""
Thin SQLite persistence layer.

SQLite (not an in-memory dict) is used deliberately: it's the smallest
thing that actually satisfies "persist enough state to query recent
requests" and "trace an async request through callback delivery" across
process restarts, without pulling in a real database server for a take-
home exercise. WAL mode is enabled so concurrent readers/writers under
the load test don't serialize on file locks more than necessary.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator, Optional

# Read lazily (module-global lookup) rather than bound as a function default,
# so tests can point this at a temp file via `monkeypatch.setattr(db,
# "DB_PATH", ...)` without every function's default being frozen at import
# time to the original value.
DB_PATH = os.environ.get("DB_PATH", "requests.db")


def init_db(path: Optional[str] = None) -> None:
    with _connect(path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS requests (
                id TEXT PRIMARY KEY,
                mode TEXT NOT NULL CHECK(mode IN ('sync', 'async')),
                status TEXT NOT NULL,
                payload TEXT NOT NULL,
                result TEXT,
                callback_url TEXT,
                callback_attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                created_at REAL NOT NULL,
                completed_at REAL,
                delivered_at REAL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_requests_mode_created "
            "ON requests(mode, created_at DESC)"
        )


@contextmanager
def _connect(path: Optional[str] = None) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(path or DB_PATH, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def create_request(
    mode: str, payload: dict[str, Any], callback_url: Optional[str] = None
) -> str:
    request_id = str(uuid.uuid4())
    with _connect() as conn:
        conn.execute(
            """
            INSERT INTO requests (id, mode, status, payload, callback_url, created_at)
            VALUES (?, ?, 'pending', ?, ?, ?)
            """,
            (request_id, mode, json.dumps(payload), callback_url, time.time()),
        )
    return request_id


def mark_processing(request_id: str) -> None:
    with _connect() as conn:
        conn.execute(
            "UPDATE requests SET status = 'processing' WHERE id = ?", (request_id,)
        )


def mark_completed(request_id: str, result: dict[str, Any]) -> None:
    with _connect() as conn:
        conn.execute(
            """
            UPDATE requests
            SET status = 'completed', result = ?, completed_at = ?
            WHERE id = ?
            """,
            (json.dumps(result), time.time(), request_id),
        )


def mark_callback_delivered(request_id: str) -> None:
    with _connect() as conn:
        conn.execute(
            "UPDATE requests SET status = 'delivered', delivered_at = ? WHERE id = ?",
            (time.time(), request_id),
        )


def mark_callback_failed(request_id: str, error: str, attempts: int) -> None:
    with _connect() as conn:
        conn.execute(
            """
            UPDATE requests
            SET status = 'callback_failed', error = ?, callback_attempts = ?
            WHERE id = ?
            """,
            (error, attempts, request_id),
        )


def increment_callback_attempts(request_id: str) -> None:
    with _connect() as conn:
        conn.execute(
            "UPDATE requests SET callback_attempts = callback_attempts + 1 WHERE id = ?",
            (request_id,),
        )


def mark_rejected(request_id: str, error: str) -> None:
    with _connect() as conn:
        conn.execute(
            "UPDATE requests SET status = 'rejected', error = ? WHERE id = ?",
            (error, request_id),
        )


def get_request(request_id: str) -> Optional[dict[str, Any]]:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM requests WHERE id = ?", (request_id,)).fetchone()
        return _row_to_dict(row) if row else None


def list_requests(mode: Optional[str] = None, limit: int = 50) -> list[dict[str, Any]]:
    with _connect() as conn:
        if mode:
            rows = conn.execute(
                "SELECT * FROM requests WHERE mode = ? ORDER BY created_at DESC LIMIT ?",
                (mode, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM requests ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [_row_to_dict(r) for r in rows]


def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    d = dict(row)
    for field in ("payload", "result"):
        if d.get(field):
            d[field] = json.loads(d[field])
    return d
