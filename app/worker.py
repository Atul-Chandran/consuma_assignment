"""
Bounded background worker pool for the async path.

Design decisions (see README for the full write-up):

1. Bounded queue, not asyncio.create_task() per request. An unbounded
   "spawn a task per request" approach is exactly how a request storm
   turns into an OOM crash: task objects, open sockets, and pending
   work all pile up faster than they drain. A bounded queue gives us
   real backpressure -- when it's full we return 429 immediately
   instead of accepting work we can't keep up with.

2. Fixed worker pool size (N concurrent workers) draining the queue in
   FIFO order. This gives *approximate* ordering: requests are picked
   up for processing in the order they were enqueued, but because work
   duration varies, completion order isn't strictly guaranteed once
   there's more than one worker. That's a deliberate throughput/
   ordering tradeoff, documented rather than silently ignored.

3. Callback delivery gets its own bounded retry with exponential
   backoff, separate from the "do the work" step, so a flaky or down
   callback endpoint degrades gracefully (a few retries, then marked
   callback_failed and queryable) instead of retrying forever or
   taking the whole worker down.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Optional

import httpx

from . import db
from .security import UnsafeCallbackURLError, validate_callback_url
from .work import do_work

logger = logging.getLogger("worker")

MAX_QUEUE_SIZE = 500
NUM_WORKERS = 5
CALLBACK_TIMEOUT_S = 5.0
CALLBACK_MAX_ATTEMPTS = 3
CALLBACK_BACKOFF_BASE_S = 1.0

_queue: "asyncio.Queue[tuple[str, dict[str, Any], Optional[str]]]" = asyncio.Queue(
    maxsize=MAX_QUEUE_SIZE
)
_workers: list[asyncio.Task] = []
_http_client: Optional[httpx.AsyncClient] = None


async def start_workers() -> None:
    # Reset queue/worker state rather than assuming a fresh process: the
    # lifespan can start/stop more than once in the same process (e.g. one
    # process per test module), and without this, _workers would keep
    # accumulating already-cancelled tasks from prior runs.
    global _http_client, _queue
    _queue = asyncio.Queue(maxsize=MAX_QUEUE_SIZE)
    _workers.clear()
    _http_client = httpx.AsyncClient(timeout=CALLBACK_TIMEOUT_S)
    for i in range(NUM_WORKERS):
        _workers.append(asyncio.create_task(_worker_loop(i)))
    logger.info("Started %d async workers (queue maxsize=%d)", NUM_WORKERS, MAX_QUEUE_SIZE)


async def stop_workers() -> None:
    for w in _workers:
        w.cancel()
    await asyncio.gather(*_workers, return_exceptions=True)
    _workers.clear()
    if _http_client:
        await _http_client.aclose()


def queue_size() -> int:
    return _queue.qsize()


async def enqueue(request_id: str, payload: dict[str, Any], callback_url: str) -> bool:
    """Try to enqueue work. Returns False if the queue is full (caller
    should respond 429 -- this IS the backpressure mechanism)."""
    try:
        _queue.put_nowait((request_id, payload, callback_url))
        return True
    except asyncio.QueueFull:
        return False


async def _worker_loop(worker_id: int) -> None:
    while True:
        request_id, payload, callback_url = await _queue.get()
        try:
            await _process_one(request_id, payload, callback_url)
        except Exception:  # noqa: BLE001 - a worker must never die silently
            logger.exception("Worker %d: unhandled error on request %s", worker_id, request_id)
        finally:
            _queue.task_done()


async def _process_one(request_id: str, payload: dict[str, Any], callback_url: str) -> None:
    db.mark_processing(request_id)

    # do_work() is sync/blocking (simulated CPU work). Running it in a
    # thread keeps the event loop free to keep accepting/serving other
    # requests instead of stalling all workers behind one slow item.
    result = await asyncio.to_thread(do_work, payload)
    db.mark_completed(request_id, result)

    await _deliver_callback(request_id, callback_url, result)


async def _deliver_callback(request_id: str, callback_url: str, result: dict[str, Any]) -> None:
    try:
        validate_callback_url(callback_url)
    except UnsafeCallbackURLError as exc:
        db.mark_callback_failed(request_id, f"unsafe callback_url: {exc}", attempts=0)
        logger.warning("Refused to call back for %s: %s", request_id, exc)
        return

    body = {"request_id": request_id, "status": "completed", "result": result}

    for attempt in range(1, CALLBACK_MAX_ATTEMPTS + 1):
        db.increment_callback_attempts(request_id)
        try:
            assert _http_client is not None
            resp = await _http_client.post(callback_url, json=body)
            resp.raise_for_status()
            db.mark_callback_delivered(request_id)
            return
        except httpx.HTTPError as exc:
            if attempt == CALLBACK_MAX_ATTEMPTS:
                db.mark_callback_failed(request_id, str(exc), attempts=attempt)
                logger.warning(
                    "Callback delivery failed for %s after %d attempts: %s",
                    request_id, attempt, exc,
                )
                return
            backoff = CALLBACK_BACKOFF_BASE_S * (2 ** (attempt - 1))
            await asyncio.sleep(backoff)
