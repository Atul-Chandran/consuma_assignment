"""
FastAPI app exposing the same "work" via a synchronous endpoint and an
asynchronous, callback-based endpoint.

Run with:  uvicorn app.main:app --reload
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any, Literal, Optional

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from . import db, worker
from .security import UnsafeCallbackURLError, validate_callback_url
from .work import do_work

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("app")


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db()
    await worker.start_workers()
    yield
    await worker.stop_workers()


app = FastAPI(title="Sync vs Async API demo", lifespan=lifespan)


class WorkPayload(BaseModel):
    text: str = Field(..., min_length=1, max_length=20_000)


class AsyncWorkRequest(WorkPayload):
    callback_url: str


class SyncResponse(BaseModel):
    request_id: str
    result: dict[str, Any]


class AsyncAckResponse(BaseModel):
    request_id: str
    status: Literal["accepted"]


@app.post("/sync", response_model=SyncResponse)
def sync_endpoint(payload: WorkPayload) -> SyncResponse:
    request_id = db.create_request(mode="sync", payload=payload.model_dump())
    db.mark_processing(request_id)
    result = do_work(payload.model_dump())
    db.mark_completed(request_id, result)
    return SyncResponse(request_id=request_id, result=result)


@app.post("/async", response_model=AsyncAckResponse, status_code=202)
async def async_endpoint(payload: AsyncWorkRequest) -> AsyncAckResponse:
    # Reject unsafe callback_urls up front, before we spend a DB write and a
    # worker slot on a request we already know can't be delivered. This is
    # the fail-fast half of the SSRF defense; worker.py's delivery step
    # re-validates as a second layer to catch DNS-rebinding between accept
    # time and delivery time (relevant since delivery can be queued/delayed
    # under load). DNS resolution is blocking, so it's run off the event
    # loop thread -- otherwise a burst of /async requests with bad hosts
    # could stall every other in-flight request.
    try:
        await asyncio.to_thread(validate_callback_url, payload.callback_url)
    except UnsafeCallbackURLError as exc:
        raise HTTPException(status_code=400, detail=f"unsafe callback_url: {exc}")

    request_id = db.create_request(
        mode="async",
        payload={"text": payload.text},
        callback_url=payload.callback_url,
    )

    accepted = await worker.enqueue(
        request_id, {"text": payload.text}, payload.callback_url
    )
    if not accepted:
        # Backpressure: the queue is full, i.e. we're under a request
        # storm and can't keep up. Reject fast with 429 + Retry-After
        # rather than silently degrading or crashing.
        db.mark_rejected(request_id, "queue full")
        raise HTTPException(
            status_code=429,
            detail="Server is under load, please retry shortly.",
            headers={"Retry-After": "1"},
        )

    return AsyncAckResponse(request_id=request_id, status="accepted")


@app.get("/requests")
def list_requests(
    mode: Optional[Literal["sync", "async"]] = Query(default=None),
    limit: int = Query(default=50, le=500),
) -> list[dict[str, Any]]:
    return db.list_requests(mode=mode, limit=limit)


@app.get("/requests/{request_id}")
def get_request(request_id: str) -> dict[str, Any]:
    result = db.get_request(request_id)
    if not result:
        raise HTTPException(status_code=404, detail="request not found")
    return result


@app.get("/healthz")
def healthz() -> dict[str, Any]:
    return {"status": "ok", "async_queue_depth": worker.queue_size()}
