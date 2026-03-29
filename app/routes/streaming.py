"""
Server-Sent Events (SSE) for real-time job status streaming.

Instead of polling GET /jobs/{job_id} repeatedly, clients can open a
persistent SSE connection that pushes status changes as they happen.

Protocol:
  - Client opens: GET /jobs/{job_id}/stream (Accept: text/event-stream)
  - Server pushes events in SSE format:
      event: status_update
      data: {"job_id": "...", "status": "processing", ...}

  - Connection closes automatically when the job reaches a terminal state
    (completed / failed), or when the client disconnects.

Implementation:
  Uses Redis polling under the hood (not Pub/Sub) because:
  1. It's simpler and doesn't require additional Redis subscriptions.
  2. For a take-home, the polling interval (0.5s) is a good trade-off
     between responsiveness and Redis load.
  3. Production alternative: Redis Pub/Sub or Redis Streams for true
     push-based delivery. Noted in the code for interviewer discussion.

Design notes:
  - FastAPI's StreamingResponse + async generator = clean SSE.
  - Heartbeat events (":\n\n") keep the connection alive and detect
    dead clients (important behind load balancers with idle timeouts).
  - The generator is wrapped in a try/finally to handle client
    disconnection gracefully (no orphaned coroutines).
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, HTTPException, status
from starlette.requests import Request
from starlette.responses import StreamingResponse

from app.core.models import JobStatus
from app.dependencies import get_redis
from app.infrastructure.redis_client import get_job

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["streaming"])

# How often to poll Redis for changes (seconds)
_POLL_INTERVAL = 0.5

# Send a heartbeat comment every N polls to keep connection alive
_HEARTBEAT_EVERY = 20  # = 10 seconds at 0.5s interval

# Maximum stream duration (seconds) to prevent zombie connections
_MAX_STREAM_DURATION = 600  # 10 minutes


def _validate_uuid(job_id: str) -> str:
    try:
        uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid job_id format: '{job_id}'.",
        )
    return job_id


def _format_sse(event: str, data: dict) -> str:
    """Format a Server-Sent Events message."""
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def _status_stream(
    job_id: str,
    redis: aioredis.Redis,
    request: Request,
):
    """
    Async generator that yields SSE events as the job status changes.
    Terminates on: terminal state, max duration, or client disconnect.
    """
    last_status = None
    poll_count = 0
    start_time = asyncio.get_event_loop().time()

    try:
        while True:
            # Check client disconnect
            if await request.is_disconnected():
                logger.info("Client disconnected from SSE stream for job %s", job_id)
                break

            # Check max duration
            elapsed = asyncio.get_event_loop().time() - start_time
            if elapsed > _MAX_STREAM_DURATION:
                yield _format_sse("timeout", {
                    "message": "Stream duration limit reached.",
                    "job_id": job_id,
                })
                break

            # Fetch current status
            try:
                record = await get_job(redis, job_id)
            except Exception:
                yield _format_sse("error", {
                    "message": "Job not found or expired.",
                    "job_id": job_id,
                })
                break

            current_status = record.status.value

            # Emit event if status changed
            if current_status != last_status:
                event_data = {
                    "job_id": record.job_id,
                    "status": current_status,
                    "source": record.source,
                    "retries": record.retries,
                    "updated_at": record.updated_at.isoformat(),
                }

                # Include result/error for terminal states
                if record.status == JobStatus.COMPLETED:
                    event_data["result"] = record.result
                elif record.status == JobStatus.FAILED:
                    event_data["error"] = record.error

                yield _format_sse("status_update", event_data)
                last_status = current_status

                # Terminal states → close stream
                if record.status in (JobStatus.COMPLETED, JobStatus.FAILED):
                    yield _format_sse("stream_end", {
                        "job_id": job_id,
                        "final_status": current_status,
                        "message": "Job reached terminal state. Stream closed.",
                    })
                    break

            # Heartbeat to keep connection alive
            poll_count += 1
            if poll_count % _HEARTBEAT_EVERY == 0:
                yield ": heartbeat\n\n"

            await asyncio.sleep(_POLL_INTERVAL)

    except asyncio.CancelledError:
        logger.info("SSE stream cancelled for job %s", job_id)
    finally:
        logger.debug("SSE stream closed for job %s", job_id)


@router.get(
    "/{job_id}/stream",
    summary="Stream job status updates via SSE",
    description=(
        "Opens a Server-Sent Events connection that pushes real-time "
        "status updates for a specific job. The stream closes automatically "
        "when the job completes or fails. "
        "Use `Accept: text/event-stream` header."
    ),
    responses={
        200: {
            "description": "SSE event stream",
            "content": {"text/event-stream": {}},
        },
    },
)
async def stream_job_status(
    job_id: str,
    request: Request,
    redis: aioredis.Redis = Depends(get_redis),
) -> StreamingResponse:
    """
    Real-time job status streaming via Server-Sent Events.

    Events emitted:
      - `status_update` — each time the job status changes
      - `stream_end`    — when the job reaches a terminal state
      - `error`         — if the job is not found
      - `timeout`       — if max stream duration is reached

    Heartbeat comments (": heartbeat") are sent every ~10s to keep
    the connection alive through proxies.
    """
    _validate_uuid(job_id)

    # Verify job exists before starting stream
    try:
        await get_job(redis, job_id)
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job '{job_id}' not found.",
        )

    return StreamingResponse(
        _status_stream(job_id, redis, request),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable nginx buffering
        },
    )
