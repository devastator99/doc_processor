"""
Job management routes.

POST /jobs/submit/file   – upload a file
POST /jobs/submit/url    – submit a URL
POST /jobs/batch         – submit multiple documents at once (batch)
GET  /jobs/{job_id}      – fetch job status
GET  /jobs               – list all jobs (paginated, filterable)
DELETE /jobs/{job_id}    – cancel a queued job
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, File, HTTPException, Query, Request, UploadFile, status
from pydantic import BaseModel, Field, HttpUrl

from app.config import get_settings
from app.core.exceptions import JobNotFoundError, UnsupportedFileTypeError, FileTooLargeError
from app.core.models import (
    DocumentType,
    JobListResponse,
    JobRecord,
    JobStatus,
    JobStatusResponse,
    JobSubmitResponse,
    SubmitURLRequest,
    DocumentResult,
)
from app.dependencies import get_redis, rate_limit
from app.infrastructure.celery_app import celery_app
from app.infrastructure.redis_client import get_job, list_jobs, save_job
from app.tasks.document_tasks import process_document
from app.utils.file_handler import validate_upload
from app.utils.idempotency import check_idempotency, store_idempotent_response
from app.utils.webhook import dispatch_webhook

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["jobs"])


# ── Helpers ───────────────────────────────────────────────────────────────────

def _validate_uuid(job_id: str) -> str:
    """Validate that job_id is a well-formed UUID."""
    try:
        uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid job_id format: '{job_id}'. Expected a UUID.",
        )
    return job_id


def _record_to_response(r: JobRecord) -> JobStatusResponse:
    result_model = None
    if r.result:
        result_model = DocumentResult.model_validate(r.result)
    return JobStatusResponse(
        job_id=r.job_id,
        status=r.status,
        doc_type=r.doc_type,
        source=r.source,
        created_at=r.created_at,
        updated_at=r.updated_at,
        retries=r.retries,
        result=result_model,
        error=r.error,
    )


def _enqueue(record: JobRecord) -> str:
    """Dispatch Celery task and return the celery task ID."""
    task = process_document.apply_async(
        kwargs={
            "job_id": record.job_id,
            "source": record.source,
            "doc_type": record.doc_type.value,
        }
    )
    return task.id


# ── Submit file ───────────────────────────────────────────────────────────────

@router.post(
    "/submit/file",
    response_model=JobSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a document file for processing",
    description=(
        "Upload a file for asynchronous processing. Supports: pdf, txt, docx, "
        "png, jpg, jpeg. Max size: 10 MB. Optionally pass `X-Idempotency-Key` "
        "header to prevent duplicate submissions."
    ),
    dependencies=[Depends(rate_limit)],
)
async def submit_file(
    request: Request,
    file: UploadFile = File(..., description="Document to process"),
    webhook_url: HttpUrl | None = Query(default=None, description="Callback URL when done"),
    redis: aioredis.Redis = Depends(get_redis),
) -> JobSubmitResponse:
    """
    Upload a file. Returns a job_id immediately; poll GET /jobs/{job_id} for status.
    """
    # Idempotency check
    cached = await check_idempotency(request, redis)
    if cached is not None:
        return JobSubmitResponse(**cached)

    try:
        filename = await validate_upload(file)
    except (UnsupportedFileTypeError, FileTooLargeError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))

    record = JobRecord(
        doc_type=DocumentType.FILE,
        source=filename,
        webhook_url=str(webhook_url) if webhook_url else None,
    )

    await save_job(redis, record)
    celery_id = _enqueue(record)
    record.celery_task_id = celery_id
    await save_job(redis, record)

    logger.info("Queued file job %s for '%s'", record.job_id, filename)

    response_data = {
        "job_id": record.job_id,
        "status": record.status.value,
        "message": f"Job queued. Poll GET /jobs/{record.job_id} for status.",
    }

    # Store idempotent response
    idem_key = request.headers.get("x-idempotency-key")
    if idem_key:
        await store_idempotent_response(redis, idem_key, response_data)

    return JobSubmitResponse(**response_data)


# ── Submit URL ────────────────────────────────────────────────────────────────

@router.post(
    "/submit/url",
    response_model=JobSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a document URL for processing",
    description=(
        "Submit a publicly accessible document URL for processing. "
        "Optionally pass `X-Idempotency-Key` header to prevent duplicate submissions."
    ),
    dependencies=[Depends(rate_limit)],
)
async def submit_url(
    request: Request,
    body: SubmitURLRequest,
    redis: aioredis.Redis = Depends(get_redis),
) -> JobSubmitResponse:
    """Submit a publicly accessible document URL."""
    # Idempotency check
    cached = await check_idempotency(request, redis)
    if cached is not None:
        return JobSubmitResponse(**cached)

    source = str(body.url)
    record = JobRecord(
        doc_type=DocumentType.URL,
        source=source,
        webhook_url=str(body.webhook_url) if body.webhook_url else None,
    )

    await save_job(redis, record)
    celery_id = _enqueue(record)
    record.celery_task_id = celery_id
    await save_job(redis, record)

    logger.info("Queued URL job %s for '%s'", record.job_id, source)

    response_data = {
        "job_id": record.job_id,
        "status": record.status.value,
        "message": f"Job queued. Poll GET /jobs/{record.job_id} for status.",
    }

    idem_key = request.headers.get("x-idempotency-key")
    if idem_key:
        await store_idempotent_response(redis, idem_key, response_data)

    return JobSubmitResponse(**response_data)


# ── Batch submission ──────────────────────────────────────────────────────────

class BatchItem(BaseModel):
    """A single item in a batch submission."""
    url: HttpUrl
    webhook_url: HttpUrl | None = None


class BatchSubmitRequest(BaseModel):
    """Request body for batch document submission."""
    documents: list[BatchItem] = Field(
        ...,
        min_length=1,
        max_length=50,
        description="List of documents to process (1-50).",
    )


class BatchSubmitResponse(BaseModel):
    """Response for batch submission."""
    total_submitted: int
    jobs: list[JobSubmitResponse]
    message: str


@router.post(
    "/batch",
    response_model=BatchSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit multiple documents for processing",
    description=(
        "Submit up to 50 document URLs in a single request. Each document "
        "is queued independently with its own job_id. Much more efficient "
        "than individual submissions — single round-trip, pipelined Redis writes."
    ),
    dependencies=[Depends(rate_limit)],
)
async def submit_batch(
    body: BatchSubmitRequest,
    redis: aioredis.Redis = Depends(get_redis),
) -> BatchSubmitResponse:
    """
    Batch submission — accepts 1–50 documents in a single request.

    Implementation notes:
      - Each document gets its own job_id and Celery task.
      - Redis writes are pipelined (single round-trip for all saves).
      - Celery enqueuing is done sequentially (apply_async is fast).
    """
    jobs_created: list[JobSubmitResponse] = []
    records: list[JobRecord] = []

    for item in body.documents:
        record = JobRecord(
            doc_type=DocumentType.URL,
            source=str(item.url),
            webhook_url=str(item.webhook_url) if item.webhook_url else None,
        )
        records.append(record)

    # Pipelined Redis writes — single round-trip for all jobs
    pipe = redis.pipeline()
    for record in records:
        pipe.set(f"job:{record.job_id}", record.model_dump_json())
        pipe.zadd("jobs:index", {record.job_id: record.created_at.timestamp()}, nx=True)
    await pipe.execute()

    # Enqueue Celery tasks
    for record in records:
        celery_id = _enqueue(record)
        record.celery_task_id = celery_id

    # Update records with celery IDs (pipelined)
    update_pipe = redis.pipeline()
    for record in records:
        update_pipe.set(f"job:{record.job_id}", record.model_dump_json())
    await update_pipe.execute()

    for record in records:
        jobs_created.append(JobSubmitResponse(
            job_id=record.job_id,
            status=record.status,
            message=f"Job queued. Poll GET /jobs/{record.job_id} for status.",
        ))

    logger.info("Batch submitted %d jobs", len(records))
    return BatchSubmitResponse(
        total_submitted=len(records),
        jobs=jobs_created,
        message=f"Successfully queued {len(records)} documents for processing.",
    )


# ── Job status ────────────────────────────────────────────────────────────────

@router.get(
    "/{job_id}",
    response_model=JobStatusResponse,
    summary="Get job status and result",
)
async def get_job_status(
    job_id: str,
    redis: aioredis.Redis = Depends(get_redis),
) -> JobStatusResponse:
    """
    Returns full job details including result when status == `completed`
    or the error message when status == `failed`.
    """
    _validate_uuid(job_id)
    try:
        record = await get_job(redis, job_id)
    except JobNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))

    return _record_to_response(record)


# ── Job list ──────────────────────────────────────────────────────────────────

@router.get(
    "",
    response_model=JobListResponse,
    summary="List all jobs (paginated)",
)
async def list_all_jobs(
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    limit: int = Query(default=20, ge=1, le=100, description="Page size"),
    status_filter: JobStatus | None = Query(default=None, alias="status"),
    redis: aioredis.Redis = Depends(get_redis),
) -> JobListResponse:
    """
    Returns a paginated list of jobs, newest first.
    Optionally filter by `status` (queued / processing / completed / failed).
    """
    total, records = await list_jobs(
        redis, offset=offset, limit=limit, status_filter=status_filter
    )
    return JobListResponse(
        total=total,
        jobs=[_record_to_response(r) for r in records],
    )


# ── Cancel job ────────────────────────────────────────────────────────────────

@router.delete(
    "/{job_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Cancel a queued job",
    response_model=None,
)
async def cancel_job(
    job_id: str,
    redis: aioredis.Redis = Depends(get_redis),
) -> None:
    """
    Revoke a queued or processing job. Has no effect on completed/failed jobs.
    Note: Celery revoke is advisory – a task already running will finish.
    """
    _validate_uuid(job_id)
    try:
        record = await get_job(redis, job_id)
    except JobNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))

    if record.status in (JobStatus.COMPLETED, JobStatus.FAILED):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Cannot cancel job in terminal state '{record.status.value}'.",
        )

    if record.celery_task_id:
        celery_app.control.revoke(record.celery_task_id, terminate=True)

    record.status = JobStatus.FAILED
    record.error = "Cancelled by user."
    record.touch()
    await save_job(redis, record)
    logger.info("Job %s cancelled by user.", job_id)

    # Fire webhook so consumers know the job was cancelled
    if record.webhook_url:
        try:
            await dispatch_webhook(record.webhook_url, record)
        except Exception as exc:
            logger.warning("Webhook dispatch failed for cancelled job %s: %s", job_id, exc)
