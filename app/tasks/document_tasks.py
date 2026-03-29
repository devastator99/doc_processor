"""
Document processing task.

Key design decisions:
- The task receives only primitive types (job_id, source string) – no
  complex objects – so it re-serialises cleanly over the broker.
- Redis writes use a *synchronous* redis client (redis-py) because Celery
  workers run in a synchronous context. We don't mix asyncio here.
- Exponential backoff: countdown = base ** attempt (2, 4, 8 s)
- A configurable random failure rate lets reviewers see the retry path.

Thread safety note:
  The _redis_client global works safely with Celery's default prefork pool
  because each child process gets its own copy. If switching to a threads
  pool, use a connection pool (redis.ConnectionPool) instead.
"""
from __future__ import annotations

import logging
import random
import time
import threading

import redis as sync_redis

from celery import Task

from app.config import get_settings
from app.core.models import DocumentType, JobRecord, JobStatus
from app.infrastructure.celery_app import celery_app
from app.utils.webhook import dispatch_webhook_sync

logger = logging.getLogger(__name__)

# ── Synchronous Redis client (one per worker process) ────────────────────────
# Thread-local storage ensures thread-safety if the Celery pool mode is changed
# from prefork to threads.
_thread_local = threading.local()


def _get_redis() -> sync_redis.Redis:
    if not hasattr(_thread_local, "redis_client") or _thread_local.redis_client is None:
        _thread_local.redis_client = sync_redis.from_url(
            get_settings().REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
        )
    return _thread_local.redis_client


def _save_record(record: JobRecord) -> None:
    settings = get_settings()
    r = _get_redis()
    key = f"job:{record.job_id}"
    pipe = r.pipeline()
    pipe.set(key, record.model_dump_json())
    if record.status in (JobStatus.COMPLETED, JobStatus.FAILED):
        pipe.expire(key, settings.JOB_TTL_SECONDS)
    pipe.execute()


def _load_record(job_id: str) -> JobRecord:
    r = _get_redis()
    raw = r.get(f"job:{job_id}")
    if raw is None:
        raise ValueError(f"Job {job_id} not found in Redis")
    return JobRecord.model_validate_json(raw)


# ── Mock processing logic ─────────────────────────────────────────────────────

def _simulate_processing(source: str, doc_type: str) -> dict:
    """
    Pretend to do heavy document work (OCR, NLP extraction, etc.).
    Returns a deterministic-ish mock result seeded from the source name.
    """
    seed = sum(ord(c) for c in source)
    rng = random.Random(seed)

    # Use the seeded rng for both the delay and the failure check so
    # that behaviour is deterministic for a given source string.
    settings = get_settings()
    delay = rng.uniform(settings.PROCESSING_DELAY_MIN, settings.PROCESSING_DELAY_MAX)
    logger.info("Simulating processing for %.1f seconds …", delay)
    time.sleep(delay)

    # Randomly inject failures to exercise the retry path
    if rng.random() < settings.TASK_FAILURE_RATE:
        raise RuntimeError("Simulated transient processing failure")

    return {
        "word_count": rng.randint(200, 15_000),
        "page_count": rng.randint(1, 80),
        "language": rng.choice(["en", "fr", "de", "es"]),
        "entities": rng.sample(
            ["Acme Corp", "John Doe", "London", "Q3 2024", "API", "FastAPI", "Redis"],
            k=rng.randint(2, 5),
        ),
        "summary": (
            f"Processed document '{source}' ({doc_type}). "
            "Content appears to be a structured report containing financial "
            "and operational data. Key topics identified: performance metrics, "
            "quarterly reviews, and strategic initiatives."
        ),
        "confidence": round(rng.uniform(0.82, 0.99), 4),
    }


# ── Celery task ───────────────────────────────────────────────────────────────

class ProcessDocumentTask(Task):
    """Custom Task base class so we can hook into on_failure cleanly."""

    name = "tasks.process_document"

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        job_id: str = kwargs.get("job_id") or (args[0] if args else "unknown")
        logger.error("Task %s permanently failed for job %s: %s", task_id, job_id, exc)
        try:
            record = _load_record(job_id)
            record.status = JobStatus.FAILED
            record.error = str(exc)
            record.touch()
            _save_record(record)
            if record.webhook_url:
                dispatch_webhook_sync(record.webhook_url, record)
        except Exception as inner:
            logger.exception("Could not update job %s after failure: %s", job_id, inner)


@celery_app.task(
    bind=True,
    base=ProcessDocumentTask,
    name="tasks.process_document",
    max_retries=get_settings().TASK_MAX_RETRIES,
    # Don't use autoretry_for – we want to control countdown ourselves
)
def process_document(self: Task, *, job_id: str, source: str, doc_type: str) -> dict:
    """
    Entry point called by the Celery worker.

    Flow:
      1. Mark job as PROCESSING
      2. Run (simulated) processing
      3. On success → COMPLETED + webhook
      4. On retriable error → exponential backoff retry
      5. On final failure → on_failure hook marks FAILED
    """
    settings = get_settings()
    logger.info("Starting task for job %s (attempt %d)", job_id, self.request.retries + 1)

    # ── 1. Mark as processing ─────────────────────────────────────────────────
    record = _load_record(job_id)
    record.status = JobStatus.PROCESSING
    record.celery_task_id = self.request.id
    record.retries = self.request.retries
    record.touch()
    _save_record(record)

    # ── 2. Process ────────────────────────────────────────────────────────────
    try:
        result = _simulate_processing(source, doc_type)
    except Exception as exc:
        retry_count = self.request.retries
        if retry_count < settings.TASK_MAX_RETRIES:
            # Exponential backoff: 2s, 4s, 8s …
            countdown = settings.TASK_RETRY_BACKOFF ** (retry_count + 1)
            logger.warning(
                "Job %s failed (attempt %d/%d). Retrying in %ds. Error: %s",
                job_id,
                retry_count + 1,
                settings.TASK_MAX_RETRIES,
                countdown,
                exc,
            )
            record.status = JobStatus.QUEUED   # back to queued while awaiting retry
            record.retries = retry_count + 1
            record.error = f"Transient error (will retry): {exc}"
            record.touch()
            _save_record(record)
            raise self.retry(exc=exc, countdown=countdown)
        raise  # exhausted retries → on_failure fires

    # ── 3. Persist success ────────────────────────────────────────────────────
    record = _load_record(job_id)   # re-read to get latest state
    record.status = JobStatus.COMPLETED
    record.result = result
    record.error = None
    record.touch()
    _save_record(record)
    logger.info("Job %s completed successfully.", job_id)

    # ── 4. Fire webhook (best-effort) ─────────────────────────────────────────
    if record.webhook_url:
        dispatch_webhook_sync(record.webhook_url, record)

    return result
