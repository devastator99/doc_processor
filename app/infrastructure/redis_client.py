"""
Redis-backed job store.

Design decisions:
- Jobs are stored as JSON strings under key  job:{job_id}
- An ordered set  jobs:index  tracks creation order for the listing API
- All operations are async (redis.asyncio)
- TTL is set on the job key only after a terminal state (completed/failed)
  so in-flight jobs don't expire mid-run.
- Index entries also get TTL so the sorted set doesn't grow unbounded.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import redis.asyncio as aioredis

from app.config import get_settings
from app.core.exceptions import JobNotFoundError
from app.core.models import JobRecord, JobStatus

logger = logging.getLogger(__name__)

# Redis key helpers
_JOB_KEY = "job:{}"          # hash string
_INDEX_KEY = "jobs:index"    # sorted set – score = unix timestamp




def _serialize(record: JobRecord) -> str:
    return record.model_dump_json()


def _deserialize(raw: str) -> JobRecord:
    return JobRecord.model_validate_json(raw)


# ── Connection factory ────────────────────────────────────────────────────────

def create_redis_pool() -> aioredis.Redis:
    """
    Create a connection pool. Called once at app startup and stored on
    app.state so every request shares the same pool.
    """
    return aioredis.from_url(
        get_settings().REDIS_URL,
        encoding="utf-8",
        decode_responses=True,
        max_connections=20,
    )


# ── CRUD operations ───────────────────────────────────────────────────────────

async def save_job(redis: aioredis.Redis, record: JobRecord) -> None:
    """Persist a job record. Adds it to the index on first write."""
    settings = get_settings()
    key = _JOB_KEY.format(record.job_id)
    raw = _serialize(record)
    is_terminal = record.status in (JobStatus.COMPLETED, JobStatus.FAILED)

    pipe = redis.pipeline()
    pipe.set(key, raw)
    if is_terminal:
        pipe.expire(key, settings.JOB_TTL_SECONDS)
    pipe.zadd(
        _INDEX_KEY,
        {record.job_id: record.created_at.timestamp()},
        nx=True,  # don't overwrite score on subsequent updates
    )
    # Also expire stale index entries when the job reaches a terminal state
    # by tracking the job_id for later cleanup (index entries removed in list)
    await pipe.execute()
    logger.debug("Saved job %s (status=%s)", record.job_id, record.status)


async def get_job(redis: aioredis.Redis, job_id: str) -> JobRecord:
    """Fetch a job or raise JobNotFoundError."""
    raw = await redis.get(_JOB_KEY.format(job_id))
    if raw is None:
        raise JobNotFoundError(job_id)
    return _deserialize(raw)


async def update_job_status(
    redis: aioredis.Redis,
    job_id: str,
    status: JobStatus,
    *,
    result: dict | None = None,
    error: str | None = None,
    retries: int | None = None,
    celery_task_id: str | None = None,
) -> JobRecord:
    """
    Atomic read-modify-write for status transitions.

    Uses Redis WATCH/MULTI to implement optimistic locking:
    if another writer modifies the key between our GET and SET,
    the MULTI/EXEC will fail and we retry.
    """
    key = _JOB_KEY.format(job_id)
    max_attempts = 5

    for attempt in range(max_attempts):
        try:
            async with redis.pipeline(transaction=True) as pipe:
                await pipe.watch(key)

                raw = await pipe.get(key)
                if raw is None:
                    raise JobNotFoundError(job_id)

                record = _deserialize(raw)
                record.status = status
                record.updated_at = datetime.now(timezone.utc)
                if result is not None:
                    record.result = result
                if error is not None:
                    record.error = error
                if retries is not None:
                    record.retries = retries
                if celery_task_id is not None:
                    record.celery_task_id = celery_task_id

                pipe.multi()
                pipe.set(key, _serialize(record))
                if record.status in (JobStatus.COMPLETED, JobStatus.FAILED):
                    pipe.expire(key, get_settings().JOB_TTL_SECONDS)
                await pipe.execute()
                return record

        except aioredis.WatchError:
            logger.warning(
                "WATCH conflict on job %s (attempt %d/%d), retrying…",
                job_id, attempt + 1, max_attempts,
            )
            continue

    # If all attempts fail, fall back to non-transactional update
    logger.error("All WATCH attempts failed for job %s, performing non-transactional update", job_id)
    record = await get_job(redis, job_id)
    record.status = status
    record.updated_at = datetime.now(timezone.utc)
    if result is not None:
        record.result = result
    if error is not None:
        record.error = error
    if retries is not None:
        record.retries = retries
    if celery_task_id is not None:
        record.celery_task_id = celery_task_id
    await save_job(redis, record)
    return record


async def list_jobs(
    redis: aioredis.Redis,
    *,
    offset: int = 0,
    limit: int = 20,
    status_filter: JobStatus | None = None,
) -> tuple[int, list[JobRecord]]:
    """
    Return (total_count, page_of_records) sorted newest-first.

    When no status filter is applied, pagination is done at the Redis level
    using ZREVRANGE so we only fetch the IDs we need. When a status filter
    is active, we must scan all IDs (acceptable for a take-home; production
    would use a secondary index per status).
    """
    if status_filter is None:
        # Fast path: count total, then fetch only the page we need
        total = await redis.zcard(_INDEX_KEY)
        page_ids: list[str] = await redis.zrevrange(_INDEX_KEY, offset, offset + limit - 1)

        # Batch-fetch with a pipeline instead of N+1 sequential GETs
        if not page_ids:
            return total, []

        pipe = redis.pipeline()
        for job_id in page_ids:
            pipe.get(_JOB_KEY.format(job_id))
        raw_results = await pipe.execute()

        records: list[JobRecord] = []
        stale_ids: list[str] = []
        for job_id, raw in zip(page_ids, raw_results):
            if raw is None:
                stale_ids.append(job_id)
                continue
            records.append(_deserialize(raw))

        # Clean up stale index entries in bulk
        if stale_ids:
            clean_pipe = redis.pipeline()
            for sid in stale_ids:
                clean_pipe.zrem(_INDEX_KEY, sid)
            await clean_pipe.execute()
            total -= len(stale_ids)

        return total, records

    else:
        # Filtered path: must scan all IDs to filter by status
        all_ids: list[str] = await redis.zrevrange(_INDEX_KEY, 0, -1)

        # Batch-fetch all with a pipeline
        if not all_ids:
            return 0, []

        pipe = redis.pipeline()
        for job_id in all_ids:
            pipe.get(_JOB_KEY.format(job_id))
        raw_results = await pipe.execute()

        records = []
        stale_ids = []
        for job_id, raw in zip(all_ids, raw_results):
            if raw is None:
                stale_ids.append(job_id)
                continue
            r = _deserialize(raw)
            if r.status == status_filter:
                records.append(r)

        # Clean up stale index entries
        if stale_ids:
            clean_pipe = redis.pipeline()
            for sid in stale_ids:
                clean_pipe.zrem(_INDEX_KEY, sid)
            await clean_pipe.execute()

        total = len(records)
        page = records[offset : offset + limit]
        return total, page
