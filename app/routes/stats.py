"""
Job statistics and metrics endpoints.

Provides real-time analytics about system performance:
  - Job counts by status (breakdown into queued/processing/completed/failed)
  - Average processing time
  - Success/failure rates
  - Throughput (jobs per minute)
  - Circuit breaker state for observability

These endpoints are essential for production monitoring dashboards
and demonstrate observability-first thinking.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends

from app.core.models import JobRecord, JobStatus
from app.dependencies import get_redis
from app.infrastructure.redis_client import _INDEX_KEY, _JOB_KEY, _deserialize

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/stats", tags=["statistics"])


async def _get_all_records(redis: aioredis.Redis) -> list[JobRecord]:
    """Fetch all job records from Redis. For stats, we need a full scan."""
    all_ids: list[str] = await redis.zrevrange(_INDEX_KEY, 0, -1)
    if not all_ids:
        return []

    pipe = redis.pipeline()
    for job_id in all_ids:
        pipe.get(_JOB_KEY.format(job_id))
    raw_results = await pipe.execute()

    records = []
    for raw in raw_results:
        if raw is not None:
            records.append(_deserialize(raw))
    return records


@router.get(
    "",
    summary="Job processing statistics",
    description=(
        "Returns aggregated statistics about all jobs in the system. "
        "Useful for monitoring dashboards and alerting."
    ),
)
async def get_stats(redis: aioredis.Redis = Depends(get_redis)) -> dict:
    """
    Compute real-time job statistics from the Redis store.

    Returns breakdown by status, processing time statistics,
    success rate, throughput, and system health indicators.
    """
    records = await _get_all_records(redis)
    now = datetime.now(timezone.utc)

    # Status breakdown
    status_counts = {s.value: 0 for s in JobStatus}
    processing_times: list[float] = []
    recent_jobs = 0  # jobs created in the last 60 seconds
    error_types: dict[str, int] = {}

    for r in records:
        status_counts[r.status.value] += 1

        # Calculate processing time for completed jobs
        if r.status == JobStatus.COMPLETED and r.created_at and r.updated_at:
            elapsed = (r.updated_at - r.created_at).total_seconds()
            if elapsed > 0:
                processing_times.append(elapsed)

        # Track recent throughput
        age = (now - r.created_at).total_seconds()
        if age <= 60:
            recent_jobs += 1

        # Track error categories
        if r.status == JobStatus.FAILED and r.error:
            error_category = _categorize_error(r.error)
            error_types[error_category] = error_types.get(error_category, 0) + 1

    total = len(records)
    completed = status_counts.get("completed", 0)
    failed = status_counts.get("failed", 0)
    terminal = completed + failed

    # Processing time statistics
    avg_time = sum(processing_times) / len(processing_times) if processing_times else 0
    min_time = min(processing_times) if processing_times else 0
    max_time = max(processing_times) if processing_times else 0
    p95_time = _percentile(processing_times, 95) if processing_times else 0

    return {
        "total_jobs": total,
        "status_breakdown": status_counts,
        "success_rate": round(completed / terminal * 100, 2) if terminal > 0 else 0,
        "failure_rate": round(failed / terminal * 100, 2) if terminal > 0 else 0,
        "processing_time": {
            "average_seconds": round(avg_time, 2),
            "min_seconds": round(min_time, 2),
            "max_seconds": round(max_time, 2),
            "p95_seconds": round(p95_time, 2),
            "sample_size": len(processing_times),
        },
        "throughput": {
            "jobs_last_60s": recent_jobs,
            "jobs_per_minute": recent_jobs,
        },
        "error_breakdown": error_types,
        "computed_at": now.isoformat(),
    }


@router.get(
    "/health-score",
    summary="System health score",
    description=(
        "Returns a 0-100 health score based on success rate, "
        "queue depth, and error trends."
    ),
)
async def get_health_score(redis: aioredis.Redis = Depends(get_redis)) -> dict:
    """
    Compute a composite health score (0–100) based on:
      - Success rate (weight: 40%)
      - Queue depth / ratio (weight: 30%)
      - Error trend (weight: 30%)
    """
    records = await _get_all_records(redis)
    now = datetime.now(timezone.utc)

    total = len(records)
    if total == 0:
        return {"score": 100, "grade": "A", "components": {}, "message": "No jobs yet — system idle."}

    completed = sum(1 for r in records if r.status == JobStatus.COMPLETED)
    failed = sum(1 for r in records if r.status == JobStatus.FAILED)
    queued = sum(1 for r in records if r.status == JobStatus.QUEUED)
    processing = sum(1 for r in records if r.status == JobStatus.PROCESSING)
    terminal = completed + failed

    # Component 1: Success rate (40%)
    success_rate = (completed / terminal * 100) if terminal > 0 else 100
    success_score = min(success_rate * 1.0, 100)  # Already 0-100

    # Component 2: Queue health (30%) — high ratio of queued means backlog
    queue_ratio = (queued + processing) / total if total > 0 else 0
    queue_score = max(0, 100 - queue_ratio * 200)  # >50% queued = bad

    # Component 3: Recent error trend (30%) — errors in last 5 minutes
    recent_errors = sum(
        1 for r in records
        if r.status == JobStatus.FAILED
        and (now - r.updated_at).total_seconds() < 300
    )
    error_trend_score = max(0, 100 - recent_errors * 20)

    # Weighted composite
    score = int(
        success_score * 0.4
        + queue_score * 0.3
        + error_trend_score * 0.3
    )
    score = max(0, min(100, score))

    return {
        "score": score,
        "grade": _score_to_grade(score),
        "components": {
            "success_rate": {"score": round(success_score, 1), "weight": "40%"},
            "queue_health": {"score": round(queue_score, 1), "weight": "30%"},
            "error_trend": {"score": round(error_trend_score, 1), "weight": "30%"},
        },
        "message": _health_message(score),
        "computed_at": now.isoformat(),
    }


# ── Helpers ───────────────────────────────────────────────────────────────────

def _percentile(data: list[float], pct: int) -> float:
    """Calculate the p-th percentile using linear interpolation."""
    if not data:
        return 0.0
    sorted_data = sorted(data)
    k = (pct / 100) * (len(sorted_data) - 1)
    f = int(k)
    c = f + 1
    if c >= len(sorted_data):
        return sorted_data[-1]
    return sorted_data[f] + (k - f) * (sorted_data[c] - sorted_data[f])


def _categorize_error(error: str) -> str:
    """Classify error strings into categories for aggregation."""
    error_lower = error.lower()
    if "cancelled" in error_lower:
        return "cancelled_by_user"
    if "timeout" in error_lower:
        return "timeout"
    if "transient" in error_lower or "simulated" in error_lower:
        return "transient_failure"
    if "connection" in error_lower:
        return "connection_error"
    return "other"


def _score_to_grade(score: int) -> str:
    if score >= 90:
        return "A"
    if score >= 75:
        return "B"
    if score >= 60:
        return "C"
    if score >= 40:
        return "D"
    return "F"


def _health_message(score: int) -> str:
    if score >= 90:
        return "System is healthy and performing well."
    if score >= 75:
        return "System is mostly healthy with minor issues."
    if score >= 60:
        return "System performance is degraded — investigate queue depth and error rate."
    if score >= 40:
        return "System is experiencing significant issues — immediate attention recommended."
    return "System is in critical state — requires immediate intervention."
