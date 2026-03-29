"""
Health, readiness, and system metrics endpoints.

Provides:
  - GET /health         — liveness + readiness check (Redis, Celery)
  - GET /health/detail  — extended health with uptime, circuit breaker state, config
"""
import asyncio
import logging
from datetime import datetime, timezone

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, status
from fastapi.requests import Request
from fastapi.responses import JSONResponse

from app.config import get_settings
from app.core.models import HealthResponse
from app.dependencies import get_redis
from app.infrastructure.celery_app import celery_app
from app.utils.webhook import webhook_circuit_sync, webhook_circuit_async

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])


def _check_celery_sync() -> str:
    """Synchronous Celery inspector check, meant to run in a thread."""
    try:
        inspector = celery_app.control.inspect(timeout=1.0)
        active = inspector.ping()
        return "ok" if active else "no_workers"
    except Exception as exc:
        logger.warning("Celery health check failed: %s", exc)
        return "unavailable"


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Service health check",
    description="Returns liveness + readiness of Redis and Celery.",
)
async def health_check(redis: aioredis.Redis = Depends(get_redis)) -> JSONResponse:
    settings = get_settings()

    # Check Redis (async — non-blocking)
    try:
        await redis.ping()
        redis_status = "ok"
    except Exception as exc:
        logger.error("Redis health check failed: %s", exc)
        redis_status = "unavailable"

    # Check Celery in a thread to avoid blocking the async event loop
    loop = asyncio.get_running_loop()
    celery_status = await loop.run_in_executor(None, _check_celery_sync)

    overall = "ok" if (redis_status == "ok" and celery_status == "ok") else "degraded"
    http_status = status.HTTP_200_OK if overall == "ok" else status.HTTP_503_SERVICE_UNAVAILABLE

    return JSONResponse(
        status_code=http_status,
        content={
            "status": overall,
            "version": settings.APP_VERSION,
            "redis": redis_status,
            "celery": celery_status,
        },
    )


@router.get(
    "/health/detail",
    summary="Detailed system health",
    description=(
        "Extended health check with uptime, circuit breaker state, "
        "configuration summary, and dependency status."
    ),
)
async def health_detail(
    request: Request,
    redis: aioredis.Redis = Depends(get_redis),
) -> dict:
    """
    Returns detailed system health including:
      - Uptime
      - Redis info (memory, connected clients)
      - Circuit breaker states
      - Current configuration summary
    """
    settings = get_settings()
    now = datetime.now(timezone.utc)

    # Uptime
    started_at = getattr(request.app.state, "started_at", now)
    uptime_seconds = (now - started_at).total_seconds()
    hours, remainder = divmod(int(uptime_seconds), 3600)
    minutes, seconds = divmod(remainder, 60)

    # Redis info
    redis_info = {}
    try:
        info = await redis.info("memory")
        redis_info = {
            "status": "ok",
            "used_memory_human": info.get("used_memory_human", "unknown"),
            "peak_memory_human": info.get("used_memory_peak_human", "unknown"),
        }
    except Exception as exc:
        redis_info = {"status": "unavailable", "error": str(exc)}

    # Job counts (quick check)
    try:
        total_jobs = await redis.zcard("jobs:index")
    except Exception:
        total_jobs = "unavailable"

    return {
        "status": "ok" if redis_info.get("status") == "ok" else "degraded",
        "version": settings.APP_VERSION,
        "uptime": {
            "seconds": int(uptime_seconds),
            "human": f"{hours}h {minutes}m {seconds}s",
            "started_at": started_at.isoformat(),
        },
        "redis": redis_info,
        "total_jobs_tracked": total_jobs,
        "circuit_breakers": {
            "webhook_sync": webhook_circuit_sync.get_metrics(),
            "webhook_async": webhook_circuit_async.get_metrics(),
        },
        "configuration": {
            "rate_limit": f"{settings.RATE_LIMIT_REQUESTS} req / {settings.RATE_LIMIT_WINDOW_SECONDS}s",
            "max_upload_size": f"{settings.MAX_UPLOAD_SIZE_MB} MB",
            "job_ttl": f"{settings.JOB_TTL_SECONDS}s ({settings.JOB_TTL_SECONDS // 3600}h)",
            "max_retries": settings.TASK_MAX_RETRIES,
            "failure_rate": f"{settings.TASK_FAILURE_RATE * 100:.0f}%",
        },
        "checked_at": now.isoformat(),
    }
