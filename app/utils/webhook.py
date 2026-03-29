"""
Webhook dispatcher with circuit-breaker protection.

Two versions:
  - dispatch_webhook_sync  → used inside Celery tasks (sync context)
  - dispatch_webhook       → async version for use from FastAPI routes

Both implement a retry loop with exponential backoff AND are guarded by a
circuit breaker. If the target webhook endpoint is repeatedly failing,
the circuit opens and subsequent calls fail-fast — protecting worker
threads from being blocked by an unresponsive endpoint.

The circuit breaker is a singleton per-process (one for sync, one for async)
so state is shared across all webhook deliveries within a worker process.
"""
from __future__ import annotations

import asyncio
import logging
import time

import httpx

from app.config import get_settings
from app.core.models import JobRecord
from app.utils.circuit_breaker import CircuitBreaker, CircuitBreakerError

logger = logging.getLogger(__name__)

# ── Circuit breakers (one per delivery mode) ──────────────────────────────────
# Singleton instances so all webhook calls within a process share state.

webhook_circuit_sync = CircuitBreaker(
    name="webhook_sync",
    failure_threshold=5,
    recovery_timeout=30.0,
    success_threshold=2,
)

webhook_circuit_async = CircuitBreaker(
    name="webhook_async",
    failure_threshold=5,
    recovery_timeout=30.0,
    success_threshold=2,
)


def _build_payload(record: JobRecord) -> dict:
    return {
        "job_id": record.job_id,
        "status": record.status.value,
        "source": record.source,
        "completed_at": record.updated_at.isoformat(),
        "result": record.result,
        "error": record.error,
    }


def _do_post_sync(url: str, payload: dict, timeout: int) -> None:
    """Raw synchronous HTTP POST — called through the circuit breaker."""
    resp = httpx.post(
        url,
        json=payload,
        timeout=timeout,
        headers={"Content-Type": "application/json", "X-Source": "DocProcessor"},
    )
    resp.raise_for_status()


def dispatch_webhook_sync(url: str, record: JobRecord) -> None:
    """
    POST the job result to the caller's webhook URL.
    Retries up to WEBHOOK_MAX_RETRIES times with 2^n backoff.
    Protected by a circuit breaker to fail-fast if the endpoint is down.
    """
    settings = get_settings()
    payload = _build_payload(record)

    for attempt in range(1, settings.WEBHOOK_MAX_RETRIES + 1):
        try:
            webhook_circuit_sync.call(
                _do_post_sync, url, payload, settings.WEBHOOK_TIMEOUT_SECONDS
            )
            logger.info(
                "Webhook delivered for job %s → %s (attempt %d)",
                record.job_id, url, attempt,
            )
            return
        except CircuitBreakerError as cbe:
            logger.warning(
                "Webhook circuit breaker OPEN for job %s: %s",
                record.job_id, cbe,
            )
            return  # fail-fast — don't retry when circuit is open
        except Exception as exc:
            wait = 2 ** attempt
            logger.warning(
                "Webhook attempt %d/%d failed for job %s: %s. Retrying in %ds.",
                attempt, settings.WEBHOOK_MAX_RETRIES, record.job_id, exc, wait,
            )
            if attempt < settings.WEBHOOK_MAX_RETRIES:
                time.sleep(wait)

    logger.error(
        "Webhook permanently failed for job %s after %d attempts.",
        record.job_id, settings.WEBHOOK_MAX_RETRIES,
    )


async def dispatch_webhook(url: str, record: JobRecord) -> None:
    """Async version – uses httpx.AsyncClient with circuit breaker protection."""
    settings = get_settings()
    payload = _build_payload(record)

    async with httpx.AsyncClient() as client:
        for attempt in range(1, settings.WEBHOOK_MAX_RETRIES + 1):
            try:
                # Circuit breaker wraps the actual HTTP call
                # Since CB is sync, we call it with a lambda that
                # would raise synchronously — but for async we check state manually
                state = webhook_circuit_async.state
                if state.value == "open":
                    logger.warning(
                        "Async webhook circuit breaker OPEN for job %s",
                        record.job_id,
                    )
                    return

                resp = await client.post(
                    url,
                    json=payload,
                    timeout=settings.WEBHOOK_TIMEOUT_SECONDS,
                    headers={"Content-Type": "application/json", "X-Source": "DocProcessor"},
                )
                resp.raise_for_status()
                webhook_circuit_async._on_success()
                logger.info("Async webhook delivered for job %s", record.job_id)
                return
            except Exception as exc:
                webhook_circuit_async._on_failure()
                wait = 2 ** attempt
                logger.warning(
                    "Async webhook attempt %d/%d failed for job %s: %s. Retrying in %ds.",
                    attempt, settings.WEBHOOK_MAX_RETRIES, record.job_id, exc, wait,
                )
                if attempt < settings.WEBHOOK_MAX_RETRIES:
                    await asyncio.sleep(wait)

    logger.error(
        "Async webhook permanently failed for job %s after %d attempts.",
        record.job_id, settings.WEBHOOK_MAX_RETRIES,
    )
