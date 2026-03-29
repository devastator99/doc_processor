"""
Tests for new features:
  - Batch submission
  - Idempotency keys
  - SSE streaming
  - Job statistics
  - Health detail endpoint
  - Circuit breaker
"""
from __future__ import annotations

import json
from io import BytesIO
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _fake_task_result():
    """A mock Celery AsyncResult-like object."""
    m = MagicMock()
    m.id = "celery-task-fake-id-001"
    return m


# ─────────────────────────────────────────────────────────────────────────────
# Batch Submission
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_batch_submit_success(async_client):
    """Batch endpoint should accept multiple URLs and return all job IDs."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp = await async_client.post(
            "/jobs/batch",
            json={
                "documents": [
                    {"url": "https://example.com/doc1.pdf"},
                    {"url": "https://example.com/doc2.pdf"},
                    {"url": "https://example.com/doc3.pdf"},
                ]
            },
        )
    assert resp.status_code == 202
    body = resp.json()
    assert body["total_submitted"] == 3
    assert len(body["jobs"]) == 3
    # Each job should have a unique job_id
    ids = [j["job_id"] for j in body["jobs"]]
    assert len(set(ids)) == 3


@pytest.mark.asyncio
async def test_batch_submit_with_webhooks(async_client):
    """Batch items can include individual webhook URLs."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp = await async_client.post(
            "/jobs/batch",
            json={
                "documents": [
                    {
                        "url": "https://example.com/doc1.pdf",
                        "webhook_url": "https://myapp.com/hook1",
                    },
                    {
                        "url": "https://example.com/doc2.pdf",
                        # No webhook
                    },
                ]
            },
        )
    assert resp.status_code == 202
    assert resp.json()["total_submitted"] == 2


@pytest.mark.asyncio
async def test_batch_submit_empty_list(async_client):
    """Empty documents list should be rejected."""
    resp = await async_client.post(
        "/jobs/batch",
        json={"documents": []},
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_batch_submit_too_many(async_client):
    """More than 50 documents should be rejected."""
    docs = [{"url": f"https://example.com/doc{i}.pdf"} for i in range(51)]
    resp = await async_client.post(
        "/jobs/batch",
        json={"documents": docs},
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_batch_jobs_appear_in_listing(async_client):
    """Batch-submitted jobs should appear in the job listing."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        batch_resp = await async_client.post(
            "/jobs/batch",
            json={
                "documents": [
                    {"url": "https://example.com/batch1.pdf"},
                    {"url": "https://example.com/batch2.pdf"},
                ]
            },
        )
    assert batch_resp.status_code == 202

    list_resp = await async_client.get("/jobs")
    assert list_resp.status_code == 200
    assert list_resp.json()["total"] == 2


# ─────────────────────────────────────────────────────────────────────────────
# Idempotency Keys
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_idempotency_key_prevents_duplicate(async_client):
    """Same idempotency key should return the same job_id."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp1 = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
            headers={"X-Idempotency-Key": "unique-key-123"},
        )
        resp2 = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
            headers={"X-Idempotency-Key": "unique-key-123"},
        )

    assert resp1.status_code == 202
    assert resp2.status_code == 202
    # Both should return the same job_id
    assert resp1.json()["job_id"] == resp2.json()["job_id"]


@pytest.mark.asyncio
async def test_different_idempotency_keys_create_different_jobs(async_client):
    """Different idempotency keys should create separate jobs."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp1 = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
            headers={"X-Idempotency-Key": "key-a"},
        )
        resp2 = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
            headers={"X-Idempotency-Key": "key-b"},
        )

    assert resp1.json()["job_id"] != resp2.json()["job_id"]


@pytest.mark.asyncio
async def test_no_idempotency_key_creates_new_jobs(async_client):
    """Without an idempotency key, each request creates a new job."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp1 = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )
        resp2 = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )

    assert resp1.json()["job_id"] != resp2.json()["job_id"]


# ─────────────────────────────────────────────────────────────────────────────
# Statistics
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_stats_empty(async_client):
    """Stats endpoint should work with no jobs."""
    resp = await async_client.get("/stats")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total_jobs"] == 0
    assert data["success_rate"] == 0
    assert "status_breakdown" in data
    assert "processing_time" in data


@pytest.mark.asyncio
async def test_stats_with_jobs(async_client):
    """Stats should reflect actual job data."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        for i in range(3):
            await async_client.post(
                "/jobs/submit/url",
                json={"url": f"https://example.com/doc{i}.pdf"},
            )

    resp = await async_client.get("/stats")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total_jobs"] == 3
    assert data["status_breakdown"]["queued"] == 3


@pytest.mark.asyncio
async def test_health_score_empty(async_client):
    """Health score should be 100 when no jobs exist."""
    resp = await async_client.get("/stats/health-score")
    assert resp.status_code == 200
    data = resp.json()
    assert data["score"] == 100
    assert data["grade"] == "A"


@pytest.mark.asyncio
async def test_health_score_with_jobs(async_client):
    """Health score should reflect job status distribution."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )

    resp = await async_client.get("/stats/health-score")
    assert resp.status_code == 200
    data = resp.json()
    assert "score" in data
    assert "grade" in data
    assert "components" in data
    assert 0 <= data["score"] <= 100


# ─────────────────────────────────────────────────────────────────────────────
# Health Detail
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_health_detail(async_client):
    """Detailed health endpoint should return extended info."""
    resp = await async_client.get("/health/detail")
    assert resp.status_code == 200
    data = resp.json()
    assert "uptime" in data
    assert "circuit_breakers" in data
    assert "configuration" in data
    assert "version" in data


# ─────────────────────────────────────────────────────────────────────────────
# SSE Streaming
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_stream_nonexistent_job(async_client):
    """Streaming a non-existent job should return 404."""
    resp = await async_client.get("/jobs/00000000-0000-0000-0000-000000000000/stream")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_stream_invalid_uuid(async_client):
    """Streaming with an invalid UUID should return 400."""
    resp = await async_client.get("/jobs/not-a-uuid/stream")
    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_stream_existing_job_returns_sse(async_client, fake_redis):
    """Streaming a completed job should return SSE events and terminate."""
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        submit = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )
    job_id = submit.json()["job_id"]

    # Mark the job as COMPLETED so the stream terminates immediately
    from app.infrastructure.redis_client import update_job_status
    from app.core.models import JobStatus
    await update_job_status(
        fake_redis, job_id, JobStatus.COMPLETED,
        result={"word_count": 100, "page_count": 1, "language": "en",
                "entities": ["Test"], "summary": "Done", "confidence": 0.95},
    )

    resp = await async_client.get(f"/jobs/{job_id}/stream")
    assert resp.status_code == 200
    assert "text/event-stream" in resp.headers.get("content-type", "")
    # Should contain at least one status_update event and a stream_end
    content = resp.text
    assert "status_update" in content
    assert "stream_end" in content


# ─────────────────────────────────────────────────────────────────────────────
# Circuit Breaker
# ─────────────────────────────────────────────────────────────────────────────

def test_circuit_breaker_stays_closed_on_success():
    """Circuit should stay CLOSED when calls succeed."""
    from app.utils.circuit_breaker import CircuitBreaker, CircuitState

    cb = CircuitBreaker("test-closed", failure_threshold=3)
    for _ in range(10):
        cb.call(lambda: "ok")
    assert cb.state == CircuitState.CLOSED
    assert cb.total_successes == 10
    assert cb.total_failures == 0


def test_circuit_breaker_opens_after_threshold():
    """Circuit should OPEN after failure_threshold consecutive failures."""
    from app.utils.circuit_breaker import CircuitBreaker, CircuitBreakerError, CircuitState

    cb = CircuitBreaker("test-open", failure_threshold=3, recovery_timeout=60)

    def failing():
        raise RuntimeError("boom")

    # Fail 3 times to trip the breaker
    for _ in range(3):
        with pytest.raises(RuntimeError):
            cb.call(failing)

    assert cb.state == CircuitState.OPEN

    # Next call should raise CircuitBreakerError (fail-fast)
    with pytest.raises(CircuitBreakerError):
        cb.call(lambda: "ok")


def test_circuit_breaker_resets_on_success():
    """A success in CLOSED state should reset the failure counter."""
    from app.utils.circuit_breaker import CircuitBreaker, CircuitState

    cb = CircuitBreaker("test-reset", failure_threshold=3)

    def failing():
        raise RuntimeError("boom")

    # Fail twice (below threshold)
    for _ in range(2):
        with pytest.raises(RuntimeError):
            cb.call(failing)

    # One success resets the counter
    cb.call(lambda: "ok")
    assert cb._failure_count == 0

    # Fail twice again — should NOT open (only 2 consecutive)
    for _ in range(2):
        with pytest.raises(RuntimeError):
            cb.call(failing)

    assert cb.state == CircuitState.CLOSED


def test_circuit_breaker_metrics():
    """Circuit breaker metrics should track calls accurately."""
    from app.utils.circuit_breaker import CircuitBreaker

    cb = CircuitBreaker("test-metrics", failure_threshold=5)

    # 3 successful calls
    for _ in range(3):
        cb.call(lambda: "ok")

    # 1 failure
    def _fail():
        raise RuntimeError("fail")

    with pytest.raises(RuntimeError):
        cb.call(_fail)

    metrics = cb.get_metrics()
    assert metrics["name"] == "test-metrics"
    assert metrics["total_calls"] == 4
    assert metrics["total_successes"] == 3
    assert metrics["total_failures"] == 1


def test_circuit_breaker_manual_reset():
    """Manual reset should close the circuit."""
    from app.utils.circuit_breaker import CircuitBreaker, CircuitState

    cb = CircuitBreaker("test-manual-reset", failure_threshold=2, recovery_timeout=9999)

    def failing():
        raise RuntimeError("boom")

    for _ in range(2):
        with pytest.raises(RuntimeError):
            cb.call(failing)

    assert cb.state == CircuitState.OPEN

    cb.reset()
    assert cb.state == CircuitState.CLOSED

    # Should work again
    result = cb.call(lambda: 42)
    assert result == 42
