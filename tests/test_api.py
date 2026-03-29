"""
API route tests.

Strategy:
- Celery tasks are mocked with unittest.mock so tests stay fast and
  deterministic (no actual 10-20 s sleep).
- Redis is replaced by fakeredis (see conftest.py).
- We test: submission, status polling, listing, cancellation,
  rate limiting, and validation edge-cases.
"""
from __future__ import annotations

import json
from io import BytesIO
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.core.models import JobStatus


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _fake_task_result():
    """A mock Celery AsyncResult-like object."""
    m = MagicMock()
    m.id = "celery-task-fake-id-001"
    return m


# ─────────────────────────────────────────────────────────────────────────────
# Health check
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_health_ok(async_client):
    with patch("app.routes.health._check_celery_sync", return_value="ok"):
        resp = await async_client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["redis"] == "ok"
    assert data["status"] == "ok"


# ─────────────────────────────────────────────────────────────────────────────
# File submission
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_submit_file_success(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp = await async_client.post(
            "/jobs/submit/file",
            files={"file": ("report.pdf", BytesIO(b"%PDF fake content"), "application/pdf")},
        )

    assert resp.status_code == 202
    body = resp.json()
    assert "job_id" in body
    assert body["status"] == JobStatus.QUEUED.value


@pytest.mark.asyncio
async def test_submit_file_invalid_extension(async_client):
    resp = await async_client.post(
        "/jobs/submit/file",
        files={"file": ("malware.exe", BytesIO(b"MZ binary"), "application/octet-stream")},
    )
    assert resp.status_code == 422
    assert "exe" in resp.json()["detail"].lower()


@pytest.mark.asyncio
async def test_submit_file_too_large(async_client):
    # Create a 15 MB payload (default limit is 10 MB)
    big_content = b"A" * (15 * 1024 * 1024)
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp = await async_client.post(
            "/jobs/submit/file",
            files={"file": ("big.pdf", BytesIO(big_content), "application/pdf")},
        )
    assert resp.status_code == 422
    assert "exceeds" in resp.json()["detail"].lower()


# ─────────────────────────────────────────────────────────────────────────────
# URL submission
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_submit_url_success(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/document.pdf"},
        )
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "queued"
    assert "job_id" in body


@pytest.mark.asyncio
async def test_submit_url_invalid_url(async_client):
    resp = await async_client.post(
        "/jobs/submit/url",
        json={"url": "not-a-url"},
    )
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_submit_url_with_webhook(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        resp = await async_client.post(
            "/jobs/submit/url",
            json={
                "url": "https://example.com/doc.pdf",
                "webhook_url": "https://myapp.com/webhook",
            },
        )
    assert resp.status_code == 202


# ─────────────────────────────────────────────────────────────────────────────
# Job status
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_get_job_status_queued(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        submit = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )
    job_id = submit.json()["job_id"]

    resp = await async_client.get(f"/jobs/{job_id}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["job_id"] == job_id
    assert data["status"] == "queued"
    assert data["result"] is None


@pytest.mark.asyncio
async def test_get_job_not_found(async_client):
    # Use a valid UUID format that doesn't exist
    resp = await async_client.get("/jobs/00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_job_invalid_uuid(async_client):
    """Non-UUID job_id should return 400."""
    resp = await async_client.get("/jobs/not-a-valid-uuid")
    assert resp.status_code == 400
    assert "Invalid job_id format" in resp.json()["detail"]


# ─────────────────────────────────────────────────────────────────────────────
# Job listing
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_list_jobs_empty(async_client):
    resp = await async_client.get("/jobs")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 0
    assert body["jobs"] == []


@pytest.mark.asyncio
async def test_list_jobs_pagination(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        for i in range(5):
            await async_client.post(
                "/jobs/submit/url",
                json={"url": f"https://example.com/doc{i}.pdf"},
            )

    resp = await async_client.get("/jobs?limit=3&offset=0")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 5
    assert len(body["jobs"]) == 3

    resp2 = await async_client.get("/jobs?limit=3&offset=3")
    assert len(resp2.json()["jobs"]) == 2


@pytest.mark.asyncio
async def test_list_jobs_status_filter(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )

    resp = await async_client.get("/jobs?status=queued")
    assert resp.json()["total"] == 1

    resp_none = await async_client.get("/jobs?status=completed")
    assert resp_none.json()["total"] == 0


# ─────────────────────────────────────────────────────────────────────────────
# Cancellation
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_cancel_queued_job(async_client):
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        submit = await async_client.post(
            "/jobs/submit/url",
            json={"url": "https://example.com/doc.pdf"},
        )
    job_id = submit.json()["job_id"]

    with patch("app.infrastructure.celery_app.celery_app.control.revoke"), \
         patch("app.routes.jobs.dispatch_webhook", new_callable=AsyncMock):
        cancel = await async_client.delete(f"/jobs/{job_id}")
    assert cancel.status_code == 204

    status_resp = await async_client.get(f"/jobs/{job_id}")
    assert status_resp.json()["status"] == "failed"
    assert "cancelled" in status_resp.json()["error"].lower()


@pytest.mark.asyncio
async def test_cancel_nonexistent_job(async_client):
    resp = await async_client.delete("/jobs/00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404


# ─────────────────────────────────────────────────────────────────────────────
# Rate limiting
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_rate_limit_enforced(async_client):
    """
    Hammer the submit endpoint beyond the per-IP limit (20 req/60s by default).
    At least one request should get a 429.
    """
    from app.config import get_settings
    limit = get_settings().RATE_LIMIT_REQUESTS

    got_429 = False
    with patch("app.routes.jobs.process_document.apply_async", return_value=_fake_task_result()):
        for _ in range(limit + 3):
            r = await async_client.post(
                "/jobs/submit/url",
                json={"url": "https://example.com/doc.pdf"},
            )
            if r.status_code == 429:
                got_429 = True
                assert "retry_after" in r.json()["detail"]
                break

    assert got_429, "Rate limiter did not trigger within expected request count"
