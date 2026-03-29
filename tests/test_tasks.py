"""
Unit tests for the Celery document processing task.

We test the task logic directly (calling the underlying Python function)
without going through the broker, so tests are instant and deterministic.
"""
from __future__ import annotations

from unittest.mock import patch

import fakeredis
import pytest

from app.core.models import DocumentType, JobRecord, JobStatus


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _setup_sync_redis(record: JobRecord) -> fakeredis.FakeRedis:
    """Seed a fake synchronous Redis with a job record."""
    r = fakeredis.FakeRedis(decode_responses=True)
    r.set(f"job:{record.job_id}", record.model_dump_json())
    return r


# ─────────────────────────────────────────────────────────────────────────────
# Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_simulate_processing_returns_valid_result():
    """_simulate_processing should return a well-formed dict."""
    from app.tasks.document_tasks import _simulate_processing

    # Bug fix: now that _simulate_processing uses the seeded `rng` for both
    # the delay and the failure check, we patch random.Random so that every
    # method on the instance returns a safe value (no failure, instant delay).
    import random as _random

    safe_rng = _random.Random(0)
    safe_rng.random = lambda: 0.99   # above any TASK_FAILURE_RATE → no failure
    safe_rng.uniform = lambda a, b: a  # returns lower bound (0 for delay isn't valid; but time.sleep is mocked)

    with patch("app.tasks.document_tasks.random.Random", return_value=safe_rng):
        with patch("app.tasks.document_tasks.time.sleep"):
            result = _simulate_processing("report.pdf", "file")

    assert isinstance(result["word_count"], int)
    assert result["word_count"] > 0
    assert isinstance(result["page_count"], int)
    assert result["language"] in ("en", "fr", "de", "es")
    assert isinstance(result["entities"], list)
    assert 0 < result["confidence"] <= 1.0


def test_simulate_processing_raises_on_failure():
    """When rng.random() < TASK_FAILURE_RATE the task must raise RuntimeError."""
    from app.tasks.document_tasks import _simulate_processing

    import random as _random

    failing_rng = _random.Random(0)
    failing_rng.random = lambda: 0.0   # below any TASK_FAILURE_RATE → always fail
    failing_rng.uniform = lambda a, b: 0

    with patch("app.tasks.document_tasks.random.Random", return_value=failing_rng):
        with patch("app.tasks.document_tasks.time.sleep"):
            with pytest.raises(RuntimeError, match="Simulated transient"):
                _simulate_processing("doc.pdf", "file")


def test_process_document_success():
    """Happy path: task marks job COMPLETED and saves result."""
    record = JobRecord(doc_type=DocumentType.FILE, source="test.pdf")
    fake_r = _setup_sync_redis(record)

    mock_result = {
        "word_count": 999, "page_count": 5, "language": "en",
        "entities": ["BP"], "summary": "Test doc", "confidence": 0.91,
    }

    from app.tasks.document_tasks import process_document

    # process_document.run() calls the task body with the real task instance
    # as `self` — no need to construct a mock; the real object handles
    # self.request.retries etc. correctly in the test context.
    with patch("app.tasks.document_tasks._get_redis", return_value=fake_r):
        with patch("app.tasks.document_tasks._simulate_processing", return_value=mock_result):
            with patch("app.tasks.document_tasks.dispatch_webhook_sync"):
                result = process_document.run(
                    job_id=record.job_id,
                    source=record.source,
                    doc_type=record.doc_type.value,
                )

    assert result == mock_result
    saved_raw = fake_r.get(f"job:{record.job_id}")
    saved = JobRecord.model_validate_json(saved_raw)
    assert saved.status == JobStatus.COMPLETED
    assert saved.result["word_count"] == 999


def test_process_document_retries_on_failure():
    """
    On a simulated failure the task body must call self.retry(), which Celery
    implements by raising celery.exceptions.Retry. We verify:
      1. Retry is raised (not swallowed).
      2. The countdown follows the exponential-backoff formula (2^1 = 2s on attempt 0).
    """
    from celery.exceptions import Retry

    record = JobRecord(doc_type=DocumentType.URL, source="https://example.com/doc.pdf")
    fake_r = _setup_sync_redis(record)

    from app.tasks.document_tasks import process_document

    # process_document is the Celery task instance itself.
    # Patch its .retry() method so we can assert on the countdown value
    # without needing a live broker. process_document.run() executes the
    # task body with `self` bound to process_document, so patching
    # process_document.retry is exactly the object the body calls.
    captured: dict = {}

    def fake_retry(exc=None, countdown=None, **kwargs):
        captured["countdown"] = countdown
        raise Retry(str(exc), exc)

    with patch("app.tasks.document_tasks._get_redis", return_value=fake_r), \
         patch("app.tasks.document_tasks._simulate_processing",
               side_effect=RuntimeError("Simulated transient processing failure")), \
         patch.object(process_document, "retry", side_effect=fake_retry):

        with pytest.raises(Retry):
            process_document.run(
                job_id=record.job_id,
                source=record.source,
                doc_type=record.doc_type.value,
            )

    # Exponential backoff: base ** (attempt + 1) = 2 ** (0 + 1) = 2
    assert captured["countdown"] == 2
