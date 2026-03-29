"""
Unit tests for the Redis job store and file validation utilities.
These tests run entirely in-memory (fakeredis) with no network I/O.
"""
from __future__ import annotations

import pytest
import fakeredis.aioredis as fake_aioredis

from app.core.exceptions import FileTooLargeError, UnsupportedFileTypeError
from app.core.models import DocumentType, JobRecord, JobStatus
from app.infrastructure.redis_client import (
    get_job,
    list_jobs,
    save_job,
    update_job_status,
)
from app.utils.file_handler import validate_upload


# ─────────────────────────────────────────────────────────────────────────────
# Fixtures
# ─────────────────────────────────────────────────────────────────────────────

@pytest.fixture
async def redis():
    client = fake_aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.flushall()
    await client.aclose()


def _make_record(**kwargs) -> JobRecord:
    defaults = dict(doc_type=DocumentType.URL, source="https://example.com/doc.pdf")
    defaults.update(kwargs)
    return JobRecord(**defaults)


# ─────────────────────────────────────────────────────────────────────────────
# Redis store
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_save_and_retrieve_job(redis):
    record = _make_record()
    await save_job(redis, record)

    fetched = await get_job(redis, record.job_id)
    assert fetched.job_id == record.job_id
    assert fetched.status == JobStatus.QUEUED
    assert fetched.source == "https://example.com/doc.pdf"


@pytest.mark.asyncio
async def test_get_nonexistent_job_raises(redis):
    from app.core.exceptions import JobNotFoundError
    with pytest.raises(JobNotFoundError):
        await get_job(redis, "does-not-exist")


@pytest.mark.asyncio
async def test_update_job_status_to_completed(redis):
    record = _make_record()
    await save_job(redis, record)

    mock_result = {"word_count": 500, "page_count": 3, "language": "en",
                   "entities": ["Acme"], "summary": "Test", "confidence": 0.95}
    updated = await update_job_status(
        redis, record.job_id, JobStatus.COMPLETED, result=mock_result
    )
    assert updated.status == JobStatus.COMPLETED
    assert updated.result == mock_result


@pytest.mark.asyncio
async def test_update_job_status_to_failed(redis):
    record = _make_record()
    await save_job(redis, record)

    updated = await update_job_status(
        redis, record.job_id, JobStatus.FAILED, error="Simulated crash"
    )
    assert updated.status == JobStatus.FAILED
    assert updated.error == "Simulated crash"


@pytest.mark.asyncio
async def test_list_jobs_returns_newest_first(redis):
    import asyncio
    for i in range(3):
        r = _make_record(source=f"https://example.com/doc{i}.pdf")
        await save_job(redis, r)
        await asyncio.sleep(0.01)  # ensure distinct timestamps

    total, records = await list_jobs(redis)
    assert total == 3
    # Sorted newest first → doc2 is last created
    assert "doc2" in records[0].source


@pytest.mark.asyncio
async def test_list_jobs_with_status_filter(redis):
    r1 = _make_record(source="https://a.com/1.pdf")
    r2 = _make_record(source="https://a.com/2.pdf")
    await save_job(redis, r1)
    await save_job(redis, r2)
    await update_job_status(redis, r1.job_id, JobStatus.COMPLETED,
                            result={"word_count": 1, "page_count": 1, "language": "en",
                                    "entities": [], "summary": "s", "confidence": 0.9})

    total, records = await list_jobs(redis, status_filter=JobStatus.QUEUED)
    assert total == 1
    assert records[0].job_id == r2.job_id


@pytest.mark.asyncio
async def test_list_jobs_pagination(redis):
    for i in range(6):
        await save_job(redis, _make_record(source=f"https://a.com/{i}.pdf"))

    total, page = await list_jobs(redis, offset=0, limit=4)
    assert total == 6
    assert len(page) == 4

    _, page2 = await list_jobs(redis, offset=4, limit=4)
    assert len(page2) == 2


# ─────────────────────────────────────────────────────────────────────────────
# File validation
# ─────────────────────────────────────────────────────────────────────────────

class MockUploadFile:
    """Minimal UploadFile stub for unit testing."""
    def __init__(self, filename: str, content: bytes):
        self.filename = filename
        self._content = content
        self._position = 0

    async def read(self) -> bytes:
        return self._content

    async def seek(self, position: int) -> None:
        self._position = position


@pytest.mark.asyncio
async def test_validate_upload_valid_pdf():
    f = MockUploadFile("report.pdf", b"%PDF fake content" * 100)
    name = await validate_upload(f)  # type: ignore[arg-type]
    assert name == "report.pdf"


@pytest.mark.asyncio
async def test_validate_upload_invalid_ext():
    f = MockUploadFile("virus.exe", b"MZ binary")
    with pytest.raises(UnsupportedFileTypeError):
        await validate_upload(f)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_validate_upload_too_large():
    big = b"X" * (11 * 1024 * 1024)  # 11 MB > 10 MB limit
    f = MockUploadFile("big.pdf", big)
    with pytest.raises(FileTooLargeError):
        await validate_upload(f)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_validate_upload_allowed_extensions():
    for ext in ["txt", "docx", "png", "jpg", "jpeg"]:
        f = MockUploadFile(f"test.{ext}", b"content")
        name = await validate_upload(f)  # type: ignore[arg-type]
        assert name == f"test.{ext}"
