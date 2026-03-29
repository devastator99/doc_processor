"""
Domain models and Pydantic schemas.

Kept intentionally thin – these are the single source of truth for every
API request/response shape and the data that lives in Redis.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, HttpUrl, field_validator


# ── Enumerations ─────────────────────────────────────────────────────────────

class JobStatus(str, Enum):
    QUEUED = "queued"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class DocumentType(str, Enum):
    FILE = "file"
    URL = "url"


# ── Stored job record (lives in Redis as JSON) ────────────────────────────────

class JobRecord(BaseModel):
    """Full job record persisted in Redis. Never returned raw to callers."""

    job_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    status: JobStatus = JobStatus.QUEUED
    doc_type: DocumentType
    source: str                             # filename or URL
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    retries: int = 0
    webhook_url: str | None = None
    result: dict[str, Any] | None = None
    error: str | None = None
    celery_task_id: str | None = None

    def touch(self) -> None:
        """Bump updated_at to now."""
        self.updated_at = datetime.now(timezone.utc)


# ── API Request schemas ───────────────────────────────────────────────────────

class SubmitURLRequest(BaseModel):
    """Body for submitting a document via URL."""
    url: HttpUrl
    webhook_url: HttpUrl | None = Field(
        default=None,
        description="Optional URL to POST the result to when the job finishes.",
    )

    @field_validator("url")
    @classmethod
    def url_must_be_http(cls, v: HttpUrl) -> HttpUrl:
        if v.scheme not in ("http", "https"):
            raise ValueError("Only http/https URLs are supported.")
        return v


# ── API Response schemas ──────────────────────────────────────────────────────

class JobSubmitResponse(BaseModel):
    job_id: str
    status: JobStatus
    message: str


class DocumentResult(BaseModel):
    """Mock extraction result – returned when status == completed."""
    word_count: int
    page_count: int
    language: str
    entities: list[str]
    summary: str
    confidence: float


class JobStatusResponse(BaseModel):
    job_id: str
    status: JobStatus
    doc_type: DocumentType
    source: str
    created_at: datetime
    updated_at: datetime
    retries: int
    result: DocumentResult | None = None
    error: str | None = None


class JobListResponse(BaseModel):
    total: int
    jobs: list[JobStatusResponse]


class HealthResponse(BaseModel):
    status: str
    version: str
    redis: str
    celery: str
