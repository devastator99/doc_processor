"""
FastAPI application factory.

Startup/shutdown is handled via the `lifespan` context manager (the modern
pattern – no @app.on_event decorators which are deprecated in FastAPI 0.95+).

Features:
  - Structured logging with correlation IDs
  - Request timing middleware (X-Process-Time-Ms header)
  - Global exception handlers with typed error responses
  - CORS configuration via environment variables
  - Graceful shutdown with Redis pool cleanup
"""
from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.config import get_settings
from app.core.exceptions import (
    DocProcessorError,
    FileTooLargeError,
    JobNotFoundError,
    UnsupportedFileTypeError,
)
from app.infrastructure.redis_client import create_redis_pool
from app.routes import health, jobs, stats, streaming

logger = logging.getLogger(__name__)


# ── Logging setup ─────────────────────────────────────────────────────────────
def _setup_logging() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=logging.DEBUG if settings.DEBUG else logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


_setup_logging()


# ── Exception → HTTP status mapping ──────────────────────────────────────────

_EXCEPTION_STATUS_MAP: dict[type, int] = {
    JobNotFoundError: status.HTTP_404_NOT_FOUND,
    FileTooLargeError: 422,
    UnsupportedFileTypeError: 422,
}


# ── Lifespan ──────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Open connections on startup; close cleanly on shutdown."""
    settings = get_settings()
    logger.info("Starting %s v%s", settings.APP_NAME, settings.APP_VERSION)

    # Store startup time for uptime calculation
    app.state.started_at = datetime.now(timezone.utc)

    app.state.redis = create_redis_pool()
    logger.info("Redis pool created → %s", settings.REDIS_URL)
    yield
    logger.info("Shutting down – closing Redis pool …")
    await app.state.redis.aclose()
    logger.info("Shutdown complete.")


# ── App factory ───────────────────────────────────────────────────────────────

def create_app() -> FastAPI:
    settings = get_settings()
    application = FastAPI(
        title=settings.APP_NAME,
        version=settings.APP_VERSION,
        description=(
            "Production-grade asynchronous document processing API.\n\n"
            "## Features\n"
            "- **File & URL submission** with validation and rate limiting\n"
            "- **Batch processing** — submit up to 50 documents in one request\n"
            "- **Real-time streaming** via Server-Sent Events (SSE)\n"
            "- **Idempotent submissions** with `X-Idempotency-Key` header\n"
            "- **Circuit breaker** protected webhook delivery\n"
            "- **Job analytics** with health scoring and processing metrics\n"
            "- **Exponential backoff retries** with configurable failure rate\n"
        ),
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_tags=[
            {"name": "health", "description": "Service health and readiness checks"},
            {"name": "jobs", "description": "Document submission, status, listing, cancellation"},
            {"name": "streaming", "description": "Real-time job status via Server-Sent Events"},
            {"name": "statistics", "description": "Job analytics, metrics, and health scoring"},
        ],
    )

    # ── CORS (origins configurable via CORS_ALLOWED_ORIGINS env var) ──────
    application.add_middleware(
        CORSMiddleware,
        allow_origins=settings.CORS_ALLOWED_ORIGINS,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["Content-Type", "Authorization", "X-Request-ID", "X-Idempotency-Key"],
    )

    # ── Request ID + timing middleware ────────────────────────────────────────
    @application.middleware("http")
    async def request_context_middleware(request: Request, call_next):
        # Use client-provided request ID or generate one
        request_id = request.headers.get("x-request-id", str(uuid.uuid4())[:8])
        start = time.perf_counter()
        response = await call_next(request)
        elapsed = (time.perf_counter() - start) * 1000
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Process-Time-Ms"] = f"{elapsed:.2f}"
        logger.info(
            "%s %s → %d (%.1fms) [%s]",
            request.method, request.url.path,
            response.status_code, elapsed, request_id,
        )
        return response

    # ── Global exception handlers ─────────────────────────────────────────────
    @application.exception_handler(DocProcessorError)
    async def app_error_handler(request: Request, exc: DocProcessorError):
        # Use appropriate HTTP status per exception type, defaulting to 400
        http_status = _EXCEPTION_STATUS_MAP.get(type(exc), status.HTTP_400_BAD_REQUEST)
        return JSONResponse(
            status_code=http_status,
            content={"error": type(exc).__name__, "detail": str(exc)},
        )

    @application.exception_handler(Exception)
    async def unhandled_error_handler(request: Request, exc: Exception):
        logger.exception("Unhandled exception on %s %s", request.method, request.url)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"error": "InternalServerError", "detail": "An unexpected error occurred."},
        )

    # ── Routers ───────────────────────────────────────────────────────────────
    application.include_router(health.router)
    application.include_router(jobs.router)
    application.include_router(streaming.router)
    application.include_router(stats.router)

    return application


app = create_app()
