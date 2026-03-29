"""
Central configuration – all values come from environment variables.
Pydantic Settings validates types and provides sane defaults for local dev.
"""
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # ── App ─────────────────────────────────────────────────────────────────
    APP_NAME: str = "DocProcessor API"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False

    # ── Redis ────────────────────────────────────────────────────────────────
    REDIS_URL: str = "redis://localhost:6379/0"
    # TTL for completed/failed job records (24 h)
    JOB_TTL_SECONDS: int = 86_400

    # ── Celery ───────────────────────────────────────────────────────────────
    CELERY_BROKER_URL: str = "redis://localhost:6379/1"
    CELERY_RESULT_BACKEND: str = "redis://localhost:6379/2"

    # ── CORS ─────────────────────────────────────────────────────────────────
    CORS_ALLOWED_ORIGINS: list[str] = ["http://localhost:3000"]

    # ── Rate limiting (per IP) ────────────────────────────────────────────────
    RATE_LIMIT_REQUESTS: int = 20        # max requests …
    RATE_LIMIT_WINDOW_SECONDS: int = 60  # … per minute

    # ── Processing ───────────────────────────────────────────────────────────
    PROCESSING_DELAY_MIN: int = 10   # seconds – simulated work
    PROCESSING_DELAY_MAX: int = 20

    # ── Retry policy ─────────────────────────────────────────────────────────
    TASK_MAX_RETRIES: int = 3
    TASK_RETRY_BACKOFF: int = 2          # exponential base (seconds)
    TASK_FAILURE_RATE: float = 0.15      # 15 % chance of simulated failure

    # ── File upload ───────────────────────────────────────────────────────────
    MAX_UPLOAD_SIZE_MB: int = 10
    ALLOWED_EXTENSIONS: list[str] = ["pdf", "txt", "docx", "png", "jpg", "jpeg"]

    # ── Webhook ───────────────────────────────────────────────────────────────
    WEBHOOK_TIMEOUT_SECONDS: int = 5
    WEBHOOK_MAX_RETRIES: int = 3


@lru_cache
def get_settings() -> Settings:
    """Return a cached singleton – safe to import anywhere."""
    return Settings()
