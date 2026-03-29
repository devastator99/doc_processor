"""
Celery application factory.

Kept separate from FastAPI so the worker process can import this module
without pulling in the entire web layer (routes, middleware, etc.).
"""
from celery import Celery

from app.config import get_settings

settings = get_settings()

celery_app = Celery(
    "doc_processor",
    broker=settings.CELERY_BROKER_URL,
    backend=settings.CELERY_RESULT_BACKEND,
    include=["app.tasks.document_tasks"],
)

celery_app.conf.update(
    # Serialisation
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    # Timezone
    timezone="UTC",
    enable_utc=True,
    # Result TTL mirrors our job TTL so Redis doesn't fill up
    result_expires=settings.JOB_TTL_SECONDS,
    # Retry / reliability
    task_acks_late=True,           # only ack after the task succeeds
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,  # fair dispatch – one task at a time per worker
    # Visibility timeout must exceed the longest possible task + retries
    broker_transport_options={"visibility_timeout": 3600},
)
