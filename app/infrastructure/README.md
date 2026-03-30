# app/infrastructure

External-system wiring: Redis connection management and the Celery application factory.
This layer is the only place that speaks directly to Redis or the broker.

---

## Files

### `redis_client.py` — Redis connection management

Provides a Redis connection factory and utility functions for idempotency and caching.

| Function | Description |
|----------|-------------|
| `create_redis_pool()` | Creates and returns a `redis.asyncio.Redis` connection pool |
| `get_redis()` | FastAPI dependency that yields a Redis client from the pool |

---

### `celery_app.py` — Celery factory

Creates the `celery_app` singleton used throughout the codebase.

Key configuration:

| Setting | Value | Rationale |
|---------|-------|-----------|
| `task_serializer` | `json` | Safe, broker-agnostic |
| `task_acks_late` | `True` | Message only removed from queue after task succeeds or definitively fails — prevents silent loss on worker crash |
| `task_reject_on_worker_lost` | `True` | Complements `acks_late`: a killed worker rejects its tasks rather than silently acking them |
| `worker_prefetch_multiplier` | `1` | Each worker holds one task at a time — fair distribution under variable processing times |

Broker: `Settings.CELERY_BROKER_URL` (default `redis://localhost:6379/1`)  
Result backend: `Settings.CELERY_RESULT_BACKEND` (default `redis://localhost:6379/2`)

The result backend is used for Celery task result storage and Flower monitoring.

---

## Redis Database Usage

| DB | Purpose |
|----|---------|
| 0 | Reserved for future use (idempotency keys, caching) |
| 1 | Celery message broker |
| 2 | Celery result backend |

---

## Injecting mocks in tests

Routes receive the Redis client via FastAPI's `Depends(get_redis)`.
Tests override it:

```python
from app.dependencies import get_redis
app.dependency_overrides[get_redis] = lambda: mock_redis_instance
```
