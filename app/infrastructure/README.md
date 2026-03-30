# app/infrastructure

External-system wiring: async Redis CRUD and the Celery application factory.
This layer is the only place that speaks directly to Redis or the broker.

---

## Files

### `redis_client.py` — async job store

All functions are `async` and accept an injected `redis.asyncio.Redis` client,
making them trivially testable with `fakeredis.aioredis.FakeRedis`.

| Function | Description |
|----------|-------------|
| `save_job(redis, record)` | Serialize `JobRecord` to JSON and write to `job:{job_id}`. Also writes to the index key `jobs:index` (sorted set, score = created_at timestamp) so listing is O(log N) rather than `KEYS *`. |
| `get_job(redis, job_id)` | Fetch and deserialize. Raises `JobNotFoundError` if the key is absent. |
| `update_job_status(redis, job_id, status, *, result, error)` | Load → mutate → touch → save, inside a pipeline. Returns the updated `JobRecord`. |
| `list_jobs(redis, *, offset, limit, status_filter)` | Read job IDs from the sorted set (newest-first via `ZREVRANGE`), fetch records, optionally filter by status, apply pagination. Returns `(total, records)`. |

**Key schema:**

```
job:{uuid}      →  JSON string (JobRecord)
jobs:index      →  sorted set, member=job_id, score=created_at_timestamp
```

TTL is set on `job:{uuid}` when status reaches `COMPLETED` or `FAILED`
(value: `Settings.JOB_TTL_SECONDS`, default 24 h). The sorted-set index
entry is left in place but the corresponding key fetch returns `None`,
so stale entries are silently skipped during listing.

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

The result backend is configured but results are also persisted explicitly in
the job store (DB 0) for richer status tracking. The backend is kept for
Flower monitoring and potential future use.

---

## Injecting a fake in tests

Routes receive the Redis client via FastAPI's `Depends(get_redis)`.
Tests override it:

```python
from app.dependencies import get_redis
app.dependency_overrides[get_redis] = lambda: fake_redis_instance
```

Task-side Redis access goes through `_get_redis()` in `app/tasks/document_tasks.py`,
which is patched directly in task unit tests:

```python
with patch("app.tasks.document_tasks._get_redis", return_value=fake_r):
    ...
```
