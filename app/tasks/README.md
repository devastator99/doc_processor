# app/tasks

Celery task definitions for background document processing.

---

## Files

| File | Purpose |
|------|---------|
| `document_tasks.py` | The single Celery task (`process_document`), retry logic, and `_simulate_processing` mock |

---

## Task: `process_document`

Registered as `tasks.process_document`. Declared with `bind=True` so the task
receives its own instance as `self`, giving access to `self.request`, `self.retry()`, etc.

### Signature

```python
process_document(self, *, job_id: str, source: str, doc_type: str) -> dict
```

All parameters are **primitive types** so they serialise cleanly over the broker
(JSON by default). Complex objects like `JobRecord` are never passed across the wire.

### Execution flow

```
1. _load_record(job_id)          # fetch JobRecord from Redis
2. record.status = PROCESSING    # mark in-progress
3. _save_record(record)
4. _simulate_processing(...)     # may raise RuntimeError
   ├─ success → record.status = COMPLETED, _save_record, webhook
   └─ failure (retriable)
       ├─ retry_count < max → self.retry(countdown=backoff)
       └─ retry_count == max → re-raise → on_failure fires → FAILED
```

### Retry policy

Retries use **exponential backoff**:

```
countdown = TASK_RETRY_BACKOFF ** (retry_count + 1)
# defaults: 2**1=2s, 2**2=4s, 2**3=8s
```

The countdown is computed manually (not via `autoretry_for`) so the formula
remains explicit and testable.

`max_retries` is read from `Settings.TASK_MAX_RETRIES` (default 3).

### On permanent failure (`on_failure` hook)

`ProcessDocumentTask.on_failure` fires after all retries are exhausted:

- Sets `record.status = FAILED` and writes `record.error`
- Fires the webhook if one was registered
- Swallows inner exceptions (best-effort — a storage failure at this point
  should not crash the worker)

---

## Redis access: sync vs async

The task uses the **synchronous** `redis-py` client (`redis.from_url`), not
`redis.asyncio`. Celery workers run in a synchronous thread/process context;
mixing asyncio here would require `gevent` or `eventlet` pools, adding
complexity with no benefit.

The API layer (FastAPI routes) uses the **async** client (`redis.asyncio`) via
`app/infrastructure/redis_client.py`.

The `_redis_client` module-level singleton is initialised once per worker
process on first use (`_get_redis()`). It is patched in tests via:

```python
with patch("app.tasks.document_tasks._get_redis", return_value=fake_r):
    ...
```

---

## Testing the task

See [`tests/README.md`](../../tests/README.md) for the full rationale.
Quick reference:

```python
# Happy path
result = process_document.run(job_id=..., source=..., doc_type=...)

# Retry path — capture countdown without a broker
real_task = process_document._get_current_object()
with patch.object(real_task, "retry", side_effect=fake_retry):
    process_document.__wrapped__(job_id=..., source=..., doc_type=...)
```

**Never** use `types.MethodType` to rebind `__wrapped__` — it is already bound
to the real task singleton and rebinding it adds a second positional argument,
causing `TypeError`.

---

## Adding a new task

1. Define the function in this module (or a new file in `app/tasks/`).
2. Decorate with `@celery_app.task(bind=True, base=..., name="tasks.<name>")`.
3. Accept only primitive arguments.
4. Use `_get_redis()` for synchronous Redis access; `_save_record` / `_load_record` for job persistence.
5. Follow the same retry pattern: check `self.request.retries < max_retries`, compute countdown, call `self.retry(exc=exc, countdown=countdown)`.
6. Add a `on_failure` hook if terminal failure needs cleanup beyond the default.
