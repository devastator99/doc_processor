# Tests

The test suite runs entirely in-process — no real Redis server, no Celery broker, no network.
`fakeredis` replaces Redis; `unittest.mock` stubs Celery's broker machinery.

---

## File map

| File | Scope | What it covers |
|------|-------|----------------|
| `conftest.py` | Shared fixtures | Async `FakeRedis`, `AsyncClient` with dependency override, sync `TestClient` |
| `test_api.py` | Integration (routes) | Every HTTP endpoint: submission, status poll, listing, cancellation, rate limiting, validation |
| `test_store_and_utils.py` | Unit (infrastructure + utils) | Async Redis CRUD (`save_job`, `get_job`, `update_job_status`, `list_jobs`), file-upload validation |
| `test_tasks.py` | Unit (Celery task) | `_simulate_processing` internals, happy-path completion, retry + exponential-backoff |

---

## How the three test layers work

### `test_api.py` — route integration

Uses FastAPI's `AsyncClient` (from `httpx`) with `app.dependency_overrides` to inject
a `FakeRedis` instance in place of the real async Redis client.
`process_document.apply_async` is patched with `MagicMock` so no broker is needed.

```
AsyncClient → FastAPI routes → fakeredis (via dependency_overrides)
                             → mock apply_async (no broker)
```

### `test_store_and_utils.py` — infrastructure unit

Calls the Redis helper functions (`save_job`, etc.) and file validator directly,
feeding them a `FakeRedis` fixture. No HTTP layer involved.

```
test code → redis_client functions → fakeredis.aioredis.FakeRedis
          → validate_upload        → in-memory UploadFile stub
```

### `test_tasks.py` — task unit

Exercises the Celery task body without going through the broker.

**Happy path** — calls `process_document.run(...)`, which invokes the task body
with the real task instance as `self`. `_simulate_processing` and `_get_redis`
are patched so the test is instant and deterministic.

**Retry path** — calls `process_document.__wrapped__(...)` (the raw function,
with `self` already bound to the real task singleton) while patching `real_task.retry`
with a `fake_retry` that captures the `countdown` argument and raises
`celery.exceptions.Retry` — exactly what Celery's own machinery does.
This lets us assert the exponential-backoff value without a live broker.

```
test code → process_document.__wrapped__ (self = real task object)
          → patch.object(real_task, "retry", fake_retry)
          → fakeredis.FakeRedis (sync, via _get_redis patch)
```

---

## Running tests

```bash
# All tests — no Redis or Celery required
pytest

# Verbose output with short tracebacks
pytest -v --tb=short

# One file only
pytest tests/test_tasks.py -v

# One test by name
pytest -k "test_process_document_retries_on_failure" -v

# Coverage report
pytest --cov=app --cov-report=term-missing
```

---

## Key design choices

### Why `process_document.run()` for the happy path?

`Celery.run()` calls the task body directly without touching the broker.
The real task instance is used as `self`, so attributes like `self.request.retries`
behave exactly as they do in production — no `MagicMock` object stands in for them.

### Why `__wrapped__` + `patch.object(real_task, "retry", ...)` for the retry path?

`process_document.__wrapped__` is the underlying Python function with `self`
pre-bound to the real task singleton (`process_document` itself).
Patching `retry` on that same object means every call to `self.retry(...)` inside
the task body hits our `fake_retry`, which mirrors Celery's own behaviour of
raising `celery.exceptions.Retry`.

Using `types.MethodType` to rebind `__wrapped__` to a `MagicMock` is wrong:
it passes two positional arguments to a function whose signature accepts only one,
and a `MagicMock` swallows attribute access silently — hiding bugs in how the task
reads `self.request.retries`, `self.max_retries`, etc.

### Why `fakeredis` over `unittest.mock.patch` for Redis?

Patching individual Redis calls (`r.get`, `r.set`, `r.pipeline`) is fragile —
each internal implementation detail becomes a mock contract.
`fakeredis` implements the real Redis command semantics in memory, so the tests
exercise the actual pipelining, key-naming, and TTL logic without a server.

---

## Adding new tests

- **New route** → add an `@pytest.mark.asyncio` test to `test_api.py` using the `async_client` fixture.
- **New Redis helper** → add an `@pytest.mark.asyncio` test to `test_store_and_utils.py` using its local `redis` fixture.
- **New task** → follow the pattern in `test_tasks.py`: seed `_setup_sync_redis`, patch `_get_redis`, call `.run()` or `.__wrapped__()`.
- **New utility** → add a plain `def` or `async def` test to `test_store_and_utils.py`; no fixture needed if it's pure Python.
