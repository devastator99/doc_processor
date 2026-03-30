# app/core

Pure-Python domain layer. Contains models, enums, and typed exceptions.

**Dependency rule: this package imports nothing from the rest of `app/`.**
Routes, infrastructure, tasks, and utilities all depend on `core` — never the reverse.
This makes the domain logic independently testable and trivially portable.

---

## Files

### `models.py`

Single source of truth for every schema in the system.

| Class | Role |
|-------|------|
| `JobStatus` | Enum: `queued`, `processing`, `completed`, `failed` |
| `DocumentType` | Enum: `file`, `url` |
| `JobRecord` | Full job record — persisted in Redis as JSON, never returned raw to callers |
| `SubmitURLRequest` | Request body for `POST /jobs/submit/url` |
| `JobSubmitResponse` | Response for submission endpoints |
| `DocumentResult` | Extraction result nested inside `JobStatusResponse` |
| `JobStatusResponse` | Public job view returned by `GET /jobs/{id}` |
| `JobListResponse` | Paginated wrapper for `GET /jobs` |
| `HealthResponse` | Response for `GET /health` |

`JobRecord` is the one model that crosses every layer boundary:

```
API route  →  saves JobRecord to Redis
Celery task  →  loads JobRecord, mutates status/result, saves back
API route  →  loads JobRecord, projects into JobStatusResponse for caller
```

Serialisation uses Pydantic v2's `model_dump_json()` / `model_validate_json()`
directly — no intermediate DTO or ORM layer.

`JobRecord.touch()` bumps `updated_at` to `datetime.now(timezone.utc)`.
Call it before every `_save_record` / `save_job` call.

---

### `exceptions.py`

Typed exceptions raised by infrastructure and utility code, caught and mapped
to HTTP responses in the route handlers.

| Exception | HTTP status | Raised by |
|-----------|------------|-----------|
| `JobNotFoundError` | 404 | `redis_client.get_job` |
| `UnsupportedFileTypeError` | 422 | `utils.file_handler.validate_upload` |
| `FileTooLargeError` | 422 | `utils.file_handler.validate_upload` |

Using named exception types (rather than bare `ValueError`) means route
handlers can catch exactly the right error without pattern-matching on
string messages, and the mapping from business error → HTTP status code
lives in one place (`app/routes/jobs.py`).
