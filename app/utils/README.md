# app/utils

Stateless helper modules. No database I/O; no Celery coupling.
Each module can be unit-tested with plain function calls and minimal stubs.

---

## Files

### `file_handler.py`

```python
async def validate_upload(file: UploadFile) -> tuple[str, bytes]
```

Validates an incoming `UploadFile` against two rules (both configurable via `Settings`):

| Rule | Setting | Default | Raises |
|------|---------|---------|--------|
| Extension must be in allowlist | `ALLOWED_EXTENSIONS` | `pdf txt docx png jpg jpeg` | `UnsupportedFileTypeError` |
| File size must not exceed limit | `MAX_UPLOAD_SIZE_MB` | `10 MB` | `FileTooLargeError` |

Returns `(filename, raw_bytes)` on success. The route handler then passes
`raw_bytes` to the storage layer or forwards the filename to the Celery task.

**Testing:**

```python
class MockUploadFile:
    def __init__(self, filename, content):
        self.filename = filename
        self._content = content
    async def read(self):
        return self._content

f = MockUploadFile("report.pdf", b"%PDF ...")
name, content = await validate_upload(f)
```

---

### `webhook.py`

Delivers a JSON POST to a caller-supplied URL when a job reaches a terminal state.

| Function | Context | Client |
|----------|---------|--------|
| `dispatch_webhook_sync(url, record)` | Celery worker (sync) | `httpx` synchronous |
| `dispatch_webhook_async(url, record)` | Reserved for future async route use | `httpx.AsyncClient` |

**Behaviour:**
- Retries up to `Settings.WEBHOOK_MAX_RETRIES` times (default 3) with exponential backoff.
- Bounded by `Settings.WEBHOOK_TIMEOUT_SECONDS` (default 5 s) per attempt.
- Failures are logged and swallowed — a webhook delivery failure never affects
  the job's recorded status or raises inside the task.

**Payload shape** mirrors `JobStatusResponse` (see `app/core/models.py`).

**Testing:** patch `dispatch_webhook_sync` at the call site:

```python
with patch("app.tasks.document_tasks.dispatch_webhook_sync"):
    ...
```
