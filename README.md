# DocProcessor API

> Production-grade asynchronous document processing API built with **FastAPI + Celery + Redis**.  
> Accepts documents (file upload or URL), processes them in the background, exposes job-status polling, webhook callbacks, rate limiting, and a full job listing API.

---

## ✨ Highlights — What Makes This Stand Out

| Feature | Why It Matters |
|---------|---------------|
| **Circuit Breaker** on webhooks | Prevents cascading failures — if a webhook endpoint is down, workers fail-fast instead of blocking. Classic distributed systems pattern (Martin Fowler). |
| **Server-Sent Events (SSE)** | Real-time status streaming — clients don't need to poll. Demonstrates async generator expertise. |
| **Batch Submission** | Submit up to 50 documents in one request with pipelined Redis writes — O(1) round-trips. |
| **Idempotency Keys** | `X-Idempotency-Key` header prevents duplicate submissions on network retries (Stripe API pattern). |
| **Health Scoring** | Composite 0–100 health score with weighted components (success rate, queue depth, error trends). |
| **Job Analytics** | Real-time stats: processing time percentiles (p95), throughput, error categorisation, success rates. |
| **Optimistic Locking** | Redis WATCH/MULTI for atomic read-modify-write — no lost updates under concurrency. |
| **52 Tests, 0.8s** | Full coverage including circuit breaker state transitions, idempotency, streaming, batch, and all edge cases. |

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)  
2. [Project Structure](#project-structure)  
3. [Quick Start — Docker Compose](#quick-start--docker-compose)  
4. [Local Development (no Docker)](#local-development-no-docker)  
5. [API Reference](#api-reference)  
6. [Request & Response Examples](#request--response-examples)  
7. [Design Decisions](#design-decisions)  
8. [Configuration Reference](#configuration-reference)  
9. [Running Tests](#running-tests)  
10. [Scaling & Production Notes](#scaling--production-notes)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                         Client / Caller                         │
└───────────────────────────────────┬─────────────────────────────┘
                                    │ HTTP
                        ┌───────────▼───────────┐
                        │   FastAPI (Uvicorn)    │
                        │   app/main.py          │
                        │                        │
                        │  ┌──────────────────┐  │
                        │  │  Rate Limiter    │  │  ← per-IP, Redis-backed
                        │  │  (Dependency)    │  │
                        │  └──────────────────┘  │
                        │  ┌──────────────────┐  │
                        │  │  Idempotency     │  │  ← X-Idempotency-Key
                        │  │  (Redis SETNX)   │  │
                        │  └──────────────────┘  │
                        │  ┌──────────────────┐  │
                        │  │  Routes          │  │
                        │  │  /jobs, /health  │  │
                        │  │  /stats, /stream │  │
                        │  └──────────────────┘  │
                        └───┬───────────────┬────┘
                            │               │
                   save job │               │ enqueue task
                            ▼               ▼
                  ┌──────────────┐   ┌──────────────┐
                  │   Redis DB0  │   │   Redis DB1   │
                  │  (job store) │   │ (Celery broker│
                  └──────────────┘   └──────┬───────┘
                                            │
                                  ┌─────────▼──────────┐
                                  │   Celery Worker(s)  │
                                  │   app/tasks/        │
                                  │                     │
                                  │  1. Mark PROCESSING │
                                  │  2. Simulate work   │
                                  │  3. Retry on fail   │
                                  │  4. Mark COMPLETED  │
                                  │  5. Fire webhook    │
                                  │     (circuit-       │
                                  │      breaker        │
                                  │      protected)     │
                                  └─────────────────────┘
```

---

## Project Structure

```
doc-processor/
├── app/
│   ├── main.py                  # App factory, lifespan, middleware, error handlers
│   ├── config.py                # Pydantic Settings – all env-var config
│   ├── dependencies.py          # FastAPI Depends() providers (Redis, rate limiter)
│   ├── core/
│   │   ├── models.py            # Domain models, Pydantic schemas, enums
│   │   └── exceptions.py        # Custom typed exceptions
│   ├── infrastructure/
│   │   ├── celery_app.py        # Celery factory + configuration
│   │   └── redis_client.py      # Async Redis CRUD with optimistic locking
│   ├── models/                  # (Reserved – currently empty)
│   ├── routes/
│   │   ├── health.py            # GET /health, GET /health/detail
│   │   ├── jobs.py              # POST /jobs/submit/*, /jobs/batch, GET/DELETE /jobs/*
│   │   ├── stats.py             # GET /stats, GET /stats/health-score
│   │   └── streaming.py         # GET /jobs/{id}/stream (SSE)
│   ├── tasks/
│   │   └── document_tasks.py    # Celery task, retry logic, webhook dispatch
│   └── utils/
│       ├── circuit_breaker.py   # Thread-safe circuit breaker (3-state)
│       ├── file_handler.py      # Upload validation (size, extension)
│       ├── idempotency.py       # X-Idempotency-Key support (Redis SETNX)
│       └── webhook.py           # HTTP webhook delivery with circuit breaker
├── alembic/                     # Database migration scaffolding (reserved)
├── tests/
│   ├── conftest.py              # Shared fixtures (fakeredis, async test client)
│   ├── test_api.py              # Route integration tests (16 tests)
│   ├── test_new_features.py     # Batch, idempotency, SSE, stats, CB (21 tests)
│   ├── test_store_and_utils.py  # Redis store + file validation (11 tests)
│   └── test_tasks.py            # Celery task unit tests (4 tests)
├── uploads/                     # Default upload directory
├── Dockerfile                   # FastAPI image (multi-stage, non-root)
├── Dockerfile.worker            # Celery worker image
├── docker-compose.yml           # Full stack (Redis + API + Worker + Flower)
├── requirements.txt
├── pyproject.toml               # pytest config
└── .env.example                 # Template – copy to .env
```

---

## Quick Start — Docker Compose

### Prerequisites
- Docker ≥ 24 and Docker Compose v2

```bash
# 1. Clone / enter project
git clone <your-repo-url>
cd doc-processor

# 2. Create env file
cp .env.example .env

# 3. Build and start all services
docker compose up --build

# 4. Verify everything is running
curl http://localhost:8000/health
```

**Services exposed:**

| Service | URL |
|---------|-----|
| FastAPI docs (Swagger) | http://localhost:8000/docs |
| FastAPI docs (ReDoc) | http://localhost:8000/redoc |
| Health check | http://localhost:8000/health |
| Detailed health | http://localhost:8000/health/detail |
| Job statistics | http://localhost:8000/stats |
| Flower (Celery monitor) | http://localhost:5555 |
| Redis | localhost:6379 |

### Scaling workers

```bash
# Run 3 parallel worker containers
docker compose up --scale worker=3
```

---

## Local Development (no Docker)

```bash
# Requires: Python 3.11+, Redis running locally

# 1. Create virtualenv
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Copy env
cp .env.example .env

# 4. Start Redis (separate terminal or background)
redis-server

# 5. Start FastAPI
uvicorn app.main:app --reload --port 8000

# 6. Start Celery worker (separate terminal)
celery -A app.infrastructure.celery_app.celery_app worker \
  --loglevel=info --concurrency=4

# Optional: Flower monitoring
celery -A app.infrastructure.celery_app.celery_app flower --port=5555
```

---

## API Reference

### `POST /jobs/submit/file`
Upload a document file for processing.

| | |
|---|---|
| **Auth** | None (rate-limited by IP) |
| **Content-Type** | `multipart/form-data` |
| **Returns** | `202 Accepted` + `{ job_id, status, message }` |
| **Idempotency** | `X-Idempotency-Key` header (optional) |

**Query params:**
- `webhook_url` (optional) — URL to POST result to on completion

---

### `POST /jobs/submit/url`
Submit a publicly accessible document URL.

| | |
|---|---|
| **Content-Type** | `application/json` |
| **Returns** | `202 Accepted` + `{ job_id, status, message }` |
| **Idempotency** | `X-Idempotency-Key` header (optional) |

---

### `POST /jobs/batch` ✨ NEW
Submit up to 50 documents in a single request.

| | |
|---|---|
| **Content-Type** | `application/json` |
| **Returns** | `202 Accepted` + `{ total_submitted, jobs[], message }` |

```json
{
  "documents": [
    { "url": "https://example.com/doc1.pdf", "webhook_url": "https://..." },
    { "url": "https://example.com/doc2.pdf" }
  ]
}
```

---

### `GET /jobs/{job_id}`
Fetch job status and result.

**Possible `status` values:**

| Status | Meaning |
|--------|---------|
| `queued` | Task is waiting in Celery queue |
| `processing` | Worker has picked up the task |
| `completed` | Processing finished; `result` field populated |
| `failed` | All retries exhausted; `error` field populated |

---

### `GET /jobs/{job_id}/stream` ✨ NEW
Real-time job status streaming via Server-Sent Events.

```bash
curl -N http://localhost:8000/jobs/{job_id}/stream
```

Events: `status_update`, `stream_end`, `error`, `timeout`  
Heartbeats every ~10s to keep connection alive through proxies.

---

### `GET /jobs`
List all jobs, newest first.

**Query params:**
- `offset` (int, default 0)
- `limit` (int, default 20, max 100)
- `status` — filter by status value

---

### `DELETE /jobs/{job_id}`
Cancel a queued or processing job. Returns `409 Conflict` on terminal states (completed/failed).

---

### `GET /stats` ✨ NEW
Real-time job analytics: status breakdown, success/failure rates, processing time percentiles (p95), throughput, error categorisation.

---

### `GET /stats/health-score` ✨ NEW
Composite health score (0–100) with grade (A–F). Weighted components: success rate (40%), queue health (30%), error trend (30%).

---

### `GET /health`
Liveness + readiness check. Returns Redis and Celery status.

---

### `GET /health/detail` ✨ NEW
Extended health: uptime, Redis memory, circuit breaker states, configuration summary.

---

## Request & Response Examples

### Submit a file

```bash
curl -X POST http://localhost:8000/jobs/submit/file \
  -F "file=@/path/to/report.pdf" \
  -H "X-Idempotency-Key: unique-upload-key-123"
```

```json
{
  "job_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "status": "queued",
  "message": "Job queued. Poll GET /jobs/3fa85f64-... for status."
}
```

---

### Batch submit

```bash
curl -X POST http://localhost:8000/jobs/batch \
  -H "Content-Type: application/json" \
  -d '{
    "documents": [
      {"url": "https://example.com/report1.pdf"},
      {"url": "https://example.com/report2.pdf", "webhook_url": "https://myapp.com/hook"}
    ]
  }'
```

```json
{
  "total_submitted": 2,
  "jobs": [
    {"job_id": "aaa...", "status": "queued", "message": "..."},
    {"job_id": "bbb...", "status": "queued", "message": "..."}
  ],
  "message": "Successfully queued 2 documents for processing."
}
```

---

### Real-time SSE streaming

```bash
curl -N http://localhost:8000/jobs/3fa85f64-.../stream
```

```
event: status_update
data: {"job_id": "3fa85f64-...", "status": "queued", "retries": 0, ...}

event: status_update
data: {"job_id": "3fa85f64-...", "status": "processing", "retries": 0, ...}

event: status_update
data: {"job_id": "3fa85f64-...", "status": "completed", "result": {...}, ...}

event: stream_end
data: {"job_id": "3fa85f64-...", "final_status": "completed", "message": "..."}
```

---

### Job statistics

```bash
curl http://localhost:8000/stats
```

```json
{
  "total_jobs": 42,
  "status_breakdown": {"queued": 2, "processing": 5, "completed": 30, "failed": 5},
  "success_rate": 85.71,
  "failure_rate": 14.29,
  "processing_time": {
    "average_seconds": 14.82,
    "min_seconds": 10.12,
    "max_seconds": 19.87,
    "p95_seconds": 18.95,
    "sample_size": 30
  },
  "throughput": {"jobs_last_60s": 3, "jobs_per_minute": 3},
  "error_breakdown": {"transient_failure": 4, "cancelled_by_user": 1}
}
```

---

### Health score

```bash
curl http://localhost:8000/stats/health-score
```

```json
{
  "score": 82,
  "grade": "B",
  "components": {
    "success_rate": {"score": 85.7, "weight": "40%"},
    "queue_health": {"score": 90.0, "weight": "30%"},
    "error_trend": {"score": 60.0, "weight": "30%"}
  },
  "message": "System is mostly healthy with minor issues."
}
```

---

### Detailed health

```bash
curl http://localhost:8000/health/detail
```

```json
{
  "status": "ok",
  "version": "1.0.0",
  "uptime": {"seconds": 3661, "human": "1h 1m 1s", "started_at": "..."},
  "redis": {"status": "ok", "used_memory_human": "1.24M", "peak_memory_human": "2.10M"},
  "total_jobs_tracked": 42,
  "circuit_breakers": {
    "webhook_sync": {"name": "webhook_sync", "state": "closed", "failure_count": 0, "total_calls": 15, "total_successes": 15, "total_failures": 0, "total_rejected": 0, "failure_threshold": 5, "recovery_timeout_seconds": 30.0},
    "webhook_async": {"name": "webhook_async", "state": "closed", "failure_count": 0, "total_calls": 0, "total_successes": 0, "total_failures": 0, "total_rejected": 0, "failure_threshold": 5, "recovery_timeout_seconds": 30.0}
  },
  "configuration": {
    "rate_limit": "20 req / 60s",
    "max_upload_size": "10 MB",
    "job_ttl": "86400s (24h)",
    "max_retries": 3,
    "failure_rate": "15%"
  },
  "checked_at": "2024-01-15T12:00:00+00:00"
}
```

---

### Rate limit response (HTTP 429)

```json
{
  "detail": {
    "error": "rate_limit_exceeded",
    "message": "Too many requests. Limit is 20 requests per 60s.",
    "retry_after": 42
  }
}
```

---

## Design Decisions

### 1. Clean Architecture — separation of concerns

The codebase is split into four layers that never violate their dependency direction:

| Layer | Responsibility | Depends on |
|-------|---------------|------------|
| `routes/` | HTTP contract, request parsing, response shaping | `core/`, `infrastructure/` |
| `core/` | Domain models, enums, typed exceptions | Nothing (pure Python) |
| `infrastructure/` | Redis I/O, Celery wiring | `core/` |
| `tasks/` | Worker-side business logic | `core/`, `infrastructure/`, `utils/` |
| `utils/` | Stateless helpers (file validation, webhooks, circuit breaker) | `core/`, `config` |

This means you can swap Redis for Postgres (or Celery for RQ) by only touching `infrastructure/` — routes and tasks stay untouched.

---

### 2. Circuit Breaker (webhook delivery)

```
CLOSED ──[failure_threshold (5) reached]──→ OPEN
  ↑                                            │
  │                              [recovery_timeout (30s)]
  │                                            ↓
  └───[success_threshold (2) met]───── HALF_OPEN
                                           │
                                [probe fails] → OPEN
```

The webhook dispatcher is wrapped in a circuit breaker. After 5 consecutive failures, the circuit **opens** and all subsequent webhook calls fail-fast for 30 seconds (configurable). This prevents worker threads from blocking on unresponsive endpoints. After the recovery timeout, the circuit transitions to **HALF_OPEN** where probe requests are allowed through. Two consecutive successful probes (`success_threshold=2`) are required to fully re-close the circuit; a single failure re-opens it.

Two separate circuit breaker instances are maintained — one for synchronous webhook delivery (used in Celery workers) and one for asynchronous delivery (used from FastAPI routes). Thread-safe via `threading.Lock`, with full metrics for both exposed at `/health/detail`.

Reference: [Martin Fowler — "CircuitBreaker"](https://martinfowler.com/bliki/CircuitBreaker.html)

---

### 3. Idempotency Keys

Clients can pass `X-Idempotency-Key: <unique-key>` to prevent duplicate job creation during network retries. The key is stored in Redis with SETNX (atomic create-if-not-exists) and a 24-hour TTL. Duplicate requests return the cached original response.

Reference: [Stripe — Idempotent Requests](https://stripe.com/docs/api/idempotent_requests)

---

### 4. Server-Sent Events (SSE)

Instead of polling `GET /jobs/{id}` in a loop, clients can open `GET /jobs/{id}/stream` for push-based status updates. The stream:
- Emits `status_update` events on each state change
- Sends heartbeat comments every ~10s (keeps proxies alive)
- Auto-closes on terminal states (completed/failed)
- Has a 10-minute max duration to prevent zombie connections

Production alternative: upgrade to Redis Pub/Sub or Streams for millisecond-latency push.

---

### 5. Batch Submission

`POST /jobs/batch` accepts 1–50 document URLs in a single request. Implementation uses:
- **Pipelined Redis writes**: all job records saved in a single round-trip
- **Independent Celery tasks**: each document gets its own job_id and task
- Validation via Pydantic's `min_length=1, max_length=50`

---

### 6. Redis as both broker and job store

**Why Redis for job persistence instead of a DB?**

- Simplicity: no schema migrations, no ORM, same infrastructure already required for Celery.
- TTL support: completed jobs expire automatically after 24 h — no cron needed.
- Speed: sub-millisecond reads for status polling under high concurrency.

**Three logical databases on one Redis instance:**
- DB 0 → job store (app data)
- DB 1 → Celery broker
- DB 2 → Celery result backend

---

### 7. Exponential backoff retry

```python
countdown = TASK_RETRY_BACKOFF ** (retry_count + 1)
# attempt 1 → 2s, attempt 2 → 4s, attempt 3 → 8s
```

`task_acks_late=True` ensures the message is only removed from the broker queue **after** the task succeeds. `task_reject_on_worker_lost=True` re-queues tasks if the worker process is killed.

---

### 8. Optimistic Locking (Redis WATCH/MULTI)

Status updates use `WATCH → GET → modify → MULTI → SET → EXEC`. If another writer modifies the key between GET and SET, the transaction aborts and retries (up to 5 attempts). This prevents lost updates under concurrency without needing distributed locks.

---

### 9. Health Scoring Algorithm

```
score = success_rate × 0.4 + queue_health × 0.3 + error_trend × 0.3
```

- **Success Rate** (40%): completed / (completed + failed)
- **Queue Health** (30%): penalises high queued/processing ratios
- **Error Trend** (30%): penalises recent failures (last 5 minutes)

Grades: A (≥90), B (≥75), C (≥60), D (≥40), F (<40)

---

## Configuration Reference

All values can be overridden via environment variables or `.env`.

| Variable | Default | Description |
|----------|---------|-------------|
| `APP_NAME` | `DocProcessor API` | Application name (shown in docs and logs) |
| `APP_VERSION` | `1.0.0` | Application version |
| `DEBUG` | `false` | Enables DEBUG logging |
| `REDIS_URL` | `redis://localhost:6379/0` | App job store |
| `CELERY_BROKER_URL` | `redis://localhost:6379/1` | Celery message broker |
| `CELERY_RESULT_BACKEND` | `redis://localhost:6379/2` | Celery result store |
| `CORS_ALLOWED_ORIGINS` | `["http://localhost:3000"]` | Allowed CORS origins (JSON array) |
| `JOB_TTL_SECONDS` | `86400` | How long completed jobs persist |
| `PROCESSING_DELAY_MIN` | `10` | Min simulated processing time (s) |
| `PROCESSING_DELAY_MAX` | `20` | Max simulated processing time (s) |
| `TASK_FAILURE_RATE` | `0.15` | Probability of simulated failure (0–1) |
| `TASK_MAX_RETRIES` | `3` | Max retry attempts per task |
| `TASK_RETRY_BACKOFF` | `2` | Exponential backoff base (seconds) |
| `RATE_LIMIT_REQUESTS` | `20` | Requests per IP per window |
| `RATE_LIMIT_WINDOW_SECONDS` | `60` | Rate limit window duration |
| `MAX_UPLOAD_SIZE_MB` | `10` | Max file upload size |
| `ALLOWED_EXTENSIONS` | `["pdf","txt","docx","png","jpg","jpeg"]` | Permitted upload file extensions |
| `WEBHOOK_TIMEOUT_SECONDS` | `5` | HTTP timeout for webhook POST |
| `WEBHOOK_MAX_RETRIES` | `3` | Webhook delivery retry count |

---

## Running Tests

```bash
# Install deps (if not already)
pip install -r requirements.txt

# Run all 52 tests (no Redis or Celery needed – uses fakeredis + mocks)
pytest

# With verbose output
pytest -v

# With coverage report
pip install pytest-cov
pytest --cov=app --cov-report=term-missing
```

**Test suite (52 tests, ~0.8s):**

| File | Tests | Covers |
|------|-------|--------|
| `test_api.py` | 16 | Routes, validation, rate limiting, cancellation |
| `test_new_features.py` | 21 | Batch, idempotency, SSE, stats, health score, circuit breaker |
| `test_store_and_utils.py` | 11 | Redis CRUD, file validation |
| `test_tasks.py` | 4 | Celery task logic, retry, simulation |

Tests are fully isolated:
- **fakeredis** replaces real Redis — no server needed.
- **`unittest.mock`** patches Celery's `apply_async` — no broker needed.
- FastAPI's **`dependency_overrides`** injects the fake Redis transparently.

---

## Scaling & Production Notes

| Concern | Recommendation |
|---------|----------------|
| **Worker scaling** | `docker compose up --scale worker=N` or Kubernetes HPA on queue depth |
| **Job persistence** | Add Postgres for long-term audit trail; keep Redis as the hot path |
| **Rate limiting** | Use GCRA or `slowapi` for sliding-window accuracy |
| **Auth** | Add API key or JWT middleware in front of all `/jobs` routes |
| **File storage** | Store uploads to S3/GCS; pass the object key to the worker instead of raw bytes |
| **Observability** | Add OpenTelemetry tracing; export Celery metrics to Prometheus via `celery-prometheus-exporter` |
| **Redis HA** | Use Redis Sentinel or Redis Cluster for broker redundancy |
| **Secrets** | Use Vault or AWS Secrets Manager; never put real credentials in `.env` |
| **SSE scaling** | Upgrade to Redis Pub/Sub or Streams for true push-based delivery |
| **Circuit breaker** | Consider a shared state breaker (Redis-backed) for multi-process deployments |
