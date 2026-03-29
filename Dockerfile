# ─────────────────────────────────────────────────────────────────────────────
# Stage 1 – dependency installation (cached layer)
# ─────────────────────────────────────────────────────────────────────────────
FROM python:3.11-slim AS deps

WORKDIR /app

# System deps needed by some packages (e.g. hiredis C extension)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ─────────────────────────────────────────────────────────────────────────────
# Stage 2 – production image
# ─────────────────────────────────────────────────────────────────────────────
FROM python:3.11-slim AS final

# Security: run as non-root
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

WORKDIR /app

# Copy installed packages from deps stage
COPY --from=deps /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages
COPY --from=deps /usr/local/bin /usr/local/bin

# Copy source
COPY --chown=appuser:appgroup . .

USER appuser

EXPOSE 8000

# Uvicorn: 2 workers per core is a reasonable default for IO-bound APIs.
# Adjust --workers based on CPU count in production.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
