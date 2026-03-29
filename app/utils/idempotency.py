"""
Idempotency key support for job submission.

Problem:
  Network retries (client timeout → retry) can cause duplicate job creation.
  If a client sends the same request twice, we'd end up with two jobs doing
  the same work — wasting resources and confusing the consumer.

Solution:
  The client sends an `X-Idempotency-Key` header. We store the key in Redis
  with a short TTL. If the same key arrives again within the TTL, we return
  the original response instead of creating a new job.

Implementation:
  - Keys are stored as  idempotency:{key} → serialised response JSON
  - TTL defaults to 24 hours (configurable)
  - Uses Redis SETNX for atomic "create-if-not-exists" semantics

Design decision:
  Idempotency is implemented as a FastAPI dependency (not middleware) so it
  only applies to submission endpoints — reads and deletes don't need it.

Reference:
  Stripe API idempotency: https://stripe.com/docs/api/idempotent_requests
"""
from __future__ import annotations

import json
import logging

import redis.asyncio as aioredis
from fastapi import Depends, HTTPException, Request, status

from app.dependencies import get_redis

logger = logging.getLogger(__name__)

# Default TTL for idempotency keys (24 hours)
IDEMPOTENCY_TTL_SECONDS = 86_400
_IDEMPOTENCY_PREFIX = "idempotency:"


async def get_idempotency_key(request: Request) -> str | None:
    """Extract the idempotency key from request headers, if present."""
    return request.headers.get("x-idempotency-key")


async def check_idempotency(
    request: Request,
    redis: aioredis.Redis = Depends(get_redis),
) -> dict | None:
    """
    Check whether this request has already been processed.

    Returns:
        None if the request is new (proceed normally).
        A dict (the stored response) if the request is a duplicate.

    The caller is responsible for storing the response after processing
    via `store_idempotent_response`.
    """
    key = request.headers.get("x-idempotency-key")
    if not key:
        return None

    redis_key = f"{_IDEMPOTENCY_PREFIX}{key}"
    existing = await redis.get(redis_key)

    if existing is not None:
        logger.info("Idempotency key '%s' already exists — returning cached response", key)
        return json.loads(existing)

    return None


async def store_idempotent_response(
    redis: aioredis.Redis,
    idempotency_key: str,
    response_data: dict,
    ttl: int = IDEMPOTENCY_TTL_SECONDS,
) -> None:
    """
    Store the response for an idempotency key.
    Uses SETNX to avoid overwriting if another request raced us.
    """
    redis_key = f"{_IDEMPOTENCY_PREFIX}{idempotency_key}"
    was_set = await redis.set(redis_key, json.dumps(response_data), nx=True, ex=ttl)
    if was_set:
        logger.debug("Stored idempotent response for key '%s' (TTL=%ds)", idempotency_key, ttl)
