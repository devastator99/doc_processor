"""
FastAPI dependency providers.

Using Depends() keeps route handlers thin and makes dependencies
trivially swappable in tests (override with app.dependency_overrides).
"""
from __future__ import annotations

import logging

import redis.asyncio as aioredis
from fastapi import Depends, HTTPException, Request, status

from app.config import get_settings

logger = logging.getLogger(__name__)


# ── Redis ─────────────────────────────────────────────────────────────────────

async def get_redis(request: Request) -> aioredis.Redis:
    """Yield the shared Redis pool stored on app.state."""
    return request.app.state.redis


# ── Rate limiting (fixed-window via Redis INCR + EXPIRE) ──────────────────────

async def rate_limit(
    request: Request,
    redis: aioredis.Redis = Depends(get_redis),
) -> None:
    """
    Fixed-window rate limiter keyed by client IP.

    Algorithm:
      - INCR  ip_rate:{ip}  → counter
      - If counter == 1, set EXPIRE so the window resets automatically
      - If counter > limit → 429

    This is a simple fixed-window approach – good enough for a take-home.
    A production system might use a sliding-log or Redis cell (GCRA).

    Limitation: fixed-window can allow up to 2× the rate at window
    boundaries. Use GCRA for precise enforcement.
    """
    settings = get_settings()

    # Handle missing client info (e.g., behind certain proxies)
    if request.client and request.client.host:
        ip = request.client.host
    else:
        # Use X-Forwarded-For header as fallback, or reject
        forwarded = request.headers.get("x-forwarded-for")
        ip = forwarded.split(",")[0].strip() if forwarded else "unknown"

    key = f"ip_rate:{ip}"

    # Pipeline INCR + EXPIRE for atomicity — if the process crashes after
    # INCR but before EXPIRE, the counter key would persist forever with no
    # TTL, permanently blocking that IP.
    pipe = redis.pipeline()
    pipe.incr(key)
    pipe.expire(key, settings.RATE_LIMIT_WINDOW_SECONDS, nx=True)  # nx=True: only set TTL on first request
    count, _ = await pipe.execute()

    if count > settings.RATE_LIMIT_REQUESTS:
        ttl = await redis.ttl(key)
        logger.warning("Rate limit exceeded for IP %s (count=%d)", ip, count)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={
                "error": "rate_limit_exceeded",
                "message": (
                    f"Too many requests. Limit is {settings.RATE_LIMIT_REQUESTS} "
                    f"requests per {settings.RATE_LIMIT_WINDOW_SECONDS}s."
                ),
                "retry_after": ttl,
            },
            headers={"Retry-After": str(ttl)},
        )
