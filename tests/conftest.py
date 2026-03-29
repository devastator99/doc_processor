"""
Shared pytest fixtures.

Uses fakeredis so tests run without a real Redis instance.
FastAPI's dependency_overrides swaps in the fake client transparently.
"""
from __future__ import annotations

import pytest
import fakeredis.aioredis as fake_aioredis
from fastapi.testclient import TestClient
from httpx import AsyncClient, ASGITransport

from app.main import app
from app.dependencies import get_redis


# Bug fix: with asyncio_mode = "auto", async fixtures must use @pytest.fixture,
# not @pytest_asyncio.fixture (which is only needed in strict/non-auto modes and
# triggers DeprecationWarnings in auto mode).

@pytest.fixture
async def fake_redis():
    """In-memory Redis replacement – reset between every test."""
    client = fake_aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.flushall()
    await client.aclose()


@pytest.fixture
async def async_client(fake_redis):
    """Async HTTPX client with the fake Redis injected."""
    app.dependency_overrides[get_redis] = lambda: fake_redis
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client
    app.dependency_overrides.clear()


@pytest.fixture
def sync_client():
    """Synchronous TestClient for simple non-async tests.

    Bug fix: the previous version depended on the async `fake_redis` fixture,
    which cannot be used from a synchronous fixture.  We create an isolated
    async fakeredis instance directly instead.
    """
    fake_r = fake_aioredis.FakeRedis(decode_responses=True)
    app.dependency_overrides[get_redis] = lambda: fake_r
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client
    app.dependency_overrides.clear()
