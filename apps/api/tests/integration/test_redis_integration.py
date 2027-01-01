"""Real Redis (and combined PG + Redis) integration tests.

Explicitly skipped when ``TEST_REDIS_URL`` (or ``TEST_DATABASE_URL`` for the
combined readiness matrix) is not configured.
"""

import asyncio
import os
import sys
from collections.abc import Coroutine
from typing import Any

import httpx
import pytest

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.redis import RedisManager, check_redis_health

TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


def _run_async(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


@pytest.mark.skipif(not TEST_REDIS_URL, reason="TEST_REDIS_URL is not set.")
def test_real_redis_ping_and_clean_close() -> None:
    assert TEST_REDIS_URL is not None

    async def scenario() -> None:
        settings = Settings(_env_file=None, APP_ENV=AppEnv.TEST, REDIS_URL=TEST_REDIS_URL)
        manager = RedisManager.from_settings(settings)
        try:
            assert await check_redis_health(manager, timeout_seconds=3.0) == "ok"
        finally:
            await manager.close()

    _run_async(scenario())


@pytest.mark.skipif(
    not (TEST_REDIS_URL and TEST_DATABASE_URL),
    reason="TEST_REDIS_URL and TEST_DATABASE_URL are required for combined readiness test.",
)
def test_combined_postgres_and_redis_readiness_matrix() -> None:
    assert TEST_REDIS_URL is not None and TEST_DATABASE_URL is not None

    async def scenario() -> None:
        # 1. Both PG and Redis healthy -> 200 OK
        both_ok = create_app(
            Settings(
                _env_file=None,
                APP_ENV=AppEnv.TEST,
                DATABASE_URL=TEST_DATABASE_URL,
                REDIS_URL=TEST_REDIS_URL,
            )
        )
        async with both_ok.router.lifespan_context(both_ok):
            transport = httpx.ASGITransport(app=both_ok)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                assert (await client.get("/health/live")).status_code == 200
                ready = await client.get("/health/ready")
                assert ready.status_code == 200
                assert ready.json()["checks"] == {
                    "application": "ok",
                    "database": "ok",
                    "redis": "ok",
                }
                lower = ready.text.lower()
                assert "password" not in lower
                assert "redis://" not in lower
                assert "psycopg" not in lower

        # 2. PG healthy, Redis unreachable -> 503, live stays 200
        redis_down = create_app(
            Settings(
                _env_file=None,
                APP_ENV=AppEnv.TEST,
                DATABASE_URL=TEST_DATABASE_URL,
                REDIS_URL="redis://:secret_redis_pw@127.0.0.1:59998/0",
                REDIS_CONNECT_TIMEOUT_SECONDS=1.0,
                REDIS_HEALTHCHECK_TIMEOUT_SECONDS=1.0,
            )
        )
        async with redis_down.router.lifespan_context(redis_down):
            transport = httpx.ASGITransport(app=redis_down)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                assert (await client.get("/health/live")).status_code == 200
                ready = await client.get("/health/ready")
                assert ready.status_code == 503
                assert ready.json()["checks"]["database"] == "ok"
                assert ready.json()["checks"]["redis"] == "unavailable"
                assert "secret_redis_pw" not in ready.text

        # 3. PG unreachable, Redis healthy -> 503, live stays 200
        pg_down = create_app(
            Settings(
                _env_file=None,
                APP_ENV=AppEnv.TEST,
                DATABASE_URL="postgresql+psycopg://bad:secret_pg_pw@127.0.0.1:59999/missing",
                DB_CONNECT_TIMEOUT_SECONDS=1,
                REDIS_URL=TEST_REDIS_URL,
            )
        )
        async with pg_down.router.lifespan_context(pg_down):
            transport = httpx.ASGITransport(app=pg_down)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                assert (await client.get("/health/live")).status_code == 200
                ready = await client.get("/health/ready")
                assert ready.status_code == 503
                assert ready.json()["checks"]["database"] == "unavailable"
                assert ready.json()["checks"]["redis"] == "ok"
                assert "secret_pg_pw" not in ready.text

    _run_async(scenario())
