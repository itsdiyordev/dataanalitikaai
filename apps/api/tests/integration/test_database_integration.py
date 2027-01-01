"""Real PostgreSQL 18.x integration tests (requires TEST_DATABASE_URL).

These tests are explicitly skipped when TEST_DATABASE_URL is not provided.
When executed against a temporary PostgreSQL container, they verify real
Psycopg 3 async connectivity, transactions, pooling, readiness, and secret safety.
"""

import asyncio
import os
import sys
from collections.abc import Coroutine
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.database import (
    DatabaseManager,
    check_database_health,
    session_scope,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")

pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; real PostgreSQL integration tests skipped.",
)


def _run_async(coro: Coroutine[Any, Any, Any]) -> Any:
    """Run coroutine on SelectorEventLoop on Windows for Psycopg 3 async support."""
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _make_settings(url: str) -> Settings:
    return Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        DATABASE_URL=url,
        DB_POOL_SIZE=2,
        DB_MAX_OVERFLOW=1,
        DB_CONNECT_TIMEOUT_SECONDS=3,
    )


def test_real_postgres_select_1_and_parameterized_query() -> None:
    assert TEST_DATABASE_URL is not None

    async def scenario() -> None:
        manager = DatabaseManager.from_settings(_make_settings(TEST_DATABASE_URL))
        try:
            async with manager.engine.connect() as conn:
                assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
                param_val = f"probe_{uuid4().hex}"
                row = (
                    await conn.execute(text("SELECT :val AS v"), {"val": param_val})
                ).scalar_one()
                assert row == param_val
        finally:
            await manager.dispose()

    _run_async(scenario())


def test_real_postgres_commit_rollback_session_cleanup_and_pool() -> None:
    assert TEST_DATABASE_URL is not None

    async def scenario() -> None:
        table_name = f"tmp_task15_{uuid4().hex[:12]}"
        manager = DatabaseManager.from_settings(_make_settings(TEST_DATABASE_URL))
        try:
            async with manager.engine.begin() as conn:
                await conn.execute(
                    text(f"CREATE TABLE {table_name} (id INT PRIMARY KEY, label TEXT NOT NULL)")
                )

            # Commit path
            async with session_scope(manager.session_factory) as session, session.begin():
                await session.execute(
                    text(f"INSERT INTO {table_name} (id, label) VALUES (:id, :label)"),
                    {"id": 1, "label": "committed"},
                )

            # Rollback path (explicit exception inside transaction)
            with pytest.raises(RuntimeError, match="force rollback"):
                async with session_scope(manager.session_factory) as session, session.begin():
                    await session.execute(
                        text(f"INSERT INTO {table_name} (id, label) VALUES (:id, :label)"),
                        {"id": 2, "label": "rolled_back"},
                    )
                    raise RuntimeError("force rollback")

            # Verify uncommitted row is absent and session cleans up cleanly
            async with session_scope(manager.session_factory) as session:
                rows = (
                    await session.execute(text(f"SELECT id, label FROM {table_name} ORDER BY id"))
                ).all()
                assert rows == [(1, "committed")]
                # Pool bounds check: 2 concurrent sessions within pool_size=2
                async with session_scope(manager.session_factory) as second:
                    val1 = (await session.execute(text("SELECT 1"))).scalar_one()
                    val2 = (await second.execute(text("SELECT 2"))).scalar_one()
                    assert (val1, val2) == (1, 2)
        finally:
            async with manager.engine.begin() as conn:
                await conn.execute(text(f"DROP TABLE IF EXISTS {table_name}"))
            await manager.dispose()

    _run_async(scenario())


def test_real_postgres_readiness_ok_and_no_secret_leak() -> None:
    assert TEST_DATABASE_URL is not None

    async def scenario() -> None:
        app = create_app(_make_settings(TEST_DATABASE_URL))
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                live = await client.get("/health/live")
                assert live.status_code == 200

                # With PostgreSQL ready but Redis not configured, readiness MUST return 503.
                ready = await client.get("/health/ready")
                assert ready.status_code == 503
                body = ready.json()
                assert body["status"] == "unavailable"
                assert body["checks"]["database"] == "ok"
                assert body["checks"]["redis"] == "not_configured"
                raw_text = ready.text.lower()
                assert "password" not in raw_text
                assert "psycopg" not in raw_text
                assert "127.0.0.1" not in raw_text

    _run_async(scenario())


def test_readiness_fails_safely_when_postgres_unreachable() -> None:
    unreachable_url = "postgresql+psycopg://bad_user:secret_pw_xyz@127.0.0.1:59999/missing"

    async def scenario() -> None:
        app = create_app(_make_settings(unreachable_url))
        async with app.router.lifespan_context(app):
            assert await check_database_health(app.state.db_manager) == "unavailable"
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # Liveness stays 200 even when DB is down!
                live = await client.get("/health/live")
                assert live.status_code == 200

                ready = await client.get("/health/ready")
                assert ready.status_code == 503
                assert ready.json()["checks"]["database"] == "unavailable"
                assert "secret_pw_xyz" not in ready.text
                assert "59999" not in ready.text
                assert "bad_user" not in ready.text

    _run_async(scenario())
