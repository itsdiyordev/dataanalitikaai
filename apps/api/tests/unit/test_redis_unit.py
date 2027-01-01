"""Unit tests for Redis settings, redaction, lifecycle manager, and readiness probes."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from pydantic import SecretStr, ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.redis import (
    RedisManager,
    check_redis_health,
    create_redis_client,
    redact_redis_url,
)


def test_redis_settings_defaults_and_validation() -> None:
    defaults = Settings(_env_file=None, APP_ENV=AppEnv.TEST)
    assert defaults.redis_url is None
    assert defaults.redis_connect_timeout_seconds == 5.0
    assert defaults.redis_socket_timeout_seconds == 5.0
    assert defaults.redis_healthcheck_timeout_seconds == 3.0

    blank = Settings(_env_file=None, APP_ENV=AppEnv.TEST, REDIS_URL="   ")
    assert blank.redis_url is None

    valid_plain = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        REDIS_URL="redis://:super_secret_pw@127.0.0.1:6379/0",
    )
    assert isinstance(valid_plain.redis_url, SecretStr)
    assert "super_secret_pw" not in repr(valid_plain.redis_url)

    valid_tls = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        REDIS_URL="rediss://user:pw@redis.internal:6380/2",
    )
    assert valid_tls.redis_url is not None

    for bad_url in [
        "http://127.0.0.1:6379/0",
        "postgresql+psycopg://user:pw@127.0.0.1:5432/db",
        "redis:///0",
        "not-a-url",
    ]:
        with pytest.raises(ValidationError):
            Settings(_env_file=None, APP_ENV=AppEnv.TEST, REDIS_URL=bad_url)


def test_redact_redis_url_masks_credentials() -> None:
    assert (
        redact_redis_url("redis://default:top_secret@127.0.0.1:6379/0")
        == "redis://***:***@127.0.0.1:6379/0"
    )
    assert redact_redis_url("rediss://:only_pw@redis.example:6380/1") == (
        "rediss://***:***@redis.example:6380/1"
    )
    assert redact_redis_url("redis://127.0.0.1:6379/0") == "redis://127.0.0.1:6379/0"
    assert redact_redis_url("redis://:pw@[::1]:6379/0") == "redis://***:***@[::1]:6379/0"
    assert redact_redis_url("http://bad") == "<invalid-redis-url>"


def test_create_redis_client_requires_configured_url() -> None:
    settings = Settings(_env_file=None, APP_ENV=AppEnv.TEST, REDIS_URL=None)
    with pytest.raises(ValueError, match="REDIS_URL is not configured"):
        create_redis_client(settings)


def test_redis_health_probe_states_and_timeout() -> None:
    async def scenario() -> None:
        assert await check_redis_health(None) == "not_configured"

        ok_client = MagicMock()
        ok_client.ping = AsyncMock(return_value=True)
        assert await check_redis_health(RedisManager(client=ok_client)) == "ok"

        false_client = MagicMock()
        false_client.ping = AsyncMock(return_value=False)
        assert await check_redis_health(RedisManager(client=false_client)) == "unavailable"

        err_client = MagicMock()
        err_client.ping = AsyncMock(side_effect=RedisConnectionError("secret_pw_leak"))
        assert await check_redis_health(RedisManager(client=err_client)) == "unavailable"

        async def slow_ping() -> bool:
            await asyncio.sleep(1.0)
            return True

        slow_client = MagicMock()
        slow_client.ping = slow_ping
        assert (
            await check_redis_health(RedisManager(client=slow_client), timeout_seconds=0.05)
            == "unavailable"
        )

    asyncio.run(scenario())


def test_lifespan_creates_and_closes_redis_manager_and_readiness_requires_both() -> None:
    fake_client = MagicMock()
    fake_client.ping = AsyncMock(return_value=True)
    fake_client.aclose = AsyncMock(return_value=None)

    settings = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        DATABASE_URL=None,
        REDIS_URL="redis://:redis_secret_xyz@127.0.0.1:6379/0",
    )

    async def scenario() -> None:
        with patch(
            "autonomous_data_analyst.infrastructure.redis.client.Redis.from_url",
            return_value=fake_client,
        ):
            app = create_app(settings)
            async with app.router.lifespan_context(app):
                assert app.state.redis_manager is not None
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    live = await client.get("/health/live")
                    assert live.status_code == 200

                    # Redis ok, DB not_configured -> 503
                    ready = await client.get("/health/ready")
                    assert ready.status_code == 503
                    assert ready.json()["checks"] == {
                        "application": "ok",
                        "database": "not_configured",
                        "redis": "ok",
                    }
                    assert "redis_secret_xyz" not in ready.text

                    # Redis failure -> 503, live still 200
                    fake_client.ping = AsyncMock(side_effect=RedisConnectionError("down"))
                    assert (await client.get("/health/live")).status_code == 200
                    ready_down = await client.get("/health/ready")
                    assert ready_down.status_code == 503
                    assert ready_down.json()["checks"]["redis"] == "unavailable"
                    assert "redis_secret_xyz" not in ready_down.text

            assert app.state.redis_manager is None
            fake_client.aclose.assert_awaited_once()

    asyncio.run(scenario())
