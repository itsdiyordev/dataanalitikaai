"""Real PostgreSQL 18 + Redis 8 integration tests for Authentication Foundation (TASK 1.8)."""

import asyncio
import hashlib
import logging
import os
import sys
from collections.abc import Coroutine
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import jwt
import pytest
from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from fastapi import Response
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.modules.audit.repository import AuditRepository
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.identity.csrf import set_auth_cookies
from autonomous_data_analyst.modules.identity.errors import (
    RateLimiterUnavailableError,
    RefreshTokenReplayError,
)
from autonomous_data_analyst.modules.identity.models import (
    RefreshToken,
    RefreshTokenFamily,
    User,
)
from autonomous_data_analyst.modules.identity.passwords import Argon2idPasswordHasher
from autonomous_data_analyst.modules.identity.rate_limit import (
    RedisRateLimiter,
    hmac_identifier,
)
from autonomous_data_analyst.modules.identity.repository import (
    RefreshTokenRepository,
    UserRepository,
)
from autonomous_data_analyst.modules.identity.service import AuthService
from autonomous_data_analyst.modules.identity.tokens import (
    JWTService,
    generate_opaque_token,
    hash_token_sha256,
)
from autonomous_data_analyst.modules.workspaces.repository import WorkspaceRepository
from autonomous_data_analyst.modules.workspaces.service import WorkspaceProvisioningService

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
API_ROOT = Path(__file__).resolve().parents[2]
TEST_JWT_KEY = "integration-test-jwt-signing-key-min-32-bytes!"
TEST_HMAC_KEY = "integration-test-rate-limit-hmac-min-32-bytes!"
TEST_ORIGIN = "http://localhost:3000"
VALID_PASSWORD = "secure-unicode-пароль-passphrase-2027"

pytestmark = pytest.mark.skipif(
    not (TEST_DATABASE_URL and TEST_REDIS_URL),
    reason="TEST_DATABASE_URL and TEST_REDIS_URL are required.",
)


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _settings(**overrides: Any) -> Settings:
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    defaults: dict[str, Any] = {
        "_env_file": None,
        "APP_ENV": AppEnv.TEST,
        "DATABASE_URL": TEST_DATABASE_URL,
        "REDIS_URL": TEST_REDIS_URL,
        "JWT_SIGNING_KEY": TEST_JWT_KEY,
        "AUTH_RATE_LIMIT_HMAC_KEY": TEST_HMAC_KEY,
        "JWT_ACCESS_TTL_SECONDS": 600,
        "REFRESH_TOKEN_IDLE_TTL_SECONDS": 3600,
        "REFRESH_TOKEN_ABSOLUTE_TTL_SECONDS": 7200,
        "API_CORS_ORIGINS": TEST_ORIGIN,
        "AUTH_COOKIE_SECURE": False,
        "AUTH_LOGIN_RATE_LIMIT_PER_IP": 50,
        "AUTH_LOGIN_RATE_LIMIT_PER_ACCOUNT": 50,
        "AUTH_REGISTER_RATE_LIMIT_PER_IP": 50,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _run_alembic_auth_cycle(url: str) -> str:
    old_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    try:
        cfg = Config(str(API_ROOT / "alembic.ini"))
        command.upgrade(cfg, "head")
        # Verify reversible downgrade to 0002 preserves users/refresh_tokens/outbox_events,
        # then re-upgrade to 0008 (head).
        command.downgrade(cfg, "0002_create_identity_auth_tables")
        command.upgrade(cfg, "head")
        return "0011_dataset_ingestion_pipeline"
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


@pytest.fixture(scope="module")
def migrated_auth_db() -> str:
    assert TEST_DATABASE_URL is not None
    _run_alembic_auth_cycle(TEST_DATABASE_URL)
    return TEST_DATABASE_URL


async def _clean_auth_state(mgr: DatabaseManager) -> None:
    assert TEST_REDIS_URL is not None
    async with mgr.engine.begin() as conn:
        await conn.execute(text("DELETE FROM public.workspace_memberships"))
        await conn.execute(text("DELETE FROM public.workspaces"))
        await conn.execute(text("DELETE FROM public.refresh_tokens"))
        await conn.execute(text("DELETE FROM public.refresh_token_families"))
        await conn.execute(text("DELETE FROM public.users"))
    async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
        keys = [k async for k in rc.scan_iter("ada:rl:auth:*")]
        if keys:
            await rc.delete(*keys)


async def _post_with_cookies(
    client: httpx.AsyncClient,
    url: str,
    *,
    cookies: dict[str, str],
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Send Cookie header explicitly to avoid httpx per-request cookies deprecation."""
    merged = dict(headers or {})
    merged["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())
    return await client.post(url, headers=merged)


async def _register_and_login(
    client: httpx.AsyncClient, email: str, password: str = VALID_PASSWORD
) -> tuple[dict[str, Any], str, str]:
    reg = await client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": password, "locale": "en"},
    )
    assert reg.status_code == 201, reg.text
    login = await client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": password},
    )
    assert login.status_code == 200, login.text
    refresh_cookie = login.cookies["ada_refresh_token"]
    csrf_cookie = login.cookies["ada_csrf_token"]
    return login.json(), refresh_cookie, csrf_cookie


def test_migration_revision_constraints_and_outbox_preserved(migrated_auth_db: str) -> None:
    async def scenario() -> None:
        mgr = DatabaseManager.from_settings(_settings())
        try:
            async with mgr.engine.connect() as conn:
                rev = await conn.run_sync(
                    lambda sync_conn: MigrationContext.configure(sync_conn).get_current_revision()
                )
                assert rev == "0011_dataset_ingestion_pipeline"
                tables = set(
                    (
                        await conn.execute(
                            text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
                        )
                    )
                    .scalars()
                    .all()
                )
                assert {
                    "outbox_events",
                    "users",
                    "refresh_token_families",
                    "refresh_tokens",
                    "workspaces",
                    "workspace_memberships",
                }.issubset(tables)

            # PostgreSQL CHECK constraints enforced directly at DB level
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.users (id, email_normalized, password_hash) "
                            "VALUES (:id, 'UPPER@EXAMPLE.COM', 'hash')"
                        ),
                        {"id": uuid4()},
                    )

            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.users "
                            "(id, email_normalized, auth_provider, password_hash) "
                            "VALUES (:id, 'nolocal@example.com', 'local', NULL)"
                        ),
                        {"id": uuid4()},
                    )
        finally:
            await _clean_auth_state(mgr)
            await mgr.dispose()

    _run(scenario())


def test_register_login_me_cookies_and_no_secret_logs(
    migrated_auth_db: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)

    async def scenario() -> None:
        app = create_app(_settings())
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            await _clean_auth_state(mgr)
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # Extra field rejected (mass assignment)
                    bad_extra = await client.post(
                        "/api/v1/auth/register",
                        json={
                            "email": "x@example.com",
                            "password": VALID_PASSWORD,
                            "is_admin": True,
                        },
                    )
                    assert bad_extra.status_code == 422

                    # Invalid email & short password rejected
                    assert (
                        await client.post(
                            "/api/v1/auth/register",
                            json={"email": "invalid", "password": VALID_PASSWORD},
                        )
                    ).status_code == 422
                    assert (
                        await client.post(
                            "/api/v1/auth/register",
                            json={"email": "short@example.com", "password": "short"},
                        )
                    ).status_code == 422

                    # Successful registration (mixed case normalized)
                    reg = await client.post(
                        "/api/v1/auth/register",
                        json={"email": "  Alice@Example.COM ", "password": VALID_PASSWORD},
                    )
                    assert reg.status_code == 201
                    reg_data = reg.json()["data"]
                    assert reg_data["email"] == "alice@example.com"
                    assert reg_data["email_verified"] is False
                    assert "password_hash" not in reg.text
                    assert VALID_PASSWORD not in reg.text

                    # Case-insensitive duplicate rejected by DB unique constraint
                    dup = await client.post(
                        "/api/v1/auth/register",
                        json={"email": "ALICE@example.com", "password": VALID_PASSWORD},
                    )
                    assert dup.status_code == 409
                    assert dup.json()["error"]["code"] == "EMAIL_ALREADY_EXISTS"

                    # Generic login failures (unknown email vs wrong password match identically)
                    bad_user = await client.post(
                        "/api/v1/auth/login",
                        json={"email": "nobody@example.com", "password": VALID_PASSWORD},
                    )
                    bad_pw = await client.post(
                        "/api/v1/auth/login",
                        json={"email": "alice@example.com", "password": "wrong-" + VALID_PASSWORD},
                    )
                    assert bad_user.status_code == 401
                    assert bad_pw.status_code == 401
                    assert bad_user.json()["error"] == bad_pw.json()["error"]

                    # Successful login sets HttpOnly refresh + CSRF cookies
                    login = await client.post(
                        "/api/v1/auth/login",
                        json={"email": "alice@example.com", "password": VALID_PASSWORD},
                    )
                    assert login.status_code == 200
                    set_cookies = login.headers.get_list("set-cookie")
                    refresh_hdr = next(c for c in set_cookies if "ada_refresh_token=" in c)
                    csrf_hdr = next(c for c in set_cookies if "ada_csrf_token=" in c)
                    assert "httponly" in refresh_hdr.lower()
                    assert "path=/api/v1/auth" in refresh_hdr.lower()
                    assert "samesite=lax" in refresh_hdr.lower()
                    assert "domain=" not in refresh_hdr.lower()
                    assert "httponly" not in csrf_hdr.lower()

                    access_token = login.json()["data"]["access_token"]
                    raw_refresh = login.cookies["ada_refresh_token"]
                    assert raw_refresh not in login.text

                    # Verify PostgreSQL stores Argon2id hash and SHA-256 digest only
                    async with mgr.engine.connect() as conn:
                        stored_pw = (
                            await conn.execute(
                                text(
                                    "SELECT password_hash FROM public.users "
                                    "WHERE email_normalized = 'alice@example.com'"
                                )
                            )
                        ).scalar_one()
                        assert stored_pw.startswith("$argon2id$")
                        assert VALID_PASSWORD not in stored_pw
                        stored_rt = (
                            await conn.execute(text("SELECT token_hash FROM public.refresh_tokens"))
                        ).scalar_one()
                        assert stored_rt == hash_token_sha256(raw_refresh)
                        assert stored_rt != raw_refresh

                    # /me dependency checks
                    me_ok = await client.get(
                        "/api/v1/auth/me",
                        headers={"Authorization": f"Bearer {access_token}"},
                    )
                    assert me_ok.status_code == 200
                    assert me_ok.json()["data"]["email"] == "alice@example.com"
                    assert "password_hash" not in me_ok.text

                    assert (await client.get("/api/v1/auth/me")).status_code == 401
                    assert (
                        await client.get("/api/v1/auth/me", headers={"Authorization": "Basic abc"})
                    ).status_code == 401
                    assert (
                        await client.get(
                            "/api/v1/auth/me", headers={"Authorization": "Bearer not.a.jwt"}
                        )
                    ).status_code == 401

                    wrong_typ = jwt.encode(
                        {
                            "iss": "https://api.autonomous-analyst.local",
                            "aud": "autonomous-analyst-api",
                            "sub": reg_data["id"],
                            "jti": uuid4().hex,
                            "typ": "refresh",
                            "iat": int(datetime.now(UTC).timestamp()),
                            "exp": int((datetime.now(UTC) + timedelta(minutes=5)).timestamp()),
                        },
                        TEST_JWT_KEY,
                        algorithm="HS256",
                    )
                    assert (
                        await client.get(
                            "/api/v1/auth/me", headers={"Authorization": f"Bearer {wrong_typ}"}
                        )
                    ).status_code == 401

                    # Ensure no sensitive material appeared in logs
                    joined_logs = " ".join(r.getMessage() + str(r.__dict__) for r in caplog.records)
                    for secret in (
                        VALID_PASSWORD,
                        stored_pw,
                        raw_refresh,
                        access_token,
                        TEST_JWT_KEY,
                    ):
                        assert secret not in joined_logs
            finally:
                await _clean_auth_state(mgr)

    _run(scenario())


def test_refresh_rotation_replay_family_isolation_csrf_and_logout(
    migrated_auth_db: str,
) -> None:
    async def scenario() -> None:
        app = create_app(_settings())
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            await _clean_auth_state(mgr)
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # Session 1
                    _, rt1, csrf1 = await _register_and_login(client, "bob@example.com")
                    # Session 2 (unrelated family)
                    s2 = await client.post(
                        "/api/v1/auth/login",
                        json={"email": "bob@example.com", "password": VALID_PASSWORD},
                    )
                    assert s2.status_code == 200
                    rt_other = s2.cookies["ada_refresh_token"]
                    csrf_other = s2.cookies["ada_csrf_token"]

                    # Missing/untrusted Origin rejected
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf1},
                            headers={"X-CSRF-Token": csrf1},
                        )
                    ).status_code == 403
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf1},
                            headers={"Origin": "https://evil.example", "X-CSRF-Token": csrf1},
                        )
                    ).status_code == 403

                    # Missing/mismatched CSRF rejected
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf1},
                            headers={"Origin": TEST_ORIGIN},
                        )
                    ).status_code == 403
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf1},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": "wrong-csrf"},
                        )
                    ).status_code == 403

                    # Cross-session CSRF cookie+header rejected (server binding check)
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf_other},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf_other},
                        )
                    ).status_code == 403

                    # Valid rotation: rt1 -> rt2
                    r_ok = await _post_with_cookies(
                        client,
                        "/api/v1/auth/refresh",
                        cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf1},
                        headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf1},
                    )
                    assert r_ok.status_code == 200
                    rt2 = r_ok.cookies["ada_refresh_token"]
                    csrf2 = r_ok.cookies["ada_csrf_token"]
                    assert rt2 != rt1

                    # New token rt2 -> rt3 succeeds
                    r_ok2 = await _post_with_cookies(
                        client,
                        "/api/v1/auth/refresh",
                        cookies={"ada_refresh_token": rt2, "ada_csrf_token": csrf2},
                        headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf2},
                    )
                    assert r_ok2.status_code == 200
                    rt3 = r_ok2.cookies["ada_refresh_token"]
                    csrf3 = r_ok2.cookies["ada_csrf_token"]

                    # Replay old token rt1 -> 401 AND revokes entire family (including rt3!)
                    replay = await _post_with_cookies(
                        client,
                        "/api/v1/auth/refresh",
                        cookies={"ada_refresh_token": rt1, "ada_csrf_token": csrf1},
                        headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf1},
                    )
                    assert replay.status_code == 401
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt3, "ada_csrf_token": csrf3},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf3},
                        )
                    ).status_code == 401

                    # Unrelated family (Session 2) remains completely valid!
                    s2_ref = await _post_with_cookies(
                        client,
                        "/api/v1/auth/refresh",
                        cookies={"ada_refresh_token": rt_other, "ada_csrf_token": csrf_other},
                        headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf_other},
                    )
                    assert s2_ref.status_code == 200
                    rt_other2 = s2_ref.cookies["ada_refresh_token"]
                    csrf_other2 = s2_ref.cookies["ada_csrf_token"]

                    # Logout revokes Session 2 family and clears cookies; idempotent on repeat
                    lo1 = await _post_with_cookies(
                        client,
                        "/api/v1/auth/logout",
                        cookies={"ada_refresh_token": rt_other2, "ada_csrf_token": csrf_other2},
                        headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf_other2},
                    )
                    assert lo1.status_code == 200
                    assert lo1.json()["data"]["revoked"] is True
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt_other2, "ada_csrf_token": csrf_other2},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf_other2},
                        )
                    ).status_code == 401
                    lo2 = await client.post("/api/v1/auth/logout")
                    assert lo2.status_code == 200
                    assert lo2.json()["data"]["revoked"] is False
            finally:
                await _clean_auth_state(mgr)

    _run(scenario())


def test_concurrent_refresh_atomic_and_revokes_on_race(migrated_auth_db: str) -> None:
    """Two simultaneous refreshes of the same token: exactly 1 succeeds, 2nd triggers replay."""

    async def scenario() -> None:
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        await _clean_auth_state(mgr)
        try:
            svc = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=RefreshTokenRepository(),
                password_hasher=Argon2idPasswordHasher.from_settings(settings),
                token_service=JWTService.from_settings(settings),
                rate_limiter=RedisRateLimiter(
                    None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False
                ),
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            async with session_scope(mgr.session_factory) as s:
                await svc.register(
                    s,
                    raw_email="race@example.com",
                    raw_password=VALID_PASSWORD,
                    locale="en",
                    client_ip="127.0.0.1",
                )
            async with session_scope(mgr.session_factory) as s:
                issued = await svc.login(
                    s,
                    raw_email="race@example.com",
                    raw_password=VALID_PASSWORD,
                    client_ip="127.0.0.1",
                )

            async def attempt() -> tuple[str, Any]:
                async with session_scope(mgr.session_factory) as s:
                    try:
                        res = await svc.refresh(
                            s,
                            raw_refresh_token=issued.refresh_token,
                            presented_csrf_token=issued.csrf_token,
                        )
                        return "ok", res
                    except Exception as exc:
                        return "err", type(exc).__name__

            results = await asyncio.gather(attempt(), attempt())
            outcomes = sorted(kind for kind, _ in results)
            assert outcomes == ["err", "ok"], f"Expected 1 ok + 1 replay error, got {results}"

            winner = next(val for kind, val in results if kind == "ok")
            # Because the losing concurrent call hit consumed_at and revoked the family,
            # the winner's new descendant token must also be revoked!
            async with session_scope(mgr.session_factory) as s:
                with pytest.raises(RefreshTokenReplayError):
                    await svc.refresh(
                        s,
                        raw_refresh_token=winner.refresh_token,
                        presented_csrf_token=winner.csrf_token,
                    )
        finally:
            await _clean_auth_state(mgr)
            await mgr.dispose()

    _run(scenario())


def test_expiry_disable_deleted_user_rollback_and_rate_limiting(
    migrated_auth_db: str,
) -> None:
    async def scenario() -> None:
        settings = _settings(
            AUTH_LOGIN_RATE_LIMIT_PER_ACCOUNT=2,
            AUTH_LOGIN_RATE_LIMIT_PER_IP=10,
            AUTH_REGISTER_RATE_LIMIT_PER_IP=2,
            REFRESH_TOKEN_IDLE_TTL_SECONDS=600,
            REFRESH_TOKEN_ABSOLUTE_TTL_SECONDS=900,
        )
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            await _clean_auth_state(mgr)
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # 1. Idle & absolute expiry enforcement
                    data, rt, csrf = await _register_and_login(client, "expiry@example.com")
                    user_id = UUID(data["data"]["user"]["id"])
                    access_token = data["data"]["access_token"]

                    # Force family_expires_at in the past -> rejected
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE public.refresh_tokens "
                                "SET expires_at = now() - interval '1 minute', "
                                "family_expires_at = now() - interval '1 minute'"
                            )
                        )
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt, "ada_csrf_token": csrf},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf},
                        )
                    ).status_code == 401

                    # 2. User deactivation rejects both access JWT (/me) and refresh
                    _, rt_d, csrf_d = await _register_and_login(client, "disable@example.com")
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE public.users SET is_active = false "
                                "WHERE email_normalized = 'disable@example.com'"
                            )
                        )
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt_d, "ada_csrf_token": csrf_d},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf_d},
                        )
                    ).status_code == 401

                    # Disable expiry user for /me check, then delete for missing-user check
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text("UPDATE public.users SET is_active = false WHERE id = :id"),
                            {"id": user_id},
                        )
                    assert (
                        await client.get(
                            "/api/v1/auth/me", headers={"Authorization": f"Bearer {access_token}"}
                        )
                    ).status_code == 401
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text("DELETE FROM public.users WHERE id = :id"), {"id": user_id}
                        )
                    assert (
                        await client.get(
                            "/api/v1/auth/me", headers={"Authorization": f"Bearer {access_token}"}
                        )
                    ).status_code == 401

                    # 3. Rate limiting (account limit=2) and NO raw email in Redis keys
                    assert (
                        await client.post(
                            "/api/v1/auth/login",
                            json={
                                "email": "rl_target@example.com",
                                "password": "wrong-password-123",
                            },
                        )
                    ).status_code == 401
                    assert (
                        await client.post(
                            "/api/v1/auth/login",
                            json={
                                "email": "rl_target@example.com",
                                "password": "wrong-password-123",
                            },
                        )
                    ).status_code == 401
                    rl_blocked = await client.post(
                        "/api/v1/auth/login",
                        json={"email": "rl_target@example.com", "password": "wrong-password-123"},
                    )
                    assert rl_blocked.status_code == 429
                    assert rl_blocked.json()["error"]["code"] == "AUTH_RATE_LIMITED"
                    assert TEST_REDIS_URL is not None
                    async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
                        rl_keys = [k async for k in rc.scan_iter("ada:rl:*")]
                        assert rl_keys
                        plain_sha = hashlib.sha256(b"rl_target@example.com").hexdigest()
                        expected_hmac = hmac_identifier(
                            TEST_HMAC_KEY.encode("utf-8"), "rl_target@example.com"
                        )
                        assert any(expected_hmac in k for k in rl_keys)
                        assert all(plain_sha not in k for k in rl_keys)
                        assert all("rl_target" not in k for k in rl_keys)

                    # 4. Rollback safety: failed rotation leaves original token unconsumed
                    await _clean_auth_state(mgr)
                    _, rt_rb, csrf_rb = await _register_and_login(client, "rb@example.com")
                    raw_hash = hash_token_sha256(rt_rb)
                    async with session_scope(mgr.session_factory) as s:
                        row = (
                            await s.execute(
                                select(RefreshToken).where(RefreshToken.token_hash == raw_hash)
                            )
                        ).scalar_one()
                        row.consumed_at = datetime.now(UTC)
                        await s.flush()
                        # Explicit rollback simulates DB failure before commit
                        await s.rollback()
                    assert (
                        await _post_with_cookies(
                            client,
                            "/api/v1/auth/refresh",
                            cookies={"ada_refresh_token": rt_rb, "ada_csrf_token": csrf_rb},
                            headers={"Origin": TEST_ORIGIN, "X-CSRF-Token": csrf_rb},
                        )
                    ).status_code == 200

                    # 5. Production cookie flags include Secure
                    prod_settings = Settings(
                        _env_file=None,
                        APP_ENV="production",
                        API_CORS_ORIGINS="https://app.example.com",
                        JWT_SIGNING_KEY="p" * 40,
                        AUTH_RATE_LIMIT_HMAC_KEY="h" * 40,
                        AUTH_COOKIE_SECURE=True,
                        AUTH_COOKIE_SAMESITE="strict",
                    )
                    resp = Response()
                    set_auth_cookies(
                        resp,
                        settings=prod_settings,
                        refresh_token=generate_opaque_token(32),
                        csrf_token=generate_opaque_token(32),
                        refresh_max_age_seconds=3600,
                    )
                    hdrs = [h.decode().lower() for k, h in resp.raw_headers if k == b"set-cookie"]
                    assert len(hdrs) == 2
                    assert all("secure" in h and "samesite=strict" in h for h in hdrs)

                    # 6. Rate limiter fail-closed returns RateLimiterUnavailableError
                    bad_rl = RedisRateLimiter(
                        None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=True
                    )
                    with pytest.raises(RateLimiterUnavailableError):
                        await bad_rl.check_and_increment(
                            bucket="auth:login:ip", identifier="1.2.3.4", limit=5, window_seconds=60
                        )
                    broken_client = AsyncMock()
                    broken_client.eval = AsyncMock(side_effect=OSError("redis down"))
                    down_rl = RedisRateLimiter(
                        broken_client, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=True
                    )
                    with pytest.raises(RateLimiterUnavailableError):
                        await down_rl.check_and_increment(
                            bucket="auth:login:ip", identifier="1.2.3.4", limit=5, window_seconds=60
                        )

                    # Verify User ORM query still clean
                    async with session_scope(mgr.session_factory) as s:
                        u = (
                            await s.execute(
                                select(User).where(User.email_normalized == "rb@example.com")
                            )
                        ).scalar_one()
                        assert u.auth_provider == "local"
            finally:
                await _clean_auth_state(mgr)

    _run(scenario())


async def _assert_family_invariants(mgr: DatabaseManager, family_id: UUID) -> tuple[bool, int]:
    """Assert family-level PostgreSQL invariants; return ``(is_revoked, active_token_count)``."""
    async with session_scope(mgr.session_factory) as s:
        family = (
            await s.execute(select(RefreshTokenFamily).where(RefreshTokenFamily.id == family_id))
        ).scalar_one()
        tokens = (
            (await s.execute(select(RefreshToken).where(RefreshToken.family_id == family_id)))
            .scalars()
            .all()
        )
        active = [t for t in tokens if t.consumed_at is None and t.revoked_at is None]
        if family.revoked_at is not None:
            # No unrevoked token may survive after a family-level revocation commits.
            unrevoked = [t for t in tokens if t.revoked_at is None]
            assert unrevoked == [], f"Found unrevoked tokens in revoked family: {unrevoked}"
            assert len(active) == 0
            return True, 0
        # Active family must have at most one live head (never duplicate active branches).
        assert len(active) == 1, f"Expected exactly 1 active head, got {len(active)}"
        return False, len(active)


def test_scenario_a_old_replay_vs_active_descendant_refresh(migrated_auth_db: str) -> None:
    """Scenario A: Replay of consumed RT1 interleaved deterministically with rotation of RT2."""

    async def scenario() -> None:
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        await _clean_auth_state(mgr)
        try:
            hasher = Argon2idPasswordHasher.from_settings(settings)
            jwt_svc = JWTService.from_settings(settings)
            rl = RedisRateLimiter(None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False)
            repo_a = RefreshTokenRepository()
            repo_b = RefreshTokenRepository()

            svc_setup = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=repo_a,
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            async with session_scope(mgr.session_factory) as s:
                await svc_setup.register(
                    s,
                    raw_email="scena@example.com",
                    raw_password=VALID_PASSWORD,
                    locale="en",
                    client_ip="127.0.0.1",
                )
            async with session_scope(mgr.session_factory) as s:
                rt1_session = await svc_setup.login(
                    s,
                    raw_email="scena@example.com",
                    raw_password=VALID_PASSWORD,
                    client_ip="127.0.0.1",
                )
                unrelated_session = await svc_setup.login(
                    s,
                    raw_email="scena@example.com",
                    raw_password=VALID_PASSWORD,
                    client_ip="127.0.0.1",
                )
            # Rotate RT1 -> RT2
            async with session_scope(mgr.session_factory) as s:
                rt2_session = await svc_setup.refresh(
                    s,
                    raw_refresh_token=rt1_session.refresh_token,
                    presented_csrf_token=rt1_session.csrf_token,
                )

            async with session_scope(mgr.session_factory) as s:
                fid = await repo_a.get_family_id_by_hash(
                    s, hash_token_sha256(rt1_session.refresh_token)
                )
                unrelated_fid = await repo_a.get_family_id_by_hash(
                    s, hash_token_sha256(unrelated_session.refresh_token)
                )
                assert fid is not None and unrelated_fid is not None and fid != unrelated_fid

            # Deterministic hook: TX A acquires family lock and pauses before revoking so TX B
            # is guaranteed to block on `refresh_token_families FOR UPDATE`.
            a_locked_family = asyncio.Event()
            release_a = asyncio.Event()
            orig_lock_a = repo_a.lock_family_for_update

            async def paused_lock_a(session: Any, family_id: UUID) -> RefreshTokenFamily | None:
                fam = await orig_lock_a(session, family_id)
                a_locked_family.set()
                await release_a.wait()
                return fam

            repo_a.lock_family_for_update = paused_lock_a  # type: ignore[method-assign]

            svc_a = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=repo_a,
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            svc_b = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=repo_b,
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )

            async def run_tx_a_replay_rt1() -> str:
                async with session_scope(mgr.session_factory) as s:
                    with pytest.raises(RefreshTokenReplayError):
                        await svc_a.refresh(
                            s,
                            raw_refresh_token=rt1_session.refresh_token,
                            presented_csrf_token=rt1_session.csrf_token,
                        )
                    return "replay_revoked"

            async def run_tx_b_rotate_rt2() -> str:
                await a_locked_family.wait()
                async with session_scope(mgr.session_factory) as s:
                    with pytest.raises(RefreshTokenReplayError):
                        await svc_b.refresh(
                            s,
                            raw_refresh_token=rt2_session.refresh_token,
                            presented_csrf_token=rt2_session.csrf_token,
                        )
                    return "descendant_blocked"

            task_a = asyncio.create_task(run_tx_a_replay_rt1())
            task_b = asyncio.create_task(run_tx_b_rotate_rt2())
            await a_locked_family.wait()
            # Give TX B a brief moment to actually queue on PostgreSQL FOR UPDATE lock.
            await asyncio.sleep(0.1)
            assert not task_b.done(), "TX B bypassed family-level FOR UPDATE lock!"
            release_a.set()

            res_a, res_b = await asyncio.gather(task_a, task_b)
            assert (res_a, res_b) == ("replay_revoked", "descendant_blocked")

            revoked, active = await _assert_family_invariants(mgr, fid)
            assert revoked is True and active == 0

            # No descendant was created; unrelated family remains valid!
            unrel_revoked, unrel_active = await _assert_family_invariants(mgr, unrelated_fid)
            assert unrel_revoked is False and unrel_active == 1
            async with session_scope(mgr.session_factory) as s:
                ok_other = await svc_b.refresh(
                    s,
                    raw_refresh_token=unrelated_session.refresh_token,
                    presented_csrf_token=unrelated_session.csrf_token,
                )
                assert ok_other.access_token
        finally:
            await _clean_auth_state(mgr)
            await mgr.dispose()

    _run(scenario())


def test_scenario_b_descendant_commits_before_replay_revokes_all(migrated_auth_db: str) -> None:
    """Scenario B: RT1->RT2->RT3 committed; replay of RT1 revokes RT1, RT2, and RT3."""

    async def scenario() -> None:
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        await _clean_auth_state(mgr)
        try:
            svc = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=RefreshTokenRepository(),
                password_hasher=Argon2idPasswordHasher.from_settings(settings),
                token_service=JWTService.from_settings(settings),
                rate_limiter=RedisRateLimiter(
                    None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False
                ),
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            async with session_scope(mgr.session_factory) as s:
                await svc.register(
                    s,
                    raw_email="scenb@example.com",
                    raw_password=VALID_PASSWORD,
                    locale="en",
                    client_ip="127.0.0.1",
                )
            async with session_scope(mgr.session_factory) as s:
                rt1 = await svc.login(
                    s,
                    raw_email="scenb@example.com",
                    raw_password=VALID_PASSWORD,
                    client_ip="127.0.0.1",
                )
            async with session_scope(mgr.session_factory) as s:
                rt2 = await svc.refresh(
                    s, raw_refresh_token=rt1.refresh_token, presented_csrf_token=rt1.csrf_token
                )
            async with session_scope(mgr.session_factory) as s:
                rt3 = await svc.refresh(
                    s, raw_refresh_token=rt2.refresh_token, presented_csrf_token=rt2.csrf_token
                )
                fid = await RefreshTokenRepository().get_family_id_by_hash(
                    s, hash_token_sha256(rt3.refresh_token)
                )
                assert fid is not None

            # Replay RT1 after RT3 is already committed
            async with session_scope(mgr.session_factory) as s:
                with pytest.raises(RefreshTokenReplayError):
                    await svc.refresh(
                        s, raw_refresh_token=rt1.refresh_token, presented_csrf_token=rt1.csrf_token
                    )

            revoked, active = await _assert_family_invariants(mgr, fid)
            assert revoked is True and active == 0

            # Every token in the family (RT2, RT3) is now unusable
            for stale in (rt2, rt3):
                async with session_scope(mgr.session_factory) as s:
                    with pytest.raises(RefreshTokenReplayError):
                        await svc.refresh(
                            s,
                            raw_refresh_token=stale.refresh_token,
                            presented_csrf_token=stale.csrf_token,
                        )
        finally:
            await _clean_auth_state(mgr)
            await mgr.dispose()

    _run(scenario())


def test_scenario_c_logout_vs_concurrent_descendant_refresh(migrated_auth_db: str) -> None:
    """Scenario C: Logout serialized against concurrent RT2 rotation leaves zero live tokens."""

    async def scenario() -> None:
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        await _clean_auth_state(mgr)
        try:
            hasher = Argon2idPasswordHasher.from_settings(settings)
            jwt_svc = JWTService.from_settings(settings)
            rl = RedisRateLimiter(None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False)
            repo_lo = RefreshTokenRepository()
            repo_rf = RefreshTokenRepository()

            svc_lo = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=repo_lo,
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            svc_rf = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=repo_rf,
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            async with session_scope(mgr.session_factory) as s:
                await svc_lo.register(
                    s,
                    raw_email="scenc@example.com",
                    raw_password=VALID_PASSWORD,
                    locale="en",
                    client_ip="127.0.0.1",
                )
            async with session_scope(mgr.session_factory) as s:
                rt1 = await svc_lo.login(
                    s,
                    raw_email="scenc@example.com",
                    raw_password=VALID_PASSWORD,
                    client_ip="127.0.0.1",
                )
            async with session_scope(mgr.session_factory) as s:
                rt2 = await svc_lo.refresh(
                    s, raw_refresh_token=rt1.refresh_token, presented_csrf_token=rt1.csrf_token
                )
                fid = await repo_lo.get_family_id_by_hash(s, hash_token_sha256(rt2.refresh_token))
                assert fid is not None

            # Interleave: TX refresh (RT2 -> RT3) acquires family lock first, then logout waits.
            rf_locked = asyncio.Event()
            release_rf = asyncio.Event()
            orig_lock_rf = repo_rf.lock_family_for_update

            async def paused_lock_rf(session: Any, family_id: UUID) -> RefreshTokenFamily | None:
                fam = await orig_lock_rf(session, family_id)
                rf_locked.set()
                await release_rf.wait()
                return fam

            repo_rf.lock_family_for_update = paused_lock_rf  # type: ignore[method-assign]

            async def do_refresh() -> Any:
                async with session_scope(mgr.session_factory) as s:
                    return await svc_rf.refresh(
                        s, raw_refresh_token=rt2.refresh_token, presented_csrf_token=rt2.csrf_token
                    )

            async def do_logout() -> bool:
                await rf_locked.wait()
                async with session_scope(mgr.session_factory) as s:
                    return await svc_lo.logout(
                        s,
                        raw_refresh_token=rt2.refresh_token,
                        presented_csrf_token=rt2.csrf_token,
                    )

            t_rf = asyncio.create_task(do_refresh())
            t_lo = asyncio.create_task(do_logout())
            await rf_locked.wait()
            await asyncio.sleep(0.1)
            assert not t_lo.done(), "Logout bypassed family-level FOR UPDATE lock!"
            release_rf.set()

            rt3, _ = await asyncio.gather(t_rf, t_lo)
            # Even though RT3 was just created by do_refresh(), logout revoked the whole family!
            revoked, active = await _assert_family_invariants(mgr, fid)
            assert revoked is True and active == 0

            async with session_scope(mgr.session_factory) as s:
                with pytest.raises(RefreshTokenReplayError):
                    await svc_rf.refresh(
                        s,
                        raw_refresh_token=rt3.refresh_token,
                        presented_csrf_token=rt3.csrf_token,
                    )
        finally:
            await _clean_auth_state(mgr)
            await mgr.dispose()

    _run(scenario())


def test_scenario_d_mixed_family_stress_invariants(migrated_auth_db: str) -> None:
    """Scenario D: Repeated mixed refresh/replay/logout rounds preserve family invariants."""

    async def scenario() -> None:
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        await _clean_auth_state(mgr)
        try:
            svc = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=RefreshTokenRepository(),
                password_hasher=Argon2idPasswordHasher.from_settings(settings),
                token_service=JWTService.from_settings(settings),
                rate_limiter=RedisRateLimiter(
                    None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False
                ),
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=AuditService(AuditRepository()),
            )
            async with session_scope(mgr.session_factory) as s:
                await svc.register(
                    s,
                    raw_email="stress@example.com",
                    raw_password=VALID_PASSWORD,
                    locale="en",
                    client_ip="127.0.0.1",
                )

            for round_idx in range(10):
                async with session_scope(mgr.session_factory) as s:
                    cur = await svc.login(
                        s,
                        raw_email="stress@example.com",
                        raw_password=VALID_PASSWORD,
                        client_ip="127.0.0.1",
                    )
                    fid = await RefreshTokenRepository().get_family_id_by_hash(
                        s, hash_token_sha256(cur.refresh_token)
                    )
                    assert fid is not None

                history = [cur]
                for _ in range(3):
                    async with session_scope(mgr.session_factory) as s:
                        cur = await svc.refresh(
                            s,
                            raw_refresh_token=cur.refresh_token,
                            presented_csrf_token=cur.csrf_token,
                        )
                    history.append(cur)
                    revoked, active = await _assert_family_invariants(mgr, fid)
                    assert revoked is False and active == 1

                if round_idx % 2 == 0:
                    # Replay an ancestor token concurrently with current refresh
                    ancestor = history[0]

                    async def _replay(tok: Any = ancestor) -> str:
                        async with session_scope(mgr.session_factory) as s:
                            try:
                                await svc.refresh(
                                    s,
                                    raw_refresh_token=tok.refresh_token,
                                    presented_csrf_token=tok.csrf_token,
                                )
                                return "ok"
                            except RefreshTokenReplayError:
                                return "replay"

                    async def _rotate(tok: Any = cur) -> str:
                        async with session_scope(mgr.session_factory) as s:
                            try:
                                await svc.refresh(
                                    s,
                                    raw_refresh_token=tok.refresh_token,
                                    presented_csrf_token=tok.csrf_token,
                                )
                                return "ok"
                            except RefreshTokenReplayError:
                                return "replay"

                    outcomes = await asyncio.gather(_replay(), _rotate())
                    assert "replay" in outcomes
                else:
                    async with session_scope(mgr.session_factory) as s:
                        await svc.logout(
                            s,
                            raw_refresh_token=cur.refresh_token,
                            presented_csrf_token=cur.csrf_token,
                        )

                revoked, active = await _assert_family_invariants(mgr, fid)
                assert revoked is True and active == 0
        finally:
            await _clean_auth_state(mgr)
            await mgr.dispose()

    _run(scenario())


def test_same_origin_production_csrf_topology(migrated_auth_db: str) -> None:
    """Verify approved Option A reverse-proxy same-origin cookie & CSRF contract."""
    prod_origin = "https://app.example.com"

    async def scenario() -> None:
        settings = _settings(
            APP_ENV=AppEnv.PRODUCTION,
            API_CORS_ORIGINS=prod_origin,
            AUTH_COOKIE_SECURE=True,
            AUTH_COOKIE_SAMESITE="lax",
            JWT_SIGNING_KEY="p" * 40,
            AUTH_RATE_LIMIT_HMAC_KEY="h" * 40,
        )
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            await _clean_auth_state(mgr)
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url=prod_origin) as client:
                    _, rt, csrf = await _register_and_login(client, "prod@example.com")
                    # Cross-subdomain Origin MUST be rejected under same-origin host-only contract
                    evil_sub = await _post_with_cookies(
                        client,
                        "/api/v1/auth/refresh",
                        cookies={"ada_refresh_token": rt, "ada_csrf_token": csrf},
                        headers={
                            "Origin": "https://other.example.com",
                            "X-CSRF-Token": csrf,
                        },
                    )
                    assert evil_sub.status_code == 403

                    # Same-origin reverse-proxy request with matching CSRF succeeds
                    ok = await _post_with_cookies(
                        client,
                        "/api/v1/auth/refresh",
                        cookies={"ada_refresh_token": rt, "ada_csrf_token": csrf},
                        headers={"Origin": prod_origin, "X-CSRF-Token": csrf},
                    )
                    assert ok.status_code == 200
                    set_cookies = [c.lower() for c in ok.headers.get_list("set-cookie")]
                    assert len(set_cookies) == 2
                    for hdr in set_cookies:
                        assert "secure" in hdr
                        assert "samesite=lax" in hdr
                        assert "path=/api/v1/auth" in hdr
                        assert "domain=" not in hdr
                    assert any("ada_refresh_token=" in h and "httponly" in h for h in set_cookies)
                    assert any("ada_csrf_token=" in h and "httponly" not in h for h in set_cookies)
            finally:
                await _clean_auth_state(mgr)

    _run(scenario())
