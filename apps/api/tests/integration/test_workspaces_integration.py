"""Real PostgreSQL 18 integration tests for Personal Workspaces & AuthZ (TASK 1.9)."""

import asyncio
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
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.modules.audit.repository import AuditRepository
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.identity.errors import EmailAlreadyExistsError
from autonomous_data_analyst.modules.identity.models import User
from autonomous_data_analyst.modules.identity.passwords import Argon2idPasswordHasher
from autonomous_data_analyst.modules.identity.rate_limit import RedisRateLimiter
from autonomous_data_analyst.modules.identity.repository import (
    RefreshTokenRepository,
    UserRepository,
)
from autonomous_data_analyst.modules.identity.service import AuthService
from autonomous_data_analyst.modules.identity.tokens import JWTService
from autonomous_data_analyst.modules.workspaces.context import WorkspaceRole
from autonomous_data_analyst.modules.workspaces.errors import WorkspaceAccessDeniedError
from autonomous_data_analyst.modules.workspaces.models import Workspace, WorkspaceMembership
from autonomous_data_analyst.modules.workspaces.repository import WorkspaceRepository
from autonomous_data_analyst.modules.workspaces.service import (
    WorkspaceProvisioningService,
    WorkspaceService,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
API_ROOT = Path(__file__).resolve().parents[2]
TEST_JWT_KEY = "workspace-test-jwt-signing-key-min-32-bytes!!"
TEST_HMAC_KEY = "workspace-test-rate-limit-hmac-min-32-bytes!!"
VALID_PASSWORD = "workspace-secure-passphrase-2027-ok"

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
        "API_CORS_ORIGINS": "http://localhost:3000",
        "AUTH_COOKIE_SECURE": False,
        "AUTH_LOGIN_RATE_LIMIT_PER_IP": 100,
        "AUTH_LOGIN_RATE_LIMIT_PER_ACCOUNT": 100,
        "AUTH_REGISTER_RATE_LIMIT_PER_IP": 100,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _alembic_cfg(url: str) -> Config:
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    return Config(str(API_ROOT / "alembic.ini"))


@pytest.fixture(scope="module")
def migrated_ws_db() -> str:
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)
        command.upgrade(cfg, "head")
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()
    return TEST_DATABASE_URL


async def _clean(mgr: DatabaseManager) -> None:
    async with mgr.engine.begin() as conn:
        await conn.execute(text("DELETE FROM public.workspace_memberships"))
        await conn.execute(text("DELETE FROM public.workspaces"))
        await conn.execute(text("DELETE FROM public.refresh_tokens"))
        await conn.execute(text("DELETE FROM public.refresh_token_families"))
        await conn.execute(text("DELETE FROM public.users"))


async def _register_and_login(
    client: httpx.AsyncClient, email: str, locale: str = "en"
) -> tuple[UUID, str]:
    reg = await client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": VALID_PASSWORD, "locale": locale},
    )
    assert reg.status_code == 201, reg.text
    user_id = UUID(reg.json()["data"]["id"])
    login = await client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": VALID_PASSWORD},
    )
    assert login.status_code == 200, login.text
    return user_id, login.json()["data"]["access_token"]


def test_migration_0004_backfill_downgrade_reupgrade_and_constraints(migrated_ws_db: str) -> None:
    """Verify migration 0004 backfills pre-existing users safely and enforces DB constraints."""
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)
        command.downgrade(cfg, "0003_add_refresh_token_families")

        # Seed two pre-existing users BEFORE upgrading to 0004.
        u_en = uuid4()
        u_ru = uuid4()

        async def seed() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.begin() as conn:
                    await conn.execute(text("DELETE FROM public.users"))
                    await conn.execute(
                        text(
                            "INSERT INTO public.users "
                            "(id, email_normalized, password_hash, locale) "
                            "VALUES (:id1, 'pre_en@example.com', 'hash1', 'en'), "
                            "(:id2, 'pre_ru@example.com', 'hash2', 'ru')"
                        ),
                        {"id1": u_en, "id2": u_ru},
                    )
            finally:
                await mgr.dispose()

        _run(seed())
        command.upgrade(cfg, "head")

        async def verify() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.connect() as conn:
                    rev = await conn.run_sync(
                        lambda c: MigrationContext.configure(c).get_current_revision()
                    )
                    assert rev == "0011_dataset_ingestion_pipeline"

                    ws_rows = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT id, name, workspace_type, owner_user_id, status "
                                    "FROM public.workspaces"
                                )
                            )
                        )
                        .mappings()
                        .all()
                    )
                    assert len(ws_rows) == 2
                    by_owner = {r["owner_user_id"]: r for r in ws_rows}
                    assert by_owner[u_en]["name"] == "Personal Workspace"
                    assert by_owner[u_ru]["name"] == "Персональное пространство"
                    assert all(r["workspace_type"] == "personal" for r in ws_rows)
                    assert all(r["status"] == "active" for r in ws_rows)

                    mem_rows = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT workspace_id, user_id, role, status "
                                    "FROM public.workspace_memberships"
                                )
                            )
                        )
                        .mappings()
                        .all()
                    )
                    assert len(mem_rows) == 2
                    for mr in mem_rows:
                        assert mr["role"] == "owner"
                        assert mr["status"] == "active"
                        assert by_owner[mr["user_id"]]["id"] == mr["workspace_id"]

                # DB uniqueness: duplicate personal workspace for same owner rejected
                with pytest.raises(IntegrityError):
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "INSERT INTO public.workspaces "
                                "(id, name, workspace_type, owner_user_id, status) "
                                "VALUES (:id, 'Dup', 'personal', :owner, 'active')"
                            ),
                            {"id": uuid4(), "owner": u_en},
                        )

                # DB CHECK: non-personal type rejected in Phase 1
                with pytest.raises(IntegrityError):
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "INSERT INTO public.workspaces "
                                "(id, name, workspace_type, owner_user_id, status) "
                                "VALUES (:id, 'Org', 'organization', :owner, 'active')"
                            ),
                            {"id": uuid4(), "owner": u_en},
                        )

                # DB uniqueness: duplicate membership (workspace_id, user_id) rejected
                en_ws_id = by_owner[u_en]["id"]
                with pytest.raises(IntegrityError):
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "INSERT INTO public.workspace_memberships "
                                "(id, workspace_id, user_id, role, status) "
                                "VALUES (:id, :ws, :uid, 'owner', 'active')"
                            ),
                            {"id": uuid4(), "ws": en_ws_id, "uid": u_en},
                        )

                # DB CHECK: unsupported role rejected
                with pytest.raises(IntegrityError):
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "INSERT INTO public.workspace_memberships "
                                "(id, workspace_id, user_id, role, status) "
                                "VALUES (:id, :ws, :uid, 'admin', 'active')"
                            ),
                            {"id": uuid4(), "ws": en_ws_id, "uid": u_ru},
                        )

                # DB uniqueness: second active owner in same workspace rejected
                with pytest.raises(IntegrityError):
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "INSERT INTO public.workspace_memberships "
                                "(id, workspace_id, user_id, role, status) "
                                "VALUES (:id, :ws, :uid, 'owner', 'active')"
                            ),
                            {"id": uuid4(), "ws": en_ws_id, "uid": u_ru},
                        )
            finally:
                await _clean(mgr)
                await mgr.dispose()

        _run(verify())
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


def test_atomic_provisioning_rollback_and_concurrent_registration(migrated_ws_db: str) -> None:
    """Verify A (atomic), B (rollback on failure), and C (duplicate + concurrent register)."""

    async def scenario() -> None:
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        await _clean(mgr)
        try:
            hasher = Argon2idPasswordHasher.from_settings(settings)
            jwt_svc = JWTService.from_settings(settings)
            rl = RedisRateLimiter(None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False)
            real_provisioner = WorkspaceProvisioningService(WorkspaceRepository())

            # B. Simulated provisioning failure rolls back user + workspace + membership.
            failing_provisioner = AsyncMock()
            failing_provisioner.provision_personal_workspace = AsyncMock(
                side_effect=RuntimeError("simulated workspace db failure")
            )
            svc_fail = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=RefreshTokenRepository(),
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=failing_provisioner,
                audit_recorder=AuditService(AuditRepository()),
            )
            with pytest.raises(RuntimeError, match="simulated workspace db failure"):
                async with session_scope(mgr.session_factory) as s:
                    await svc_fail.register(
                        s,
                        raw_email="rollback@example.com",
                        raw_password=VALID_PASSWORD,
                        locale="en",
                        client_ip="127.0.0.1",
                    )

            async with mgr.engine.connect() as conn:
                assert (
                    await conn.execute(text("SELECT count(*) FROM public.users"))
                ).scalar_one() == 0
                assert (
                    await conn.execute(text("SELECT count(*) FROM public.workspaces"))
                ).scalar_one() == 0
                assert (
                    await conn.execute(text("SELECT count(*) FROM public.workspace_memberships"))
                ).scalar_one() == 0

            # C. Concurrent duplicate registrations: exactly 1 succeeds, zero partial state.
            svc_ok = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=RefreshTokenRepository(),
                password_hasher=hasher,
                token_service=jwt_svc,
                rate_limiter=rl,
                workspace_provisioner=real_provisioner,
                audit_recorder=AuditService(AuditRepository()),
            )

            async def try_reg(email: str) -> str:
                async with session_scope(mgr.session_factory) as s:
                    try:
                        await svc_ok.register(
                            s,
                            raw_email=email,
                            raw_password=VALID_PASSWORD,
                            locale="ru",
                            client_ip="127.0.0.1",
                        )
                        return "created"
                    except EmailAlreadyExistsError:
                        return "duplicate"

            outcomes = await asyncio.gather(
                try_reg("concurrent@example.com"),
                try_reg("CONCURRENT@EXAMPLE.COM"),
            )
            assert sorted(outcomes) == ["created", "duplicate"]

            async with session_scope(mgr.session_factory) as s:
                users = (await s.execute(select(User))).scalars().all()
                workspaces = (await s.execute(select(Workspace))).scalars().all()
                memberships = (await s.execute(select(WorkspaceMembership))).scalars().all()
                assert len(users) == 1
                assert len(workspaces) == 1
                assert len(memberships) == 1
                assert workspaces[0].owner_user_id == users[0].id
                assert workspaces[0].workspace_type == "personal"
                assert workspaces[0].name == "Персональное пространство"
                assert memberships[0].workspace_id == workspaces[0].id
                assert memberships[0].user_id == users[0].id
                assert memberships[0].role == "owner"
                assert memberships[0].status == "active"
        finally:
            await _clean(mgr)
            await mgr.dispose()

    _run(scenario())


def test_cross_tenant_isolation_api_contract_and_fail_closed_context(
    migrated_ws_db: str,
) -> None:
    """Verify D (WorkspaceContext), E (cross-tenant isolation), F (role), H (API contract)."""

    async def scenario() -> None:
        app = create_app(_settings())
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            await _clean(mgr)
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # Extra role field on register rejected (mass assignment prevention)
                    bad_reg = await client.post(
                        "/api/v1/auth/register",
                        json={
                            "email": "hack@example.com",
                            "password": VALID_PASSWORD,
                            "role": "admin",
                        },
                    )
                    assert bad_reg.status_code == 422

                    # Unauthenticated access rejected
                    assert (await client.get("/api/v1/workspaces/current")).status_code == 401

                    user_a, tok_a = await _register_and_login(client, "user_a@example.com", "en")
                    user_b, tok_b = await _register_and_login(client, "user_b@example.com", "ru")

                    res_a = await client.get(
                        "/api/v1/workspaces/current",
                        headers={"Authorization": f"Bearer {tok_a}"},
                    )
                    res_b = await client.get(
                        "/api/v1/workspaces/current",
                        headers={"Authorization": f"Bearer {tok_b}"},
                    )
                    assert res_a.status_code == 200
                    assert res_b.status_code == 200
                    data_a = res_a.json()["data"]
                    data_b = res_b.json()["data"]
                    assert data_a["id"] != data_b["id"]
                    assert data_a["workspace_type"] == "personal"
                    assert data_a["role"] == "owner"
                    assert data_a["status"] == "active"
                    assert res_a.json()["meta"]["api_version"] == "v1"
                    assert res_a.json()["meta"]["trace_id"]
                    assert "password_hash" not in res_a.text

                    ws_a_id = UUID(data_a["id"])
                    ws_b_id = UUID(data_b["id"])

                    # Caller-supplied X-Workspace-ID header MUST be ignored
                    spoof_hdr = await client.get(
                        "/api/v1/workspaces/current",
                        headers={
                            "Authorization": f"Bearer {tok_a}",
                            "X-Workspace-ID": str(ws_b_id),
                        },
                    )
                    assert spoof_hdr.status_code == 200
                    assert spoof_hdr.json()["data"]["id"] == str(ws_a_id)

                    # JWT carrying injected workspace_id claim MUST NOT override DB resolution
                    injected_jwt = jwt.encode(
                        {
                            "iss": "https://api.autonomous-analyst.local",
                            "aud": "autonomous-analyst-api",
                            "sub": str(user_a),
                            "jti": uuid4().hex,
                            "typ": "access",
                            "workspace_id": str(ws_b_id),
                            "role": "admin",
                            "iat": int(datetime.now(UTC).timestamp()),
                            "exp": int((datetime.now(UTC) + timedelta(minutes=5)).timestamp()),
                        },
                        TEST_JWT_KEY,
                        algorithm="HS256",
                    )
                    spoof_jwt = await client.get(
                        "/api/v1/workspaces/current",
                        headers={"Authorization": f"Bearer {injected_jwt}"},
                    )
                    assert spoof_jwt.status_code == 200
                    assert spoof_jwt.json()["data"]["id"] == str(ws_a_id)
                    assert spoof_jwt.json()["data"]["role"] == "owner"

                    # Membership-backed authorization guard blocks cross-tenant UUID probes
                    ws_svc = WorkspaceService(
                        WorkspaceRepository(), AuditService(AuditRepository())
                    )
                    async with session_scope(mgr.session_factory) as s:
                        with pytest.raises(WorkspaceAccessDeniedError) as err_other:
                            await ws_svc.authorize_workspace_access(
                                s, user_id=user_a, workspace_id=ws_b_id
                            )
                        with pytest.raises(WorkspaceAccessDeniedError) as err_missing:
                            await ws_svc.authorize_workspace_access(
                                s, user_id=user_a, workspace_id=uuid4()
                            )
                        # Identical safe error message prevents workspace existence probing
                        assert err_other.value.message == err_missing.value.message
                        own_ctx = await ws_svc.authorize_workspace_access(
                            s, user_id=user_a, workspace_id=ws_a_id
                        )
                        assert own_ctx.workspace_id == ws_a_id
                        assert own_ctx.role is WorkspaceRole.OWNER

                    # Inactive membership fails closed
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE public.workspace_memberships SET status = 'inactive' "
                                "WHERE workspace_id = :ws"
                            ),
                            {"ws": ws_a_id},
                        )
                    assert (
                        await client.get(
                            "/api/v1/workspaces/current",
                            headers={"Authorization": f"Bearer {tok_a}"},
                        )
                    ).status_code == 403

                    # Disabled workspace fails closed
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE public.workspace_memberships SET status = 'active' "
                                "WHERE workspace_id = :ws"
                            ),
                            {"ws": ws_a_id},
                        )
                        await conn.execute(
                            text("UPDATE public.workspaces SET status = 'disabled' WHERE id = :ws"),
                            {"ws": ws_a_id},
                        )
                    assert (
                        await client.get(
                            "/api/v1/workspaces/current",
                            headers={"Authorization": f"Bearer {tok_a}"},
                        )
                    ).status_code == 403

                    # Missing personal workspace fails closed (NO silent auto-create!)
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text("DELETE FROM public.workspaces WHERE id = :ws"), {"ws": ws_a_id}
                        )
                    assert (
                        await client.get(
                            "/api/v1/workspaces/current",
                            headers={"Authorization": f"Bearer {tok_a}"},
                        )
                    ).status_code == 403
                    async with mgr.engine.connect() as conn:
                        remaining_a = (
                            await conn.execute(
                                text(
                                    "SELECT count(*) FROM public.workspaces "
                                    "WHERE owner_user_id = :u"
                                ),
                                {"u": user_a},
                            )
                        ).scalar_one()
                        assert remaining_a == 0

                    # Ambiguous state (>1 personal workspace returned) fails closed
                    fake_repo = AsyncMock()
                    fake_repo.list_personal_workspaces_for_owner = AsyncMock(
                        return_value=[object(), object()]
                    )
                    with pytest.raises(WorkspaceAccessDeniedError):
                        async with session_scope(mgr.session_factory) as s:
                            await WorkspaceService(
                                fake_repo, AuditService(AuditRepository())
                            ).resolve_personal_context(s, user_id=user_b)

                    # User B remains completely unaffected
                    still_b = await client.get(
                        "/api/v1/workspaces/current",
                        headers={"Authorization": f"Bearer {tok_b}"},
                    )
                    assert still_b.status_code == 200
                    assert still_b.json()["data"]["id"] == str(ws_b_id)
            finally:
                await _clean(mgr)

    _run(scenario())


def test_composite_owner_fk_rejects_mismatched_owner_and_preserves_cascades(
    migrated_ws_db: str,
) -> None:
    """Verify TASK 1.9.1 composite FK invariant, cascades, and safe migration validation."""
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)

        async def scenario() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            await _clean(mgr)
            try:
                # 1. Verify catalog constraints: single composite CASCADE FK, no duplicate FKs.
                async with mgr.engine.connect() as conn:
                    fk_rows = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT conname, confdeltype "
                                    "FROM pg_constraint "
                                    "WHERE conrelid = 'public.workspace_memberships'::regclass "
                                    "AND contype = 'f'"
                                )
                            )
                        )
                        .mappings()
                        .all()
                    )
                    fk_map = {r["conname"]: r["confdeltype"] for r in fk_rows}
                    assert fk_map == {"fk_workspace_memberships_workspace_owner": "c"}

                # 2. Exact required scenario: inactive owner membership does NOT allow User B
                # to be inserted as active owner of Workspace A.
                user_a = uuid4()
                user_b = uuid4()
                ws_a = uuid4()
                ws_b = uuid4()
                mem_a = uuid4()
                mem_b = uuid4()

                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.users "
                            "(id, email_normalized, password_hash, locale) "
                            "VALUES (:ua, 'fk_a@example.com', 'hash_a', 'en'), "
                            "(:ub, 'fk_b@example.com', 'hash_b', 'en')"
                        ),
                        {"ua": user_a, "ub": user_b},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO public.workspaces "
                            "(id, name, workspace_type, owner_user_id, status) "
                            "VALUES (:wsa, 'WS A', 'personal', :ua, 'active'), "
                            "(:wsb, 'WS B', 'personal', :ub, 'active')"
                        ),
                        {"wsa": ws_a, "ua": user_a, "wsb": ws_b, "ub": user_b},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO public.workspace_memberships "
                            "(id, workspace_id, user_id, role, status) "
                            "VALUES (:ma, :wsa, :ua, 'owner', 'active'), "
                            "(:mb, :wsb, :ub, 'owner', 'active')"
                        ),
                        {
                            "ma": mem_a,
                            "wsa": ws_a,
                            "ua": user_a,
                            "mb": mem_b,
                            "wsb": ws_b,
                            "ub": user_b,
                        },
                    )
                    # Deactivate User A's membership: valid for the actual owner.
                    await conn.execute(
                        text(
                            "UPDATE public.workspace_memberships "
                            "SET status = 'inactive' WHERE id = :ma"
                        ),
                        {"ma": mem_a},
                    )

                # Confirm inactive membership for the real owner remains stored and valid.
                async with mgr.engine.connect() as conn:
                    status_a = (
                        await conn.execute(
                            text("SELECT status FROM public.workspace_memberships WHERE id = :ma"),
                            {"ma": mem_a},
                        )
                    ).scalar_one()
                    assert status_a == "inactive"

                # Attempting to add User B as active owner of Workspace A MUST fail on FK.
                with pytest.raises(IntegrityError) as exc_info:
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "INSERT INTO public.workspace_memberships "
                                "(id, workspace_id, user_id, role, status) "
                                "VALUES (:id, :wsa, :ub, 'owner', 'active')"
                            ),
                            {"id": uuid4(), "wsa": ws_a, "ub": user_b},
                        )
                assert "fk_workspace_memberships_workspace_owner" in str(exc_info.value)

                # 3. Workspace deletion cascades cleanly to its memberships.
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("DELETE FROM public.workspaces WHERE id = :wsa"),
                        {"wsa": ws_a},
                    )
                async with mgr.engine.connect() as conn:
                    cnt_wsa = (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM public.workspace_memberships "
                                "WHERE workspace_id = :wsa"
                            ),
                            {"wsa": ws_a},
                        )
                    ).scalar_one()
                    assert cnt_wsa == 0

                # 4. User deletion cascades to workspaces AND transitively to memberships.
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("DELETE FROM public.users WHERE id = :ub"),
                        {"ub": user_b},
                    )
                async with mgr.engine.connect() as conn:
                    cnt_wsb = (
                        await conn.execute(
                            text("SELECT count(*) FROM public.workspaces WHERE id = :wsb"),
                            {"wsb": ws_b},
                        )
                    ).scalar_one()
                    cnt_mb = (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM public.workspace_memberships "
                                "WHERE workspace_id = :wsb"
                            ),
                            {"wsb": ws_b},
                        )
                    ).scalar_one()
                    assert cnt_wsb == 0
                    assert cnt_mb == 0
            finally:
                await _clean(mgr)
                await mgr.dispose()

        _run(scenario())

        # 5. Downgrade 0005 -> 0004 restores legacy FKs cleanly without losing valid data,
        #    and upgrade 0004 -> 0005 fails explicitly if inconsistent historical rows exist.
        valid_u = uuid4()
        other_u = uuid4()
        valid_ws = uuid4()
        bad_mem = uuid4()

        async def seed_for_downgrade() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.users "
                            "(id, email_normalized, password_hash, locale) "
                            "VALUES (:vu, 'valid_dg@example.com', 'hash_v', 'en'), "
                            "(:ou, 'other_dg@example.com', 'hash_o', 'en')"
                        ),
                        {"vu": valid_u, "ou": other_u},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO public.workspaces "
                            "(id, name, workspace_type, owner_user_id, status) "
                            "VALUES (:ws, 'Valid WS', 'personal', :vu, 'active')"
                        ),
                        {"ws": valid_ws, "vu": valid_u},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO public.workspace_memberships "
                            "(id, workspace_id, user_id, role, status) "
                            "VALUES (:id, :ws, :vu, 'owner', 'active')"
                        ),
                        {"id": uuid4(), "ws": valid_ws, "vu": valid_u},
                    )
            finally:
                await mgr.dispose()

        _run(seed_for_downgrade())
        command.downgrade(cfg, "0004_workspaces_and_memberships")

        async def check_0004_and_inject_bad_row() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.connect() as conn:
                    fk_rows = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT conname FROM pg_constraint "
                                    "WHERE conrelid = 'public.workspace_memberships'::regclass "
                                    "AND contype = 'f'"
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert set(fk_rows) == {
                        "fk_workspace_memberships_workspace_id_workspaces",
                        "fk_workspace_memberships_user_id_users",
                    }
                    # Valid data preserved across downgrade.
                    assert (
                        await conn.execute(text("SELECT count(*) FROM public.workspaces"))
                    ).scalar_one() == 1
                # Under 0004 (without composite FK), inconsistent row can exist.
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.workspace_memberships "
                            "SET status = 'inactive' WHERE workspace_id = :ws"
                        ),
                        {"ws": valid_ws},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO public.workspace_memberships "
                            "(id, workspace_id, user_id, role, status) "
                            "VALUES (:bm, :ws, :ou, 'owner', 'active')"
                        ),
                        {"bm": bad_mem, "ws": valid_ws, "ou": other_u},
                    )
            finally:
                await mgr.dispose()

        _run(check_0004_and_inject_bad_row())

        with pytest.raises(IntegrityError, match="fk_workspace_memberships_workspace_owner"):
            command.upgrade(cfg, "0005_enforce_workspace_owner_fk")

        async def verify_unchanged_then_cleanup() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.connect() as conn:
                    rev = await conn.run_sync(
                        lambda c: MigrationContext.configure(c).get_current_revision()
                    )
                    assert rev == "0004_workspaces_and_memberships"
                    bad_exists = (
                        await conn.execute(
                            text(
                                "SELECT count(*) FROM public.workspace_memberships WHERE id = :bm"
                            ),
                            {"bm": bad_mem},
                        )
                    ).scalar_one()
                    assert bad_exists == 1
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("DELETE FROM public.workspace_memberships WHERE id = :bm"),
                        {"bm": bad_mem},
                    )
                    await conn.execute(
                        text(
                            "UPDATE public.workspace_memberships "
                            "SET status = 'active' WHERE workspace_id = :ws AND user_id = :vu"
                        ),
                        {"ws": valid_ws, "vu": valid_u},
                    )
            finally:
                await mgr.dispose()

        _run(verify_unchanged_then_cleanup())
        command.upgrade(cfg, "head")

        async def final_cleanup() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.connect() as conn:
                    rev = await conn.run_sync(
                        lambda c: MigrationContext.configure(c).get_current_revision()
                    )
                    assert rev == "0011_dataset_ingestion_pipeline"
                    assert (
                        await conn.execute(text("SELECT count(*) FROM public.workspaces"))
                    ).scalar_one() == 1
            finally:
                await _clean(mgr)
                await mgr.dispose()

        _run(final_cleanup())
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()
