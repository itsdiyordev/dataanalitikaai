"""Real PostgreSQL 18 + Redis 8 integration tests for Base Audit Trail (TASK 1.10)."""

import asyncio
import os
import secrets
import sys
from collections.abc import Coroutine
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, ProgrammingError

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.modules.audit.errors import AuditWriteError
from autonomous_data_analyst.modules.audit.hashing import (
    GENESIS_HASH,
    GLOBAL_CHAIN_SCOPE_KEY,
    HASH_VERSION,
    compute_entry_hash,
    derive_chain_scope_key,
)
from autonomous_data_analyst.modules.audit.models import AuditEvent
from autonomous_data_analyst.modules.audit.repository import AuditRepository
from autonomous_data_analyst.modules.audit.schemas import (
    AuditAction,
    AuditEventInput,
    AuditStatus,
)
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.identity.models import User
from autonomous_data_analyst.modules.identity.passwords import Argon2idPasswordHasher
from autonomous_data_analyst.modules.identity.rate_limit import RedisRateLimiter
from autonomous_data_analyst.modules.identity.repository import (
    RefreshTokenRepository,
    UserRepository,
)
from autonomous_data_analyst.modules.identity.service import AuthService
from autonomous_data_analyst.modules.identity.tokens import JWTService
from autonomous_data_analyst.modules.workspaces.models import Workspace, WorkspaceMembership
from autonomous_data_analyst.modules.workspaces.repository import WorkspaceRepository
from autonomous_data_analyst.modules.workspaces.service import WorkspaceProvisioningService

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
API_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = API_ROOT.parents[1]
ROLE_SQL_PATH = REPO_ROOT / "infra" / "postgres" / "02_create_audit_writer_role.sql"
TEST_JWT_KEY = "audit-test-jwt-signing-key-min-32-bytes!!!!"
TEST_HMAC_KEY = "audit-test-rate-limit-hmac-min-32-bytes!!!!"
VALID_PASSWORD = "audit-secure-passphrase-2027-valid!"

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


def _verify_chain_rows(rows: list[AuditEvent], expected_scope: str) -> None:
    assert len(rows) >= 1
    expected_prev = GENESIS_HASH
    for idx, row in enumerate(rows, start=1):
        assert row.chain_scope_key == expected_scope
        assert row.chain_position == idx
        assert row.prev_hash == expected_prev
        assert row.hash_version == HASH_VERSION
        recomputed = compute_entry_hash(
            hash_version=row.hash_version,
            chain_scope_key=row.chain_scope_key,
            chain_position=row.chain_position,
            prev_hash=row.prev_hash,
            event_id=row.event_id,
            actor_user_id=row.actor_user_id,
            workspace_id=row.workspace_id,
            timestamp=row.timestamp,
            action_type=row.action_type,
            resource_type=row.resource_type,
            resource_id=row.resource_id,
            status=row.status,
            trace_id=row.trace_id,
            metadata=dict(row.event_metadata),
        )
        assert row.entry_hash == recomputed
        expected_prev = row.entry_hash


@pytest.fixture(scope="module")
def migrated_audit_db() -> str:
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)
        command.upgrade(cfg, "0005_enforce_workspace_owner_fk")
        command.upgrade(cfg, "0006_create_audit_events")
        command.downgrade(cfg, "0005_enforce_workspace_owner_fk")
        command.upgrade(cfg, "head")
        return TEST_DATABASE_URL
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


async def _clear_rate_limits() -> None:
    assert TEST_REDIS_URL is not None
    async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
        keys = [k async for k in rc.scan_iter("ada:rl:auth:*")]
        if keys:
            await rc.delete(*keys)


def test_audit_schema_indexes_triggers_and_restricted_role(migrated_audit_db: str) -> None:
    """Verify migration 0006 catalog, append-only triggers, and ada_audit_writer role."""

    async def scenario() -> None:
        mgr = DatabaseManager.from_settings(_settings())
        try:
            async with mgr.engine.connect() as conn:
                rev = await conn.run_sync(
                    lambda c: MigrationContext.configure(c).get_current_revision()
                )
                assert rev == "0011_dataset_ingestion_pipeline"

                indexes = set(
                    (
                        await conn.execute(
                            text(
                                "SELECT indexname FROM pg_indexes "
                                "WHERE schemaname = 'public' AND tablename = 'audit_events'"
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert {
                    "ix_audit_events_workspace_timestamp",
                    "ix_audit_events_action_status",
                    "ix_audit_events_trace_id",
                    "uq_audit_events_scope_position",
                }.issubset(indexes)

                # Deliberately zero foreign keys on audit_events.
                fk_count = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM pg_constraint "
                            "WHERE conrelid = 'public.audit_events'::regclass "
                            "AND contype = 'f'"
                        )
                    )
                ).scalar_one()
                assert fk_count == 0

            # Provision restricted role from the canonical DBA SQL script.
            role_sql = ROLE_SQL_PATH.read_text(encoding="utf-8")
            async with mgr.engine.begin() as conn:
                await conn.execute(text(role_sql))

            ws_id = uuid4()
            svc = AuditService(AuditRepository())

            # Test INSERT & SELECT succeed under SET LOCAL ROLE ada_audit_writer.
            async with session_scope(mgr.session_factory) as s:
                await s.execute(text("SET LOCAL ROLE ada_audit_writer"))
                ev1 = await svc.record_event(
                    s,
                    AuditEventInput(
                        action_type=AuditAction.WORKSPACE_ACCESS_DENIED.value,
                        resource_type="workspace",
                        resource_id=str(ws_id),
                        status=AuditStatus.BLOCKED,
                        actor_user_id=uuid4(),
                        workspace_id=ws_id,
                        trace_id="role-test-trace",
                        metadata={"reason": "access_denied"},
                    ),
                )
                ev1_id = ev1.event_id
                selected = (
                    await s.execute(select(AuditEvent).where(AuditEvent.event_id == ev1_id))
                ).scalar_one()
                assert selected.chain_position == 1
                await s.commit()

            # Under ada_audit_writer: UPDATE, DELETE, TRUNCATE MUST all fail.
            for stmt in (
                text("UPDATE public.audit_events SET status = 'failed' WHERE event_id = :id"),
                text("DELETE FROM public.audit_events WHERE event_id = :id"),
            ):
                with pytest.raises((ProgrammingError, IntegrityError)):
                    async with mgr.engine.begin() as conn:
                        await conn.execute(text("SET LOCAL ROLE ada_audit_writer"))
                        await conn.execute(stmt, {"id": ev1_id})

            with pytest.raises((ProgrammingError, IntegrityError)):
                async with mgr.engine.begin() as conn:
                    await conn.execute(text("SET LOCAL ROLE ada_audit_writer"))
                    await conn.execute(text("TRUNCATE TABLE public.audit_events"))

            # Even as table owner, database triggers reject UPDATE, DELETE, TRUNCATE.
            with pytest.raises(IntegrityError, match="append-only"):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.audit_events SET status = 'failed' WHERE event_id = :id"
                        ),
                        {"id": ev1_id},
                    )
            with pytest.raises(IntegrityError, match="append-only"):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("DELETE FROM public.audit_events WHERE event_id = :id"),
                        {"id": ev1_id},
                    )
            with pytest.raises(IntegrityError, match="append-only"):
                async with mgr.engine.begin() as conn:
                    await conn.execute(text("TRUNCATE TABLE public.audit_events"))
        finally:
            await mgr.dispose()

    _run(scenario())


def test_workspace_hash_chain_concurrency_and_isolation(migrated_audit_db: str) -> None:
    """Verify sequential hash chaining, scope isolation, and zero forks under concurrency."""

    async def scenario() -> None:
        mgr = DatabaseManager.from_settings(_settings())
        svc = AuditService(AuditRepository())
        ws_a = uuid4()
        ws_b = uuid4()
        try:

            async def append_one(ws_id: UUID, idx: int) -> None:
                async with session_scope(mgr.session_factory) as s:
                    await svc.record_event(
                        s,
                        AuditEventInput(
                            action_type=AuditAction.WORKSPACE_ACCESS_DENIED.value,
                            resource_type="workspace",
                            resource_id=str(ws_id),
                            status=AuditStatus.BLOCKED,
                            actor_user_id=uuid4(),
                            workspace_id=ws_id,
                            trace_id=f"conc-{idx}",
                            metadata={"reason": "access_denied", "seq_hint": idx},
                        ),
                    )
                    await s.commit()

            # Concurrent writes into ws_a and isolated writes into ws_b.
            await asyncio.gather(
                *(append_one(ws_a, i) for i in range(12)),
                *(append_one(ws_b, i) for i in range(3)),
            )

            async with session_scope(mgr.session_factory) as s:
                rows_a = list(
                    (
                        await s.execute(
                            select(AuditEvent)
                            .where(AuditEvent.chain_scope_key == derive_chain_scope_key(ws_a))
                            .order_by(AuditEvent.chain_position.asc())
                        )
                    )
                    .scalars()
                    .all()
                )
                rows_b = list(
                    (
                        await s.execute(
                            select(AuditEvent)
                            .where(AuditEvent.chain_scope_key == derive_chain_scope_key(ws_b))
                            .order_by(AuditEvent.chain_position.asc())
                        )
                    )
                    .scalars()
                    .all()
                )
                assert len(rows_a) == 12
                assert len(rows_b) == 3
                _verify_chain_rows(rows_a, derive_chain_scope_key(ws_a))
                _verify_chain_rows(rows_b, derive_chain_scope_key(ws_b))
                assert rows_a[0].prev_hash == GENESIS_HASH
                assert rows_b[0].prev_hash == GENESIS_HASH

            # DB CHECK constraint rejects mismatched chain_scope_key vs workspace_id.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.audit_events "
                            "(event_id, workspace_id, action_type, resource_type, status, "
                            "metadata, chain_scope_key, chain_position, prev_hash, entry_hash, "
                            "hash_version) "
                            "VALUES (:id, :ws, 'workspace.access.denied', 'workspace', 'blocked', "
                            "'{}'::jsonb, 'global', 999999, :ph, :eh, 'sha256-v1')"
                        ),
                        {
                            "id": uuid4(),
                            "ws": ws_a,
                            "ph": GENESIS_HASH,
                            "eh": "a" * 64,
                        },
                    )
        finally:
            await mgr.dispose()

    _run(scenario())


def test_auth_and_workspace_audit_events_and_privacy(migrated_audit_db: str) -> None:
    """Verify end-to-end audit integration, trace IDs, secret exclusion, and survival on delete."""

    async def scenario() -> None:
        await _clear_rate_limits()
        app = create_app(_settings(AUTH_LOGIN_RATE_LIMIT_PER_IP=5))
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            email = f"audit_{uuid4().hex[:8]}@example.com"
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # 1. Registration -> allowed
                    t_reg = f"trace-reg-{uuid4().hex[:8]}"
                    r_reg = await client.post(
                        "/api/v1/auth/register",
                        json={"email": email, "password": VALID_PASSWORD, "locale": "en"},
                        headers={"X-Request-Id": t_reg},
                    )
                    assert r_reg.status_code == 201
                    assert r_reg.json()["meta"]["trace_id"] == t_reg
                    user_id = UUID(r_reg.json()["data"]["id"])

                    # 2. Failed login -> failed (no email, no password in audit!)
                    t_fail = f"trace-fail-{uuid4().hex[:8]}"
                    r_fail = await client.post(
                        "/api/v1/auth/login",
                        json={"email": email, "password": "wrong-password-123456!"},
                        headers={"X-Request-Id": t_fail},
                    )
                    assert r_fail.status_code == 401
                    assert r_fail.json()["meta"]["trace_id"] == t_fail

                    # 3. Successful login -> allowed
                    t_login = f"trace-login-{uuid4().hex[:8]}"
                    r_login = await client.post(
                        "/api/v1/auth/login",
                        json={"email": email, "password": VALID_PASSWORD},
                        headers={"X-Request-Id": t_login},
                    )
                    assert r_login.status_code == 200
                    assert r_login.json()["meta"]["trace_id"] == t_login
                    access_token = r_login.json()["data"]["access_token"]
                    rt1 = r_login.cookies["ada_refresh_token"]
                    csrf1 = r_login.cookies["ada_csrf_token"]

                    # 4. Refresh rotation -> allowed
                    t_ref = f"trace-ref-{uuid4().hex[:8]}"
                    r_ref = await client.post(
                        "/api/v1/auth/refresh",
                        headers={
                            "Cookie": f"ada_refresh_token={rt1}; ada_csrf_token={csrf1}",
                            "X-CSRF-Token": csrf1,
                            "Origin": "http://localhost:3000",
                            "X-Request-Id": t_ref,
                        },
                    )
                    assert r_ref.status_code == 200
                    assert r_ref.json()["meta"]["trace_id"] == t_ref
                    rt2 = r_ref.cookies["ada_refresh_token"]
                    csrf2 = r_ref.cookies["ada_csrf_token"]

                    # 5. Replay old RT1 -> blocked (committed!)
                    t_replay = f"trace-replay-{uuid4().hex[:8]}"
                    r_replay = await client.post(
                        "/api/v1/auth/refresh",
                        headers={
                            "Cookie": f"ada_refresh_token={rt1}; ada_csrf_token={csrf1}",
                            "X-CSRF-Token": csrf1,
                            "Origin": "http://localhost:3000",
                            "X-Request-Id": t_replay,
                        },
                    )
                    assert r_replay.status_code == 401
                    assert r_replay.json()["meta"]["trace_id"] == t_replay

                    # 6. Fresh login + logout -> allowed
                    r_login2 = await client.post(
                        "/api/v1/auth/login",
                        json={"email": email, "password": VALID_PASSWORD},
                    )
                    assert r_login2.status_code == 200
                    rt3 = r_login2.cookies["ada_refresh_token"]
                    csrf3 = r_login2.cookies["ada_csrf_token"]
                    t_logout = f"trace-logout-{uuid4().hex[:8]}"
                    r_logout = await client.post(
                        "/api/v1/auth/logout",
                        headers={
                            "Cookie": f"ada_refresh_token={rt3}; ada_csrf_token={csrf3}",
                            "X-CSRF-Token": csrf3,
                            "Origin": "http://localhost:3000",
                            "X-Request-Id": t_logout,
                        },
                    )
                    assert r_logout.status_code == 200
                    assert r_logout.json()["data"]["revoked"] is True
                    assert r_logout.json()["meta"]["trace_id"] == t_logout

                    # 7. Rate limit exceeded -> blocked
                    t_rl = f"trace-rl-{uuid4().hex[:8]}"
                    statuses = []
                    for _ in range(5):
                        rr = await client.post(
                            "/api/v1/auth/login",
                            json={"email": email, "password": "wrong-password-123456!"},
                            headers={"X-Request-Id": t_rl},
                        )
                        statuses.append(rr.status_code)
                    assert 429 in statuses

                    # 8. Workspace access denied -> blocked
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE public.workspace_memberships SET status = 'inactive' "
                                "WHERE user_id = :u"
                            ),
                            {"u": user_id},
                        )
                    t_ws = f"trace-ws-{uuid4().hex[:8]}"
                    r_ws = await client.get(
                        "/api/v1/workspaces/current",
                        headers={
                            "Authorization": f"Bearer {access_token}",
                            "X-Request-Id": t_ws,
                        },
                    )
                    assert r_ws.status_code == 403
                    assert r_ws.json()["meta"]["trace_id"] == t_ws

                    # Verify every expected audit event and trace ID inside the session.
                    async with session_scope(mgr.session_factory) as s:
                        by_trace: dict[str, list[AuditEvent]] = {}
                        for tr in (
                            t_reg,
                            t_fail,
                            t_login,
                            t_ref,
                            t_replay,
                            t_logout,
                            t_rl,
                            t_ws,
                        ):
                            found = list(
                                (
                                    await s.execute(
                                        select(AuditEvent).where(AuditEvent.trace_id == tr)
                                    )
                                )
                                .scalars()
                                .all()
                            )
                            by_trace[tr] = found

                        assert by_trace[t_reg][0].action_type == "auth.registration.succeeded"
                        assert by_trace[t_reg][0].status == "allowed"
                        assert by_trace[t_reg][0].chain_scope_key == GLOBAL_CHAIN_SCOPE_KEY

                        assert by_trace[t_fail][0].action_type == "auth.login.failed"
                        assert by_trace[t_fail][0].status == "failed"

                        assert by_trace[t_login][0].action_type == "auth.login.succeeded"
                        assert by_trace[t_login][0].status == "allowed"

                        assert by_trace[t_ref][0].action_type == "auth.refresh.succeeded"
                        assert by_trace[t_ref][0].status == "allowed"

                        assert by_trace[t_replay][0].action_type == "auth.refresh.replay_detected"
                        assert by_trace[t_replay][0].status == "blocked"

                        assert by_trace[t_logout][0].action_type == "auth.logout.succeeded"
                        assert by_trace[t_logout][0].status == "allowed"

                        assert any(
                            e.action_type == "auth.rate_limit.exceeded" and e.status == "blocked"
                            for e in by_trace[t_rl]
                        )
                        assert by_trace[t_ws][0].action_type == "workspace.access.denied"
                        assert by_trace[t_ws][0].status == "blocked"
                        assert by_trace[t_ws][0].workspace_id is not None

                        # Verify zero secrets / PII leaked into any created audit row.
                        forbidden_values = (
                            email,
                            VALID_PASSWORD,
                            "wrong-password-123456!",
                            access_token,
                            rt1,
                            rt2,
                            rt3,
                            csrf1,
                            csrf2,
                            csrf3,
                        )
                        for events in by_trace.values():
                            for ev in events:
                                serialized = str(
                                    {
                                        "action": ev.action_type,
                                        "resource_id": ev.resource_id,
                                        "metadata": ev.event_metadata,
                                    }
                                )
                                for secret in forbidden_values:
                                    assert secret not in serialized

                        # Verify entire global hash chain integrity end-to-end.
                        global_rows = list(
                            (
                                await s.execute(
                                    select(AuditEvent)
                                    .where(AuditEvent.chain_scope_key == GLOBAL_CHAIN_SCOPE_KEY)
                                    .order_by(AuditEvent.chain_position.asc())
                                )
                            )
                            .scalars()
                            .all()
                        )
                        _verify_chain_rows(global_rows, GLOBAL_CHAIN_SCOPE_KEY)

                    # Deleting user + workspace MUST preserve historical audit events!
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text("DELETE FROM public.users WHERE id = :u"), {"u": user_id}
                        )
                    async with session_scope(mgr.session_factory) as s:
                        kept = (
                            (
                                await s.execute(
                                    select(AuditEvent).where(AuditEvent.actor_user_id == user_id)
                                )
                            )
                            .scalars()
                            .all()
                        )
                        assert len(kept) >= 6
            finally:
                await _clear_rate_limits()

    _run(scenario())


def test_audit_failure_rolls_back_registration_and_login(migrated_audit_db: str) -> None:
    """Verify required audit failures roll back sensitive auth transactions cleanly."""

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings()
        mgr = DatabaseManager.from_settings(settings)
        email = f"rollback_audit_{uuid4().hex[:8]}@example.com"
        try:
            failing_audit = AsyncMock()
            failing_audit.record_event = AsyncMock(
                side_effect=AuditWriteError("Unable to record required audit event.")
            )
            svc_fail = AuthService(
                settings=settings,
                user_repo=UserRepository(),
                refresh_repo=RefreshTokenRepository(),
                password_hasher=Argon2idPasswordHasher.from_settings(settings),
                token_service=JWTService.from_settings(settings),
                rate_limiter=RedisRateLimiter(
                    None, hmac_key=TEST_HMAC_KEY.encode("utf-8"), fail_closed=False
                ),
                workspace_provisioner=WorkspaceProvisioningService(WorkspaceRepository()),
                audit_recorder=failing_audit,
            )

            async with session_scope(mgr.session_factory) as s:
                ws_before = len((await s.execute(select(Workspace))).scalars().all())
                mem_before = len((await s.execute(select(WorkspaceMembership))).scalars().all())

            with pytest.raises(AuditWriteError):
                async with session_scope(mgr.session_factory) as s:
                    await svc_fail.register(
                        s,
                        raw_email=email,
                        raw_password=VALID_PASSWORD,
                        locale="en",
                        client_ip="127.0.0.1",
                    )

            async with session_scope(mgr.session_factory) as s:
                user = (
                    await s.execute(select(User).where(User.email_normalized == email))
                ).scalar_one_or_none()
                assert user is None
                assert len((await s.execute(select(Workspace))).scalars().all()) == ws_before
                assert (
                    len((await s.execute(select(WorkspaceMembership))).scalars().all())
                    == mem_before
                )

            # Successful registration with real audit, then login with failing audit:
            # refresh_token_families and refresh_tokens MUST NOT commit.
            svc_real = AuthService(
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
                created_user = await svc_real.register(
                    s,
                    raw_email=email,
                    raw_password=VALID_PASSWORD,
                    locale="en",
                    client_ip="127.0.0.1",
                )
            with pytest.raises(AuditWriteError):
                async with session_scope(mgr.session_factory) as s:
                    await svc_fail.login(
                        s,
                        raw_email=email,
                        raw_password=VALID_PASSWORD,
                        client_ip="127.0.0.1",
                    )
            async with mgr.engine.connect() as conn:
                fam_cnt = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM public.refresh_token_families WHERE user_id = :u"
                        ),
                        {"u": created_user.id},
                    )
                ).scalar_one()
                assert fam_cnt == 0
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM public.users WHERE id = :u"), {"u": created_user.id}
                )

            # Exception messages containing secrets MUST NOT leak through AuditWriteError.
            from sqlalchemy.exc import OperationalError

            bad_repo = AuditRepository()
            bad_repo.insert_event = AsyncMock(  # type: ignore[method-assign]
                side_effect=OperationalError(
                    "INSERT", {}, Exception("SUPER_SECRET_DB_PASSWORD_XYZ")
                )
            )
            bad_audit_svc = AuditService(bad_repo)
            with pytest.raises(AuditWriteError) as err_info:
                async with session_scope(mgr.session_factory) as s:
                    await bad_audit_svc.record_event(
                        s,
                        AuditEventInput(
                            action_type=AuditAction.AUTH_LOGIN_FAILED.value,
                            resource_type="auth_attempt",
                            status=AuditStatus.FAILED,
                            metadata={"reason": "invalid_credentials"},
                        ),
                    )
            assert "SUPER_SECRET_DB_PASSWORD_XYZ" not in str(err_info.value)
        finally:
            await _clear_rate_limits()
            await mgr.dispose()

    _run(scenario())


def test_runtime_role_inherits_audit_privileges_and_denies_set_role(
    migrated_audit_db: str,
) -> None:
    """Verify non-owner runtime login inherits SELECT/INSERT with SET FALSE (TASK 1.10.1)."""
    assert TEST_DATABASE_URL is not None
    runtime_role = "ada_t1101_runtime"
    runtime_password = secrets.token_hex(24)
    base_url = make_url(TEST_DATABASE_URL)
    db_name = base_url.database
    assert db_name is not None
    runtime_url = base_url.set(username=runtime_role, password=runtime_password).render_as_string(
        hide_password=False
    )

    async def scenario() -> None:
        admin_mgr = DatabaseManager.from_settings(_settings())
        runtime_mgr: DatabaseManager | None = None
        try:
            role_sql = ROLE_SQL_PATH.read_text(encoding="utf-8")
            async with admin_mgr.engine.begin() as conn:
                await conn.execute(text(role_sql))
                await conn.execute(text(f"DROP ROLE IF EXISTS {runtime_role}"))
                await conn.execute(
                    text(
                        f"CREATE ROLE {runtime_role} LOGIN PASSWORD '{runtime_password}' "
                        "NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT"
                    )
                )
                await conn.execute(
                    text(f"GRANT ada_audit_writer TO {runtime_role} WITH INHERIT TRUE, SET FALSE")
                )
                await conn.execute(text(f'GRANT CONNECT ON DATABASE "{db_name}" TO {runtime_role}'))

            # Connect via a genuine separate non-owner runtime login connection.
            runtime_mgr = DatabaseManager.from_settings(_settings(DATABASE_URL=runtime_url))
            ws_id = uuid4()
            svc = AuditService(AuditRepository())

            # 1-3. Verify pg_roles flags and pg_auth_members options from catalog.
            async with runtime_mgr.engine.connect() as conn:
                role_flags = (
                    (
                        await conn.execute(
                            text(
                                "SELECT rolsuper, rolcreatedb, rolcreaterole, rolinherit "
                                "FROM pg_roles WHERE rolname = :r"
                            ),
                            {"r": runtime_role},
                        )
                    )
                    .mappings()
                    .one()
                )
                assert role_flags["rolsuper"] is False
                assert role_flags["rolcreatedb"] is False
                assert role_flags["rolcreaterole"] is False
                assert role_flags["rolinherit"] is False

                membership = (
                    (
                        await conn.execute(
                            text(
                                "SELECT m.inherit_option, m.set_option "
                                "FROM pg_auth_members m "
                                "JOIN pg_roles gr ON gr.oid = m.roleid "
                                "JOIN pg_roles mr ON mr.oid = m.member "
                                "WHERE gr.rolname = 'ada_audit_writer' "
                                "AND mr.rolname = :r"
                            ),
                            {"r": runtime_role},
                        )
                    )
                    .mappings()
                    .one()
                )
                assert membership["inherit_option"] is True
                assert membership["set_option"] is False

                # Confirm runtime role is NOT the table owner.
                owner = (
                    await conn.execute(
                        text(
                            "SELECT pg_get_userbyid(relowner) FROM pg_class "
                            "WHERE oid = 'public.audit_events'::regclass"
                        )
                    )
                ).scalar_one()
                assert owner != runtime_role

            # 4-5. INSERT and SELECT succeed via inherited privileges (NO SET ROLE).
            async with session_scope(runtime_mgr.session_factory) as s:
                ev = await svc.record_event(
                    s,
                    AuditEventInput(
                        action_type=AuditAction.WORKSPACE_ACCESS_DENIED.value,
                        resource_type="workspace",
                        resource_id=str(ws_id),
                        status=AuditStatus.BLOCKED,
                        actor_user_id=uuid4(),
                        workspace_id=ws_id,
                        trace_id="runtime-inherit-trace",
                        metadata={"reason": "access_denied", "score": 0.75},
                    ),
                )
                ev_id = ev.event_id
                fetched = (
                    await s.execute(select(AuditEvent).where(AuditEvent.event_id == ev_id))
                ).scalar_one()
                assert fetched.chain_position == 1
                assert fetched.event_metadata["score"] == 0.75
                await s.commit()

            # 6-8. UPDATE, DELETE, TRUNCATE MUST all be rejected.
            for stmt, params in (
                (
                    text("UPDATE public.audit_events SET status = 'failed' WHERE event_id = :id"),
                    {"id": ev_id},
                ),
                (
                    text("DELETE FROM public.audit_events WHERE event_id = :id"),
                    {"id": ev_id},
                ),
                (text("TRUNCATE TABLE public.audit_events"), {}),
            ):
                with pytest.raises((ProgrammingError, IntegrityError)):
                    async with runtime_mgr.engine.begin() as conn:
                        await conn.execute(stmt, params)

            # 9. SET ROLE ada_audit_writer MUST be rejected (SET FALSE).
            with pytest.raises(ProgrammingError, match="permission denied"):
                async with runtime_mgr.engine.begin() as conn:
                    await conn.execute(text("SET ROLE ada_audit_writer"))
        finally:
            if runtime_mgr is not None:
                await runtime_mgr.dispose()
            try:
                async with admin_mgr.engine.begin() as conn:
                    await conn.execute(
                        text(f'REVOKE CONNECT ON DATABASE "{db_name}" FROM {runtime_role}')
                    )
                    await conn.execute(text(f"REVOKE ada_audit_writer FROM {runtime_role}"))
                    await conn.execute(text(f"DROP ROLE IF EXISTS {runtime_role}"))
            finally:
                await admin_mgr.dispose()

    _run(scenario())
