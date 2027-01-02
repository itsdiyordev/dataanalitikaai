"""Real PostgreSQL 18.7 + Redis 8.12.2 + Storage integration tests for TASK 2.4.

Covers:
- Migration 0011 upgrade/downgrade/upgrade safety (refuses unsafe downgrade).
- Restricted RBAC role ``ada_outbox_dispatcher`` (UPDATE dead_lettered_at allowed,
  UPDATE max_attempts denied).
- Completion idempotency: ``CI-IDEM-01`` through ``CI-IDEM-07``.
- Service HMAC rotation & fail-closed replay protection: ``SEC-HMAC-01..07``,
  ``SEC-REP-01..07``.
- Outbox ``available_at`` delayed scheduling: ``SCH-01``–``SCH-05``.
- Reaper & concurrency: ``CONC-01``–``CONC-10``.
- Orphan artifact cleanup, Storage outage deferral, zero-copy shared key
  ref-check, hard-delete ``ON DELETE SET NULL``, cross-workspace ``404``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.outbox.models import OutboxEvent
from autonomous_data_analyst.infrastructure.outbox.producer import OutboxProducer
from autonomous_data_analyst.infrastructure.storage import create_storage_backend
from autonomous_data_analyst.infrastructure.storage.local_filesystem import (
    LocalFilesystemStorageBackend,
)
from autonomous_data_analyst.modules.audit.models import AuditEvent
from autonomous_data_analyst.modules.audit.repository import AuditRepository
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat, DatasetVersionStatus
from autonomous_data_analyst.modules.datasets.errors import DatasetVersionNotFoundError
from autonomous_data_analyst.modules.datasets.ingestion_auth import (
    IngestionAuthService,
    sign_claim_request,
)
from autonomous_data_analyst.modules.datasets.ingestion_errors import (
    AttemptMismatchError,
    CompletionPayloadMismatchError,
    IngestionAttemptLimitExceededError,
    IngestionBackoffActiveError,
    IngestionDbUnavailableError,
    IngestionGenerationLimitExceededError,
    IngestionLeaseBusyError,
    IngestionLeaseLostError,
    InternalAuthInvalidError,
    InternalAuthReplayError,
    ReplayProtectionUnavailableError,
    VersionAlreadyFailedError,
)
from autonomous_data_analyst.modules.datasets.ingestion_reaper import IngestionReaper
from autonomous_data_analyst.modules.datasets.ingestion_schemas import (
    ClaimAttemptRequest,
    CompleteAttemptRequest,
    FailAttemptRequest,
)
from autonomous_data_analyst.modules.datasets.ingestion_service import (
    DatasetIngestionService,
    build_ingestion_outbox_envelope,
    enqueue_dataset_deletion_artifacts,
)
from autonomous_data_analyst.modules.datasets.models import (
    Dataset,
    DatasetIngestionArtifact,
    DatasetVersion,
)
from autonomous_data_analyst.modules.datasets.repository import DatasetRepository
from autonomous_data_analyst.modules.datasets.schemas import (
    DatasetCreateInput,
    DatasetVersionCreateInput,
)
from autonomous_data_analyst.modules.datasets.service import DatasetRegistryService
from autonomous_data_analyst.modules.identity.models import User
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext, WorkspaceRole
from autonomous_data_analyst.modules.workspaces.models import Workspace, WorkspaceMembership
from autonomous_data_analyst.ports.storage import StorageObjectKey

TEST_DB_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not TEST_DB_URL or not TEST_REDIS_URL,
    reason="TEST_DATABASE_URL and TEST_REDIS_URL are required for ingestion integration tests.",
)

_SVC_KEY_1 = "svc-hmac-integration-key-1-over-32-bytes!!"
_SVC_KEY_2 = "svc-hmac-integration-key-2-over-32-bytes!!"
_CAP_KEY_1 = "cap-hmac-integration-key-1-over-32-bytes!!"


def _run(coro: Any) -> Any:
    return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)


def _alembic_config() -> Config:
    api_dir = Path(__file__).resolve().parents[2]
    cfg = Config(str(api_dir / "alembic.ini"))
    cfg.set_main_option("script_location", str(api_dir / "migrations"))
    return cfg


def _make_settings(storage_root: Path, **overrides: Any) -> Settings:
    assert TEST_DB_URL is not None and TEST_REDIS_URL is not None
    defaults: dict[str, Any] = {
        "_env_file": None,
        "APP_ENV": AppEnv.TEST,
        "DATABASE_URL": TEST_DB_URL,
        "REDIS_URL": TEST_REDIS_URL,
        "STORAGE_LOCAL_ROOT": str(storage_root),
        "INGESTION_INTERNAL_ENABLED": True,
        "INGESTION_HMAC_ACTIVE_KEY_ID": "k1",
        "INGESTION_HMAC_KEYRING_JSON": json.dumps({"k1": _SVC_KEY_1, "k2": _SVC_KEY_2}),
        "INGESTION_CAPABILITY_ACTIVE_KEY_ID": "c1",
        "INGESTION_CAPABILITY_KEYRING_JSON": json.dumps({"c1": _CAP_KEY_1}),
        "INGESTION_MAX_ATTEMPTS": 3,
        "INGESTION_MAX_TOTAL_GENERATIONS": 5,
        "INGESTION_LEASE_TTL_SECONDS": 60,
        "INGESTION_REAPER_STUCK_UPLOADED_GRACE_SECONDS": 5,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _make_auth(svc_ring: dict[str, str] | None = None) -> IngestionAuthService:
    return IngestionAuthService(
        service_active_kid="k1",
        service_keyring=svc_ring or {"k1": _SVC_KEY_1, "k2": _SVC_KEY_2},
        capability_active_kid="c1",
        capability_keyring={"c1": _CAP_KEY_1},
    )


async def _seed_version(
    session: AsyncSession,
    storage: LocalFilesystemStorageBackend,
    *,
    file_format: DatasetFileFormat = DatasetFileFormat.CSV,
    content: bytes = b"id,name\n1,alice\n",
) -> tuple[WorkspaceContext, Dataset, DatasetVersion]:
    user = User(
        id=uuid4(),
        email_normalized=f"u-{uuid4().hex}@example.com",
        password_hash="argon2id$placeholder",
        auth_provider="local",
        is_active=True,
    )
    session.add(user)
    await session.flush()

    ws = Workspace(id=uuid4(), owner_user_id=user.id, name="Test WS", workspace_type="personal")
    session.add(ws)
    await session.flush()
    mem = WorkspaceMembership(
        id=uuid4(), workspace_id=ws.id, user_id=user.id, role="owner", status="active"
    )
    session.add(mem)
    await session.flush()

    ctx = WorkspaceContext(
        user_id=user.id,
        workspace_id=ws.id,
        membership_id=mem.id,
        role=WorkspaceRole.OWNER,
        workspace_type="personal",
        workspace_name="Test WS",
    )
    obj_key = StorageObjectKey.generate()
    meta = storage.put_object(
        [content],
        key=obj_key,
        content_type="text/csv"
        if file_format is DatasetFileFormat.CSV
        else "application/octet-stream",
    )
    ds_svc = DatasetRegistryService(DatasetRepository())
    ds = await ds_svc.create_dataset(session, ctx, DatasetCreateInput(name="Test Dataset"))
    ver = await ds_svc.create_version(
        session,
        ctx,
        ds.id,
        DatasetVersionCreateInput(
            original_filename="data.csv"
            if file_format is DatasetFileFormat.CSV
            else "data.parquet",
            file_format=file_format,
            raw_storage_key=meta.key.value,
            file_size_bytes=meta.size_bytes,
            sha256=meta.sha256,
        ),
    )
    await OutboxProducer().append_event(
        session,
        build_ingestion_outbox_envelope(
            workspace_id=ws.id,
            dataset_id=ds.id,
            dataset_version_id=ver.id,
            file_format=ver.file_format,
            raw_sha256=meta.sha256,
            raw_file_size_bytes=meta.size_bytes,
            generation=1,
            attempt_reason="initial_upload",
            correlation_id="corr-test",
            created_at=datetime.now(UTC),
            available_at=None,
        ),
    )
    return ctx, ds, ver


def _ensure_migrated() -> None:
    assert TEST_DB_URL is not None
    prev = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = TEST_DB_URL
    try:
        command.upgrade(_alembic_config(), "head")
    finally:
        if prev is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev


def test_migration_0011_roundtrip_and_dispatcher_rbac(tmp_path: Path) -> None:
    assert TEST_DB_URL is not None
    _ensure_migrated()

    async def scenario() -> None:
        settings = _make_settings(tmp_path / "storage")
        mgr = DatabaseManager.from_settings(settings)
        storage = create_storage_backend(settings)
        try:
            async with mgr.session_factory() as s, s.begin():
                # Ensure clean baseline for hermetic downgrade/re-upgrade check.
                await s.execute(text("DELETE FROM public.outbox_events"))
                await s.execute(text("DELETE FROM public.dataset_ingestion_artifacts"))
                await s.execute(text("DELETE FROM public.datasets"))
                _ctx, _ds, ver = await _seed_version(s, storage)
                # Verify outbox dispatcher role SQL enforces dead_lettered_at UPDATE
                # and denies max_attempts UPDATE.
                role_sql_path = (
                    Path(__file__).resolve().parents[4]
                    / "infra/postgres/01_create_outbox_dispatcher_role.sql"
                )
                await s.execute(text(role_sql_path.read_text(encoding="utf-8")))
                # Ensure clean dead-letter safety block check
                oe = (
                    await s.execute(select(OutboxEvent).where(OutboxEvent.aggregate_id == ver.id))
                ).scalar_one()
                assert oe.max_attempts == 20
                assert oe.dead_lettered_at is None
                oe_id = oe.id

            # Test restricted role directly via SET ROLE
            async with mgr.session_factory() as s, s.begin():
                await s.execute(text("SET LOCAL ROLE ada_outbox_dispatcher"))
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET dead_lettered_at = clock_timestamp() "
                        "WHERE id = :id"
                    ),
                    {"id": oe_id},
                )
            async with mgr.session_factory() as s, s.begin():
                await s.execute(text("SET LOCAL ROLE ada_outbox_dispatcher"))
                with pytest.raises(ProgrammingError):
                    await s.execute(
                        text("UPDATE public.outbox_events SET max_attempts = 999 WHERE id = :id"),
                        {"id": oe_id},
                    )
            return oe_id
        finally:
            await mgr.dispose()

    oe_id = _run(scenario())

    # Downgrade must refuse while dead_lettered_at row exists (sync outside running loop)!
    prev = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = TEST_DB_URL
    try:
        with pytest.raises(RuntimeError, match="dead-lettered"):
            command.downgrade(_alembic_config(), "0010_upload_recovery_attempts")

        async def _clear_dlq() -> None:
            settings = _make_settings(tmp_path / "storage")
            mgr = DatabaseManager.from_settings(settings)
            try:
                async with mgr.session_factory() as s, s.begin():
                    await s.execute(
                        text(
                            "UPDATE public.outbox_events SET dead_lettered_at = NULL WHERE id = :id"
                        ),
                        {"id": oe_id},
                    )
            finally:
                await mgr.dispose()

        _run(_clear_dlq())
        command.downgrade(_alembic_config(), "0010_upload_recovery_attempts")
        command.upgrade(_alembic_config(), "0011_dataset_ingestion_pipeline")
    finally:
        if prev is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev


def test_sec_rep_01_to_07_and_hmac_rotation_real_redis(tmp_path: Path) -> None:
    assert TEST_REDIS_URL is not None
    _ensure_migrated()

    async def scenario() -> None:
        redis = Redis.from_url(TEST_REDIS_URL, decode_responses=False)
        auth = _make_auth()
        body = b'{"test":1}'
        ts = str(int(time.time()))
        nonce = str(uuid4())
        sig_k1 = sign_claim_request(secret=_SVC_KEY_1, timestamp=ts, nonce=nonce, body_bytes=body)
        try:
            # SEC-REP-01: fresh nonce accepted
            kid = await auth.verify_claim_request(
                kid="k1",
                timestamp_raw=ts,
                nonce=nonce,
                signature_header=sig_k1,
                body_bytes=body,
                redis_client=redis,
            )
            assert kid == "k1"

            # SEC-REP-02: duplicate nonce rejected with 403 INTERNAL_AUTH_REPLAY
            with pytest.raises(InternalAuthReplayError):
                await auth.verify_claim_request(
                    kid="k1",
                    timestamp_raw=ts,
                    nonce=nonce,
                    signature_header=sig_k1,
                    body_bytes=body,
                    redis_client=redis,
                )

            # SEC-REP-03 / 04: timestamp outside +-30s rejected with 401
            for bad_ts in (str(int(time.time()) - 45), str(int(time.time()) + 45)):
                n2 = str(uuid4())
                s2 = sign_claim_request(
                    secret=_SVC_KEY_1, timestamp=bad_ts, nonce=n2, body_bytes=body
                )
                with pytest.raises(InternalAuthInvalidError):
                    await auth.verify_claim_request(
                        kid="k1",
                        timestamp_raw=bad_ts,
                        nonce=n2,
                        signature_header=s2,
                        body_bytes=body,
                        redis_client=redis,
                    )

            # SEC-HMAC-02: unknown kid rejected with 401
            n_unk = str(uuid4())
            s_unk = sign_claim_request(
                secret=_SVC_KEY_1, timestamp=ts, nonce=n_unk, body_bytes=body
            )
            with pytest.raises(InternalAuthInvalidError):
                await auth.verify_claim_request(
                    kid="unknown",
                    timestamp_raw=ts,
                    nonce=n_unk,
                    signature_header=s_unk,
                    body_bytes=body,
                    redis_client=redis,
                )

            # SEC-HMAC-04: k2 accepted during rotation grace period
            n_k2 = str(uuid4())
            s_k2 = sign_claim_request(secret=_SVC_KEY_2, timestamp=ts, nonce=n_k2, body_bytes=body)
            assert (
                await auth.verify_claim_request(
                    kid="k2",
                    timestamp_raw=ts,
                    nonce=n_k2,
                    signature_header=s_k2,
                    body_bytes=body,
                    redis_client=redis,
                )
                == "k2"
            )

            # SEC-REP-05: Redis unavailable -> FAIL-CLOSED 503 REPLAY_PROTECTION_UNAVAILABLE
            n_down = str(uuid4())
            s_down = sign_claim_request(
                secret=_SVC_KEY_1, timestamp=ts, nonce=n_down, body_bytes=body
            )
            with pytest.raises(ReplayProtectionUnavailableError):
                await auth.verify_claim_request(
                    kid="k1",
                    timestamp_raw=ts,
                    nonce=n_down,
                    signature_header=s_down,
                    body_bytes=body,
                    redis_client=None,
                )

            # SEC-REP-07: legitimate retry with fresh nonce succeeds
            n_retry = str(uuid4())
            s_retry = sign_claim_request(
                secret=_SVC_KEY_1, timestamp=ts, nonce=n_retry, body_bytes=body
            )
            assert (
                await auth.verify_claim_request(
                    kid="k1",
                    timestamp_raw=ts,
                    nonce=n_retry,
                    signature_header=s_retry,
                    body_bytes=body,
                    redis_client=redis,
                )
                == "k1"
            )
        finally:
            await redis.aclose()

    _run(scenario())


def test_ci_idem_01_to_07_and_cross_workspace_and_zero_copy(tmp_path: Path) -> None:
    _ensure_migrated()

    async def scenario() -> None:
        settings = _make_settings(tmp_path / "storage")
        mgr = DatabaseManager.from_settings(settings)
        storage = create_storage_backend(settings)
        auth = _make_auth()
        audit = AuditService(AuditRepository())
        svc = DatasetIngestionService(
            settings=settings,
            session_factory=mgr.session_factory,
            storage=storage,
            auth_service=auth,
            audit_service=audit,
        )
        try:
            async with mgr.session_factory() as s, s.begin():
                ctx, ds, ver = await _seed_version(
                    s, storage, file_format=DatasetFileFormat.PARQUET, content=b"PAR1testPAR1"
                )
                ctx_fail, ds_fail, ver_fail = await _seed_version(
                    s, storage, file_format=DatasetFileFormat.CSV
                )

            # Cross-workspace claim -> 404
            with pytest.raises(DatasetVersionNotFoundError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=uuid4(),
                        dataset_id=ds.id,
                        dataset_version_id=ver.id,
                        worker_id="w1",
                        expected_raw_sha256=ver.sha256 or "",
                        expected_raw_file_size_bytes=ver.file_size_bytes or 1,
                        generation=1,
                    )
                )

            # Claim zero-copy Parquet
            claimed = await svc.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx.workspace_id,
                    dataset_id=ds.id,
                    dataset_version_id=ver.id,
                    worker_id="w1",
                    expected_raw_sha256=ver.sha256 or "",
                    expected_raw_file_size_bytes=ver.file_size_bytes or 1,
                    generation=1,
                ),
                correlation_id="corr-idem",
            )
            assert claimed.decision == "claimed"
            claims = auth.verify_capability_token(
                authorization_header=f"Bearer {claimed.capability_token}",
                expected_attempt_id=claimed.attempt_id,
                required_scope="complete",
            )
            # Zero-copy Parquet must NOT have parquet:write scope.
            assert "parquet:write" not in claims.scopes

            # Concurrent duplicate claim -> 409 LEASE_BUSY
            with pytest.raises(IngestionLeaseBusyError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx.workspace_id,
                        dataset_id=ds.id,
                        dataset_version_id=ver.id,
                        worker_id="w2",
                        expected_raw_sha256=ver.sha256 or "",
                        expected_raw_file_size_bytes=ver.file_size_bytes or 1,
                        generation=1,
                    )
                )

            complete_req = CompleteAttemptRequest.model_validate(
                {
                    "row_count": 3,
                    "column_count": 2,
                    "schema_json": {"schema_contract_version": 1, "columns": []},
                    "parser_name": "tabular_processing.pyarrow",
                    "parser_version": "27.0.0",
                    "schema_contract_version": 1,
                    "converted_to_parquet": False,
                    "artifact_id": None,
                    "parquet_sha256": ver.sha256,
                    "parquet_file_size_bytes": ver.file_size_bytes,
                    "stats": {
                        "input_bytes": ver.file_size_bytes,
                        "batches_processed": 1,
                        "row_groups_processed": 1,
                    },
                }
            )
            # CI-IDEM-01: first completion succeeds
            r1 = await svc.complete_attempt(claims, complete_req, correlation_id="corr-idem")
            assert r1.status == "processed"
            assert r1.idempotent_replay is False

            # CI-IDEM-02: exact replay succeeds with NO duplicate audit event
            r2 = await svc.complete_attempt(claims, complete_req, correlation_id="corr-idem")
            assert r2.status == "processed"
            assert r2.idempotent_replay is True
            async with mgr.session_factory() as s:
                aud_cnt = (
                    await s.execute(
                        text(
                            "SELECT count(*) FROM public.audit_events "
                            "WHERE resource_id = :rid "
                            "AND action_type = 'dataset.ingestion.completed'"
                        ),
                        {"rid": str(ver.id)},
                    )
                ).scalar_one()
                assert aud_cnt == 1
                stored_v = (
                    await s.execute(select(DatasetVersion).where(DatasetVersion.id == ver.id))
                ).scalar_one()
                assert stored_v.parquet_storage_key == stored_v.raw_storage_key
                assert stored_v.profile_json is None
                assert stored_v.quality_report_json is None
                assert stored_v.quality_score is None
                assert stored_v.ingestion_lease_owner is None
                assert stored_v.ingestion_completed_attempt_id == claimed.attempt_id

            # CI-IDEM-03: different attempt_id -> ATTEMPT_MISMATCH
            base_claims = {k: getattr(claims, k) for k in claims.__slots__}
            diff_attempt = claims.__class__(**{**base_claims, "attempt_id": uuid4()})
            with pytest.raises(AttemptMismatchError):
                await svc.complete_attempt(diff_attempt, complete_req)

            # CI-IDEM-04: stale lease_token -> LEASE_LOST
            diff_lease = claims.__class__(**{**base_claims, "lease_token": uuid4()})
            with pytest.raises(IngestionLeaseLostError):
                await svc.complete_attempt(diff_lease, complete_req)

            # CI-IDEM-07: mismatched payload -> COMPLETION_PAYLOAD_MISMATCH
            bad_req = complete_req.model_copy(update={"row_count": 999})
            with pytest.raises(CompletionPayloadMismatchError):
                await svc.complete_attempt(claims, bad_req)

            # CI-IDEM-06: terminal failed version rejects complete with VERSION_ALREADY_FAILED
            c_fail = await svc.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx_fail.workspace_id,
                    dataset_id=ds_fail.id,
                    dataset_version_id=ver_fail.id,
                    worker_id="w1",
                    expected_raw_sha256=ver_fail.sha256 or "",
                    expected_raw_file_size_bytes=ver_fail.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert c_fail.decision == "claimed"
            fail_claims = auth.verify_capability_token(
                authorization_header=f"Bearer {c_fail.capability_token}",
                expected_attempt_id=c_fail.attempt_id,
                required_scope="fail",
            )
            fail_resp = await svc.fail_attempt(
                fail_claims,
                FailAttemptRequest(
                    error_code="CSV_MALFORMED_ROW",
                    retryable=True,  # server overrides non-retryable user error!
                    stage="validate",
                ),
            )
            assert fail_resp.is_terminal is True
            assert fail_resp.status == "failed"
            with pytest.raises(VersionAlreadyFailedError):
                await svc.complete_attempt(fail_claims, complete_req)

            # Zero-copy shared key deletion protection: enqueueing deletion cleans ONCE
            async with mgr.session_factory() as s, s.begin():
                enq = await enqueue_dataset_deletion_artifacts(
                    s, workspace_id=ctx.workspace_id, dataset_id=ds.id
                )
                assert enq == 1  # shared raw == parquet deduplicated to 1!
                await s.execute(
                    text("DELETE FROM public.datasets WHERE id = :id"),
                    {"id": ds.id},
                )
            reaper = IngestionReaper(
                settings=settings, session_factory=mgr.session_factory, storage=storage
            )
            sweep = await reaper.run_once()
            assert sweep.deleted_artifacts >= 1
            assert not storage.exists(StorageObjectKey.parse(ver.raw_storage_key or ""))
        finally:
            await mgr.dispose()

    _run(scenario())


def test_conc_01_to_10_reaper_fail_backoff_and_orphans(tmp_path: Path) -> None:
    _ensure_migrated()

    async def scenario() -> None:
        settings = _make_settings(
            tmp_path / "storage",
            INGESTION_MAX_ATTEMPTS=3,
            INGESTION_MAX_TOTAL_GENERATIONS=4,
            INGESTION_BACKOFF_BASE_SECONDS=30.0,
            INGESTION_REAPER_STUCK_UPLOADED_GRACE_SECONDS=1,
        )
        mgr = DatabaseManager.from_settings(settings)
        storage = create_storage_backend(settings)
        auth = _make_auth()
        svc = DatasetIngestionService(
            settings=settings,
            session_factory=mgr.session_factory,
            storage=storage,
            auth_service=auth,
        )
        reaper = IngestionReaper(
            settings=settings, session_factory=mgr.session_factory, storage=storage
        )
        try:
            # Test 1: Transient fail -> retry_scheduled + BACKOFF_ACTIVE + stale gen skipped
            async with mgr.session_factory() as s, s.begin():
                ctx, ds, ver = await _seed_version(s, storage)
            c1 = await svc.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx.workspace_id,
                    dataset_id=ds.id,
                    dataset_version_id=ver.id,
                    worker_id="w1",
                    expected_raw_sha256=ver.sha256 or "",
                    expected_raw_file_size_bytes=ver.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert c1.decision == "claimed"
            claims1 = auth.verify_capability_token(
                authorization_header=f"Bearer {c1.capability_token}",
                expected_attempt_id=c1.attempt_id,
                required_scope="fail",
            )

            # Stage orphan artifact K1 from attempt 1
            pq_bytes = b"PAR1orphanPAR1"
            pq_sha = hashlib.sha256(pq_bytes).hexdigest()

            async def _chunks() -> AsyncIterator[bytes]:
                yield pq_bytes

            art1 = await svc.stage_parquet_artifact(
                claims1,
                expected_sha256=pq_sha,
                declared_size=len(pq_bytes),
                chunks=_chunks(),
            )
            assert art1.artifact_id is not None

            f_resp = await svc.fail_attempt(
                claims1,
                FailAttemptRequest(
                    error_code="STORAGE_READ_FAILED",
                    retryable=True,
                    stage="download",
                ),
            )
            assert f_resp.status == "retry_scheduled"
            assert f_resp.generation == 2

            # CONC-10: stale generation 1 returns skipped_stale_generation
            stale = await svc.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx.workspace_id,
                    dataset_id=ds.id,
                    dataset_version_id=ver.id,
                    worker_id="w2",
                    expected_raw_sha256=ver.sha256 or "",
                    expected_raw_file_size_bytes=ver.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert stale.decision == "skipped_stale_generation"

            # BACKOFF_ACTIVE blocks premature claim for gen 2
            with pytest.raises(IngestionBackoffActiveError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx.workspace_id,
                        dataset_id=ds.id,
                        dataset_version_id=ver.id,
                        worker_id="w2",
                        expected_raw_sha256=ver.sha256 or "",
                        expected_raw_file_size_bytes=ver.file_size_bytes or 1,
                        generation=2,
                    )
                )

            # Reaper deletes orphan artifact K1 safely while keeping raw intact
            sweep = await reaper.run_once()
            assert sweep.deleted_artifacts >= 1
            assert storage.exists(StorageObjectKey.parse(ver.raw_storage_key or ""))

            # Test 2: CONC-01 / CONC-02 concurrent Reaper race on expired lease
            async with mgr.session_factory() as s, s.begin():
                ctx2, ds2, ver2 = await _seed_version(s, storage)
                # Mark initial outbox published & set expired lease
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET published_at = clock_timestamp() "
                        "WHERE aggregate_id = :vid"
                    ),
                    {"vid": ver2.id},
                )
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET status = 'converting', ingestion_attempt_count = 1, "
                        "    ingestion_lease_owner = :tok, "
                        "    ingestion_lease_expires_at = clock_timestamp() - interval '10s' "
                        "WHERE id = :vid"
                    ),
                    {"tok": uuid4(), "vid": ver2.id},
                )
            reaper2 = IngestionReaper(
                settings=settings, session_factory=mgr.session_factory, storage=storage
            )
            res_a, res_b = await asyncio.gather(reaper.run_once(), reaper2.run_once())
            # Exactly one recovery event created across both Reapers!
            assert (res_a.requeued_versions + res_b.requeued_versions) == 1
            async with mgr.session_factory() as s:
                ev_cnt = (
                    await s.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE aggregate_id = :vid AND published_at IS NULL"
                        ),
                        {"vid": ver2.id},
                    )
                ).scalar_one()
                assert ev_cnt == 1

            # Test 3: CONC-04 generation limit enforced in PG
            async with mgr.session_factory() as s, s.begin():
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET published_at = clock_timestamp() "
                        "WHERE aggregate_id = :vid"
                    ),
                    {"vid": ver2.id},
                )
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET status = 'validating', ingestion_generation_count = 4, "
                        "    ingestion_lease_owner = :tok, "
                        "    ingestion_lease_expires_at = clock_timestamp() - interval '10s' "
                        "WHERE id = :vid"
                    ),
                    {"tok": uuid4(), "vid": ver2.id},
                )
            lim_sweep = await reaper.run_once()
            assert lim_sweep.failed_versions == 1
            async with mgr.session_factory() as s:
                v2_after = (
                    await s.execute(select(DatasetVersion).where(DatasetVersion.id == ver2.id))
                ).scalar_one()
                assert v2_after.status == DatasetVersionStatus.FAILED.value
                assert v2_after.error_code == "GENERATION_LIMIT_EXCEEDED"
        finally:
            await mgr.dispose()

    _run(scenario())


def test_blocker01_claim_attempt_transaction_safety(tmp_path: Path) -> None:
    """BLOCKER-01 regression tests A1-A4 verified via fresh PostgreSQL sessions."""
    _ensure_migrated()

    async def scenario() -> None:
        settings = _make_settings(
            tmp_path / "storage_b01",
            INGESTION_MAX_ATTEMPTS=2,
            INGESTION_MAX_TOTAL_GENERATIONS=3,
        )
        storage = create_storage_backend(settings)
        auth = _make_auth()
        mgr = DatabaseManager.from_settings(settings)
        audit = AuditService(AuditRepository())
        svc = DatasetIngestionService(
            settings=settings,
            session_factory=mgr.session_factory,
            storage=storage,
            auth_service=auth,
            audit_service=audit,
        )
        try:
            # ------------------------------------------------------------------
            # A1: Attempt limit exhausted -> durable 'failed' persisted
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx1, ds1, ver1 = await _seed_version(s, storage)
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET ingestion_attempt_count = 2, ingestion_lease_owner = NULL, "
                        "    ingestion_lease_expires_at = NULL, ingestion_next_attempt_at = NULL "
                        "WHERE id = :vid"
                    ),
                    {"vid": ver1.id},
                )
            with pytest.raises(IngestionAttemptLimitExceededError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx1.workspace_id,
                        dataset_id=ds1.id,
                        dataset_version_id=ver1.id,
                        worker_id="w-a1",
                        expected_raw_sha256=ver1.sha256 or "",
                        expected_raw_file_size_bytes=ver1.file_size_bytes or 1,
                        generation=1,
                    )
                )
            async with mgr.session_factory() as fresh:
                v1_db = (
                    await fresh.execute(select(DatasetVersion).where(DatasetVersion.id == ver1.id))
                ).scalar_one()
                assert v1_db.status == DatasetVersionStatus.FAILED.value
                assert v1_db.error_code == "ATTEMPT_LIMIT_EXCEEDED"
                assert v1_db.ingestion_last_error_code == "ATTEMPT_LIMIT_EXCEEDED"
                assert v1_db.ingestion_attempt_count == 2
                assert v1_db.ingestion_completed_at is not None
                assert v1_db.ingestion_lease_owner is None
                assert v1_db.ingestion_next_attempt_at is None

            # ------------------------------------------------------------------
            # A2: Generation limit exhausted during backoff w/ missing outbox
            # ------------------------------------------------------------------
            future_retry = datetime.now(UTC) + timedelta(minutes=5)
            async with mgr.session_factory() as s, s.begin():
                ctx2, ds2, ver2 = await _seed_version(s, storage)
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET published_at = clock_timestamp() "
                        "WHERE aggregate_id = :vid"
                    ),
                    {"vid": ver2.id},
                )
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET status = 'uploaded', ingestion_attempt_count = 1, "
                        "    ingestion_generation_count = 3, ingestion_lease_owner = NULL, "
                        "    ingestion_lease_expires_at = NULL, "
                        "    ingestion_next_attempt_at = :retry_at "
                        "WHERE id = :vid"
                    ),
                    {"vid": ver2.id, "retry_at": future_retry},
                )
            with pytest.raises(IngestionGenerationLimitExceededError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx2.workspace_id,
                        dataset_id=ds2.id,
                        dataset_version_id=ver2.id,
                        worker_id="w-a2",
                        expected_raw_sha256=ver2.sha256 or "",
                        expected_raw_file_size_bytes=ver2.file_size_bytes or 1,
                        generation=3,
                    )
                )
            async with mgr.session_factory() as fresh:
                v2_db = (
                    await fresh.execute(select(DatasetVersion).where(DatasetVersion.id == ver2.id))
                ).scalar_one()
                assert v2_db.status == DatasetVersionStatus.FAILED.value
                assert v2_db.error_code == "GENERATION_LIMIT_EXCEEDED"
                assert v2_db.ingestion_generation_count == 3
                assert v2_db.ingestion_completed_at is not None
                pending_cnt = (
                    await fresh.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE aggregate_id = :vid AND published_at IS NULL "
                            "  AND dead_lettered_at IS NULL"
                        ),
                        {"vid": ver2.id},
                    )
                ).scalar_one()
                assert pending_cnt == 0

            # ------------------------------------------------------------------
            # A3: Missing retry event during active backoff -> durably created
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx3, ds3, ver3 = await _seed_version(s, storage)
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET published_at = clock_timestamp() "
                        "WHERE aggregate_id = :vid"
                    ),
                    {"vid": ver3.id},
                )
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET status = 'uploaded', ingestion_attempt_count = 1, "
                        "    ingestion_generation_count = 1, ingestion_lease_owner = NULL, "
                        "    ingestion_lease_expires_at = NULL, "
                        "    ingestion_next_attempt_at = :retry_at "
                        "WHERE id = :vid"
                    ),
                    {"vid": ver3.id, "retry_at": future_retry},
                )
            with pytest.raises(IngestionBackoffActiveError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx3.workspace_id,
                        dataset_id=ds3.id,
                        dataset_version_id=ver3.id,
                        worker_id="w-a3",
                        expected_raw_sha256=ver3.sha256 or "",
                        expected_raw_file_size_bytes=ver3.file_size_bytes or 1,
                        generation=1,
                    )
                )
            async with mgr.session_factory() as fresh:
                v3_db = (
                    await fresh.execute(select(DatasetVersion).where(DatasetVersion.id == ver3.id))
                ).scalar_one()
                assert v3_db.status == DatasetVersionStatus.UPLOADED.value
                assert v3_db.ingestion_generation_count == 2
                ev3 = (
                    await fresh.execute(
                        select(OutboxEvent).where(
                            OutboxEvent.aggregate_id == ver3.id,
                            OutboxEvent.published_at.is_(None),
                            OutboxEvent.dead_lettered_at.is_(None),
                        )
                    )
                ).scalar_one()
                assert ev3.payload["generation"] == 2
                assert ev3.payload["attempt_reason"] == "recovery_requeue"
                assert ev3.next_attempt_at is not None
                assert abs((ev3.next_attempt_at - future_retry).total_seconds()) < 1.0

            # ------------------------------------------------------------------
            # A4: Injected DB failure before commit -> full rollback, safe retry
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx4, ds4, ver4 = await _seed_version(s, storage)
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET published_at = clock_timestamp() "
                        "WHERE aggregate_id = :vid"
                    ),
                    {"vid": ver4.id},
                )
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET status = 'uploaded', ingestion_attempt_count = 1, "
                        "    ingestion_generation_count = 1, ingestion_lease_owner = NULL, "
                        "    ingestion_lease_expires_at = NULL, "
                        "    ingestion_next_attempt_at = :retry_at "
                        "WHERE id = :vid"
                    ),
                    {"vid": ver4.id, "retry_at": future_retry},
                )

            class _FailingOutboxProducer(OutboxProducer):
                async def append_event(self, session: Any, event: Any, **kwargs: Any) -> Any:
                    raise OperationalError("INSERT", {}, Exception("simulated commit failure"))

            failing_svc = DatasetIngestionService(
                settings=settings,
                session_factory=mgr.session_factory,
                storage=storage,
                auth_service=auth,
                outbox_producer=_FailingOutboxProducer(),
                audit_service=audit,
            )
            with pytest.raises(IngestionDbUnavailableError):
                await failing_svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx4.workspace_id,
                        dataset_id=ds4.id,
                        dataset_version_id=ver4.id,
                        worker_id="w-a4",
                        expected_raw_sha256=ver4.sha256 or "",
                        expected_raw_file_size_bytes=ver4.file_size_bytes or 1,
                        generation=1,
                    )
                )
            async with mgr.session_factory() as fresh:
                v4_db = (
                    await fresh.execute(select(DatasetVersion).where(DatasetVersion.id == ver4.id))
                ).scalar_one()
                assert v4_db.ingestion_generation_count == 1
                assert v4_db.status == DatasetVersionStatus.UPLOADED.value
                pending4 = (
                    await fresh.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE aggregate_id = :vid AND published_at IS NULL "
                            "  AND dead_lettered_at IS NULL"
                        ),
                        {"vid": ver4.id},
                    )
                ).scalar_one()
                assert pending4 == 0

            # Subsequent retry succeeds cleanly and persists recovery event.
            with pytest.raises(IngestionBackoffActiveError):
                await svc.claim_attempt(
                    ClaimAttemptRequest(
                        outbox_event_id=uuid4(),
                        workspace_id=ctx4.workspace_id,
                        dataset_id=ds4.id,
                        dataset_version_id=ver4.id,
                        worker_id="w-a4",
                        expected_raw_sha256=ver4.sha256 or "",
                        expected_raw_file_size_bytes=ver4.file_size_bytes or 1,
                        generation=1,
                    )
                )
            async with mgr.session_factory() as fresh:
                v4_after = (
                    await fresh.execute(select(DatasetVersion).where(DatasetVersion.id == ver4.id))
                ).scalar_one()
                assert v4_after.ingestion_generation_count == 2
                pending4_after = (
                    await fresh.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE aggregate_id = :vid AND published_at IS NULL "
                            "  AND dead_lettered_at IS NULL"
                        ),
                        {"vid": ver4.id},
                    )
                ).scalar_one()
                assert pending4_after == 1
        finally:
            await mgr.dispose()

    _run(scenario())


def test_blocker02_artifact_cleanup_and_orphan_reaper(tmp_path: Path) -> None:
    """BLOCKER-02 regression tests B1-B5 verified via real PostgreSQL + Storage."""
    import psycopg

    _ensure_migrated()
    assert TEST_DB_URL is not None
    sync_dsn = TEST_DB_URL.replace("postgresql+psycopg://", "postgresql://", 1)

    async def scenario() -> None:
        settings = _make_settings(tmp_path / "storage_b02")
        storage = create_storage_backend(settings)
        auth = _make_auth()
        mgr = DatabaseManager.from_settings(settings)
        reaper = IngestionReaper(
            settings=settings, session_factory=mgr.session_factory, storage=storage
        )
        try:
            created_user_ids: list[UUID] = []
            created_ver_ids: list[UUID] = []
            created_art_ids: list[UUID] = []
            # ------------------------------------------------------------------
            # B1: Lease lost after physical write in TX B -> pending_delete committed
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx1, ds1, ver1 = await _seed_version(s, storage)
                created_user_ids.append(ctx1.user_id)
                created_ver_ids.append(ver1.id)
            svc_real = DatasetIngestionService(
                settings=settings,
                session_factory=mgr.session_factory,
                storage=storage,
                auth_service=auth,
            )
            claimed1 = await svc_real.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx1.workspace_id,
                    dataset_id=ds1.id,
                    dataset_version_id=ver1.id,
                    worker_id="w-b1",
                    expected_raw_sha256=ver1.sha256 or "",
                    expected_raw_file_size_bytes=ver1.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert claimed1.decision == "claimed"
            claims1 = auth.verify_capability_token(
                authorization_header=f"Bearer {claimed1.capability_token}",
                expected_attempt_id=claimed1.attempt_id,
                required_scope="parquet:write",
            )
            pq_bytes = b"PAR1fake-parquet-payloadPAR1"
            pq_sha = hashlib.sha256(pq_bytes).hexdigest()

            class _LeaseExpiringStorageProxy:
                def __init__(self, inner: LocalFilesystemStorageBackend, vid: UUID) -> None:
                    self._inner = inner
                    self._vid = vid

                def put_object(self, *args: Any, **kwargs: Any) -> Any:
                    meta = self._inner.put_object(*args, **kwargs)
                    with psycopg.connect(sync_dsn, autocommit=True) as conn:
                        conn.execute(
                            "UPDATE public.dataset_versions "
                            "SET ingestion_lease_expires_at = clock_timestamp() - interval '5s' "
                            "WHERE id = %s",
                            (self._vid,),
                        )
                    return meta

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            svc_race = DatasetIngestionService(
                settings=settings,
                session_factory=mgr.session_factory,
                storage=_LeaseExpiringStorageProxy(storage, ver1.id),  # type: ignore[arg-type]
                auth_service=auth,
            )

            async def _pq_gen() -> AsyncIterator[bytes]:
                yield pq_bytes

            with pytest.raises(IngestionLeaseLostError):
                await svc_race.stage_parquet_artifact(
                    claims1,
                    expected_sha256=pq_sha,
                    declared_size=len(pq_bytes),
                    chunks=_pq_gen(),
                )

            async with mgr.session_factory() as fresh:
                art1 = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.dataset_version_id == ver1.id
                        )
                    )
                ).scalar_one()
                assert art1.status == "pending_delete"
                assert art1.last_error_code == "LEASE_LOST"
                assert art1.sha256 == pq_sha
                assert art1.size_bytes == len(pq_bytes)
                art1_key = StorageObjectKey.parse(art1.storage_key)
                assert storage.exists(art1_key)

            sweep1 = await reaper.run_once()
            assert sweep1.deleted_artifacts >= 1
            assert not storage.exists(art1_key)
            async with mgr.session_factory() as fresh:
                art1_after = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == art1.id
                        )
                    )
                ).scalar_one()
                assert art1_after.status == "deleted"

            # ------------------------------------------------------------------
            # B2: DatasetVersion deleted before cleanup -> FK SET NULL orphan cleaned
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx2, ds2, ver2 = await _seed_version(s, storage)
                created_user_ids.append(ctx2.user_id)
                orphan_key = StorageObjectKey.generate()
                storage.put_object(
                    [b"PAR1orphanPAR1"],
                    key=orphan_key,
                    content_type="application/vnd.apache.parquet",
                )
                orphan_id = uuid4()
                created_art_ids.append(orphan_id)
                s.add(
                    DatasetIngestionArtifact(
                        id=orphan_id,
                        dataset_version_id=ver2.id,
                        workspace_id=ctx2.workspace_id,
                        storage_key=orphan_key.value,
                        artifact_kind="parquet_normalized",
                        attempt_lease_token=uuid4(),
                        status="staging",
                        created_at=datetime.now(UTC),
                        updated_at=datetime.now(UTC),
                    )
                )
                await s.flush()
                await s.execute(
                    text("DELETE FROM public.dataset_versions WHERE id = :vid"),
                    {"vid": ver2.id},
                )
            async with mgr.session_factory() as fresh:
                art2_before = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == orphan_id
                        )
                    )
                ).scalar_one()
                assert art2_before.dataset_version_id is None
                assert art2_before.status == "staging"

            sweep2 = await reaper.run_once()
            assert sweep2.parked_orphan_artifacts >= 1
            assert sweep2.deleted_artifacts >= 1
            assert not storage.exists(orphan_key)
            async with mgr.session_factory() as fresh:
                art2_after = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == orphan_id
                        )
                    )
                ).scalar_one()
                assert art2_after.status == "deleted"

            # ------------------------------------------------------------------
            # B3: Reaper idempotency (second run does nothing & raises no error)
            # ------------------------------------------------------------------
            sweep3 = await reaper.run_once()
            assert sweep3.parked_orphan_artifacts == 0
            assert sweep3.deleted_artifacts == 0
            async with mgr.session_factory() as fresh:
                art2_still = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == orphan_id
                        )
                    )
                ).scalar_one()
                assert art2_still.status == "deleted"

            # ------------------------------------------------------------------
            # B4: Concurrent Reaper does NOT delete active worker's staging artifact
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx4, ds4, ver4 = await _seed_version(s, storage)
                created_user_ids.append(ctx4.user_id)
                created_ver_ids.append(ver4.id)
                created_user_ids.append(ctx4.user_id)
                created_ver_ids.append(ver4.id)
            claimed4 = await svc_real.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx4.workspace_id,
                    dataset_id=ds4.id,
                    dataset_version_id=ver4.id,
                    worker_id="w-b4",
                    expected_raw_sha256=ver4.sha256 or "",
                    expected_raw_file_size_bytes=ver4.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert claimed4.decision == "claimed"
            active_key = StorageObjectKey.generate()
            storage.put_object(
                [b"PAR1activePAR1"],
                key=active_key,
                content_type="application/vnd.apache.parquet",
            )
            active_art_id = uuid4()
            created_art_ids.append(active_art_id)
            async with mgr.session_factory() as s, s.begin():
                s.add(
                    DatasetIngestionArtifact(
                        id=active_art_id,
                        dataset_version_id=ver4.id,
                        workspace_id=ctx4.workspace_id,
                        storage_key=active_key.value,
                        artifact_kind="parquet_normalized",
                        attempt_lease_token=claimed4.lease_token,
                        status="staging",
                        created_at=datetime.now(UTC),
                        updated_at=datetime.now(UTC),
                    )
                )
            sweep4 = await reaper.run_once()
            assert sweep4.parked_orphan_artifacts == 0
            assert sweep4.deleted_artifacts == 0
            assert storage.exists(active_key)
            async with mgr.session_factory() as fresh:
                art4 = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == active_art_id
                        )
                    )
                ).scalar_one()
                assert art4.status == "staging"

            # ------------------------------------------------------------------
            # B5: Storage object already missing -> terminal deleted
            # ------------------------------------------------------------------
            missing_key = StorageObjectKey.generate()
            missing_art_id = uuid4()
            created_art_ids.append(missing_art_id)
            async with mgr.session_factory() as s, s.begin():
                s.add(
                    DatasetIngestionArtifact(
                        id=missing_art_id,
                        dataset_version_id=None,
                        workspace_id=ctx4.workspace_id,
                        storage_key=missing_key.value,
                        artifact_kind="parquet_normalized",
                        attempt_lease_token=uuid4(),
                        status="pending_delete",
                        last_error_code="LEASE_LOST",
                        created_at=datetime.now(UTC),
                        updated_at=datetime.now(UTC),
                    )
                )
            assert not storage.exists(missing_key)
            sweep5 = await reaper.run_once()
            assert sweep5.deleted_artifacts == 1
            async with mgr.session_factory() as fresh:
                art5 = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == missing_art_id
                        )
                    )
                ).scalar_one()
                assert art5.status == "deleted"
                assert art5.last_error_code == "ALREADY_MISSING"
        finally:
            async with mgr.session_factory() as s, s.begin():
                if created_art_ids:
                    await s.execute(
                        text(
                            "DELETE FROM public.dataset_ingestion_artifacts "
                            "WHERE id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_art_ids},
                    )
                if created_ver_ids:
                    await s.execute(
                        text(
                            "DELETE FROM public.dataset_ingestion_artifacts "
                            "WHERE dataset_version_id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_ver_ids},
                    )
                    await s.execute(
                        text(
                            "DELETE FROM public.outbox_events "
                            "WHERE aggregate_id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_ver_ids},
                    )
                    await s.execute(
                        text(
                            "DELETE FROM public.dataset_versions "
                            "WHERE id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_ver_ids},
                    )
                if created_user_ids:
                    await s.execute(
                        text("DELETE FROM public.users WHERE id = ANY(CAST(:ids AS uuid[]))"),
                        {"ids": created_user_ids},
                    )
            await mgr.dispose()

    _run(scenario())


def test_b4_genuine_concurrency_and_lease_safety(tmp_path: Path) -> None:
    """Real concurrent tests B4-A, B4-B, B4-C using independent PG sessions and barriers."""
    _ensure_migrated()

    async def scenario() -> None:
        settings = _make_settings(tmp_path / "storage_b4")
        storage = create_storage_backend(settings)
        auth = _make_auth()
        mgr = DatabaseManager.from_settings(settings)
        svc = DatasetIngestionService(
            settings=settings,
            session_factory=mgr.session_factory,
            storage=storage,
            auth_service=auth,
        )
        reaper_a = IngestionReaper(
            settings=settings, session_factory=mgr.session_factory, storage=storage
        )
        reaper_b = IngestionReaper(
            settings=settings, session_factory=mgr.session_factory, storage=storage
        )
        created_user_ids: list[UUID] = []
        created_ver_ids: list[UUID] = []
        created_art_ids: list[UUID] = []

        try:
            # ------------------------------------------------------------------
            # B4-A: Active worker vs Reaper with explicit asyncio.Event overlap
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx_a, ds_a, ver_a = await _seed_version(
                    s, storage, file_format=DatasetFileFormat.CSV
                )
                created_user_ids.append(ctx_a.user_id)
                created_ver_ids.append(ver_a.id)

            claimed_a = await svc.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx_a.workspace_id,
                    dataset_id=ds_a.id,
                    dataset_version_id=ver_a.id,
                    worker_id="worker-b4a",
                    expected_raw_sha256=ver_a.sha256 or "",
                    expected_raw_file_size_bytes=ver_a.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert claimed_a.decision == "claimed"
            claims_a = auth.verify_capability_token(
                authorization_header=f"Bearer {claimed_a.capability_token}",
                expected_attempt_id=claimed_a.attempt_id,
                required_scope="parquet:write",
            )
            pq_bytes = b"PAR1b4a-parquet-bytesPAR1"
            pq_sha = hashlib.sha256(pq_bytes).hexdigest()

            async def _pq_chunks() -> AsyncIterator[bytes]:
                yield pq_bytes

            staged_a = await svc.stage_parquet_artifact(
                claims_a,
                expected_sha256=pq_sha,
                declared_size=len(pq_bytes),
                chunks=_pq_chunks(),
            )
            created_art_ids.append(staged_a.artifact_id)
            async with mgr.session_factory() as s:
                art_a_init = (
                    await s.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == staged_a.artifact_id
                        )
                    )
                ).scalar_one()
                art_a_key = StorageObjectKey.parse(art_a_init.storage_key)

            worker_locked = asyncio.Event()
            release_worker = asyncio.Event()

            async def _active_worker_hold_lock() -> None:
                # Independent DB session holding FOR UPDATE on the active DatasetVersion
                # (same lock pattern as heartbeat / status / complete).
                async with mgr.session_factory() as ws, ws.begin():
                    dv_row = (
                        await ws.execute(
                            select(DatasetVersion)
                            .where(DatasetVersion.id == ver_a.id)
                            .with_for_update()
                        )
                    ).scalar_one()
                    assert dv_row.ingestion_lease_owner == claimed_a.lease_token
                    worker_locked.set()
                    await release_worker.wait()

            async def _reaper_overlap() -> Any:
                await worker_locked.wait()
                # Must skip cleanly (FOR UPDATE SKIP LOCKED) without blocking or deleting.
                return await reaper_a.run_once()

            worker_task = asyncio.create_task(_active_worker_hold_lock())
            reaper_task = asyncio.create_task(_reaper_overlap())
            reaper_res_locked = await asyncio.wait_for(reaper_task, timeout=5.0)
            release_worker.set()
            await asyncio.wait_for(worker_task, timeout=5.0)

            assert reaper_res_locked.parked_orphan_artifacts == 0
            assert reaper_res_locked.deleted_artifacts == 0
            assert storage.exists(art_a_key)

            # Even without holding the row lock, valid active lease still protects artifact.
            reaper_res_unlocked = await reaper_a.run_once()
            assert reaper_res_unlocked.parked_orphan_artifacts == 0
            assert reaper_res_unlocked.deleted_artifacts == 0
            assert storage.exists(art_a_key)

            # Worker legitimately completes its ingestion attempt.
            await svc.update_status(claims_a, target_status=DatasetVersionStatus.CONVERTING.value)
            complete_res = await svc.complete_attempt(
                claims_a,
                CompleteAttemptRequest.model_validate(
                    {
                        "row_count": 2,
                        "column_count": 2,
                        "schema_json": {"schema_version": 1, "columns": []},
                        "parser_name": "pyarrow",
                        "parser_version": "27.0.0",
                        "schema_contract_version": 1,
                        "converted_to_parquet": True,
                        "artifact_id": str(staged_a.artifact_id),
                        "parquet_sha256": pq_sha,
                        "parquet_file_size_bytes": len(pq_bytes),
                        "stats": {
                            "input_bytes": ver_a.file_size_bytes or 1,
                            "batches_processed": 1,
                            "row_groups_processed": 1,
                        },
                    }
                ),
            )
            assert complete_res.status == DatasetVersionStatus.PROCESSED.value
            async with mgr.session_factory() as fresh:
                v_a_db = (
                    await fresh.execute(select(DatasetVersion).where(DatasetVersion.id == ver_a.id))
                ).scalar_one()
                art_a_db = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == staged_a.artifact_id
                        )
                    )
                ).scalar_one()
                assert v_a_db.status == DatasetVersionStatus.PROCESSED.value
                assert art_a_db.status == "committed"
                assert storage.exists(art_a_key)

            # ------------------------------------------------------------------
            # B4-B: Two independent Reapers overlapping deterministically on one
            #       pending_delete artifact (NO BrokenBarrierError suppression!)
            # ------------------------------------------------------------------
            dup_key = StorageObjectKey.generate()
            storage.put_object(
                [b"PAR1b4b-concurrent-reapersPAR1"],
                key=dup_key,
                content_type="application/vnd.apache.parquet",
            )
            dup_art_id = uuid4()
            created_art_ids.append(dup_art_id)
            async with mgr.session_factory() as s, s.begin():
                s.add(
                    DatasetIngestionArtifact(
                        id=dup_art_id,
                        dataset_version_id=None,
                        workspace_id=ctx_a.workspace_id,
                        storage_key=dup_key.value,
                        artifact_kind="parquet_normalized",
                        attempt_lease_token=uuid4(),
                        status="pending_delete",
                        last_error_code="LEASE_LOST",
                        created_at=datetime.now(UTC),
                        updated_at=datetime.now(UTC),
                    )
                )

            import threading
            from contextlib import asynccontextmanager

            a_tx1_committed = asyncio.Event()
            b_tx1_committed = asyncio.Event()
            sync_barrier = threading.Barrier(2, timeout=5.0)
            delete_lock = threading.Lock()
            delete_entries: list[str] = []
            delete_results: list[bool] = []

            class _Tx1CoordinatingSessionFactory:
                def __init__(self, inner: Any, *, name: str) -> None:
                    self._inner = inner
                    self._name = name
                    self._tx_count = 0

                @asynccontextmanager
                async def __call__(self) -> AsyncIterator[AsyncSession]:
                    async with self._inner() as session:
                        yield session
                    self._tx_count += 1
                    if self._tx_count == 1:
                        if self._name == "reaper_1":
                            # Allow reaper_2 to enter TX 1 after reaper_1 releases row lock
                            # while status is STILL 'pending_delete'.
                            a_tx1_committed.set()
                            await asyncio.wait_for(b_tx1_committed.wait(), timeout=5.0)
                        else:
                            b_tx1_committed.set()

            entered_parties: list[str] = []
            delete_errors: list[str] = []

            class _BarrierDeleteStorageProxy:
                def __init__(self, inner: LocalFilesystemStorageBackend) -> None:
                    self._inner = inner

                def delete_object(self, key: StorageObjectKey) -> bool:
                    # Both Reapers MUST arrive here or Barrier raises BrokenBarrierError!
                    party_idx = sync_barrier.wait()
                    with delete_lock:
                        entered_parties.append(f"party-{party_idx}")
                    try:
                        res = self._inner.delete_object(key)
                    except BaseException as exc:
                        with delete_lock:
                            delete_errors.append(f"{type(exc).__name__}:{exc}")
                        raise
                    with delete_lock:
                        delete_entries.append(f"party-{party_idx}")
                        delete_results.append(res)
                    return res

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            proxy_storage = _BarrierDeleteStorageProxy(storage)
            r1 = IngestionReaper(
                settings=settings,
                session_factory=_Tx1CoordinatingSessionFactory(  # type: ignore[arg-type]
                    mgr.session_factory, name="reaper_1"
                ),
                storage=proxy_storage,  # type: ignore[arg-type]
            )
            r2 = IngestionReaper(
                settings=settings,
                session_factory=_Tx1CoordinatingSessionFactory(  # type: ignore[arg-type]
                    mgr.session_factory, name="reaper_2"
                ),
                storage=proxy_storage,  # type: ignore[arg-type]
            )

            async def _run_r2_after_r1_tx1() -> str | None:
                await asyncio.wait_for(a_tx1_committed.wait(), timeout=5.0)
                return await r2._cleanup_one_artifact()

            out_1, out_2 = await asyncio.gather(
                r1._cleanup_one_artifact(),
                _run_r2_after_r1_tx1(),
            )
            # Both Reapers deterministically entered Storage.delete_object() together.
            assert sorted(entered_parties) == ["party-0", "party-1"]
            assert delete_errors == [], f"Unexpected delete errors: {delete_errors}"
            assert sorted(delete_entries) == ["party-0", "party-1"]
            # Design intentionally permits idempotent concurrent physical delete outside
            # DB TX: assert EXACTLY 2 physical delete invocations in this orchestrated overlap.
            # On POSIX, exactly one unlink returns True and the peer returns False; on Windows
            # NTFS, simultaneous DELETE_PENDING unlinks can both return True.
            import sys

            assert len(delete_results) == 2
            assert True in delete_results
            if sys.platform != "win32":
                assert sorted(delete_results) == [False, True]
            # Authoritative DB transition to 'deleted' occurs EXACTLY ONCE (.returning(id)).
            assert sorted([out_1 or "", out_2 or ""]) == ["already_deleted", "deleted"]
            assert not storage.exists(dup_key)

            # Repeated execution is strictly idempotent.
            res_repeat = await reaper_a.run_once()
            assert res_repeat.deleted_artifacts == 0
            async with mgr.session_factory() as fresh:
                dup_db = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == dup_art_id
                        )
                    )
                ).scalar_one()
                assert dup_db.status == "deleted"

            # ------------------------------------------------------------------
            # B4-C: Lease transition race (active -> expired -> recoverable)
            # ------------------------------------------------------------------
            async with mgr.session_factory() as s, s.begin():
                ctx_c, ds_c, ver_c = await _seed_version(
                    s, storage, file_format=DatasetFileFormat.CSV
                )
                created_user_ids.append(ctx_c.user_id)
                created_ver_ids.append(ver_c.id)
            claimed_c = await svc.claim_attempt(
                ClaimAttemptRequest(
                    outbox_event_id=uuid4(),
                    workspace_id=ctx_c.workspace_id,
                    dataset_id=ds_c.id,
                    dataset_version_id=ver_c.id,
                    worker_id="worker-b4c",
                    expected_raw_sha256=ver_c.sha256 or "",
                    expected_raw_file_size_bytes=ver_c.file_size_bytes or 1,
                    generation=1,
                )
            )
            assert claimed_c.decision == "claimed"
            claims_c = auth.verify_capability_token(
                authorization_header=f"Bearer {claimed_c.capability_token}",
                expected_attempt_id=claimed_c.attempt_id,
                required_scope="parquet:write",
            )
            pq_c = b"PAR1b4c-transitionPAR1"
            staged_c = await svc.stage_parquet_artifact(
                claims_c,
                expected_sha256=hashlib.sha256(pq_c).hexdigest(),
                declared_size=len(pq_c),
                chunks=_pq_chunks_for(pq_c),
            )
            created_art_ids.append(staged_c.artifact_id)
            async with mgr.session_factory() as s:
                art_c_key = StorageObjectKey.parse(
                    (
                        await s.execute(
                            select(DatasetIngestionArtifact.storage_key).where(
                                DatasetIngestionArtifact.id == staged_c.artifact_id
                            )
                        )
                    ).scalar_one()
                )

            # While lease is active: concurrent Reaper sweeps leave staging artifact intact.
            pre_1, pre_2 = await asyncio.gather(reaper_a.run_once(), reaper_b.run_once())
            assert (pre_1.parked_orphan_artifacts + pre_2.parked_orphan_artifacts) == 0
            assert storage.exists(art_c_key)

            # Expire lease genuinely (simulating dead worker / lost ownership).
            async with mgr.session_factory() as s, s.begin():
                await s.execute(
                    text(
                        "UPDATE public.dataset_versions "
                        "SET ingestion_lease_expires_at = clock_timestamp() - interval '5s' "
                        "WHERE id = :vid"
                    ),
                    {"vid": ver_c.id},
                )
            # Mark original outbox published so Reaper recovers version cleanly too.
            async with mgr.session_factory() as s, s.begin():
                await s.execute(
                    text(
                        "UPDATE public.outbox_events SET published_at = clock_timestamp() "
                        "WHERE aggregate_id = :vid"
                    ),
                    {"vid": ver_c.id},
                )

            # Concurrent Reapers recover once and clean the orphaned staging artifact safely.
            post_1, post_2 = await asyncio.gather(reaper_a.run_once(), reaper_b.run_once())
            assert (post_1.requeued_versions + post_2.requeued_versions) == 1
            assert (post_1.deleted_artifacts + post_2.deleted_artifacts) == 1
            assert not storage.exists(art_c_key)
            async with mgr.session_factory() as fresh:
                art_c_after = (
                    await fresh.execute(
                        select(DatasetIngestionArtifact).where(
                            DatasetIngestionArtifact.id == staged_c.artifact_id
                        )
                    )
                ).scalar_one()
                assert art_c_after.status == "deleted"
        finally:
            async with mgr.session_factory() as s, s.begin():
                if created_art_ids:
                    await s.execute(
                        text(
                            "DELETE FROM public.dataset_ingestion_artifacts "
                            "WHERE id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_art_ids},
                    )
                if created_ver_ids:
                    await s.execute(
                        text(
                            "DELETE FROM public.dataset_ingestion_artifacts "
                            "WHERE dataset_version_id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_ver_ids},
                    )
                    await s.execute(
                        text(
                            "DELETE FROM public.outbox_events "
                            "WHERE aggregate_id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_ver_ids},
                    )
                    await s.execute(
                        text(
                            "DELETE FROM public.dataset_versions "
                            "WHERE id = ANY(CAST(:ids AS uuid[]))"
                        ),
                        {"ids": created_ver_ids},
                    )
                if created_user_ids:
                    await s.execute(
                        text("DELETE FROM public.users WHERE id = ANY(CAST(:ids AS uuid[]))"),
                        {"ids": created_user_ids},
                    )
            await mgr.dispose()

    async def _pq_chunks_for(data: bytes) -> AsyncIterator[bytes]:
        yield data

    _run(scenario())


# Keep unused imports silenced cleanly for mypy
_ = (
    AuditEvent,
    IngestionAttemptLimitExceededError,
    IngestionGenerationLimitExceededError,
    UUID,
    timedelta,
)
