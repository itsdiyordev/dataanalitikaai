"""Real PostgreSQL 18 + Redis 8 + LocalFilesystemStorageBackend upload tests (TASK 2.2).

Covers end-to-end upload lifecycle AND remediation invariants:
- Migration 0008 -> 0009 -> 0008 -> 0009 round-trip.
- Real durable Stage-1 / pending_object_key reservation visible in a fresh DB session
  BEFORE storage publication finishes.
- Concurrent same-key requests (409 UPLOAD_IN_PROGRESS / 409 IDEMPOTENCY_CONFLICT).
- Completed replay (same bytes -> 200 OK, zero extra blobs; different bytes -> 409).
- Crash simulation before publication, after publication before version registration,
  and after version registration before idempotency completion.
- Ambiguous COMMIT: commit succeeds server-side then client raises -> object PRESERVED!
- Commit fails before server-side commit -> object DELETED!
- Verification query fails after ambiguous commit -> object PRESERVED, 503, restart recovers!
- Compensation delete failure -> pending_object_key preserved, reconciliation_required!
"""

import asyncio
import hashlib
import os
import sys
from collections.abc import AsyncIterator, Coroutine
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.infrastructure.storage import create_storage_backend
from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat
from autonomous_data_analyst.modules.datasets.errors import (
    IdempotencyConflictError,
    UploadCommitUncertainError,
    UploadInProgressError,
    UploadInterruptedError,
)
from autonomous_data_analyst.modules.datasets.idempotency import (
    UploadIdempotencyKey,
    UploadIdempotencyRepository,
)
from autonomous_data_analyst.modules.datasets.models import Dataset, DatasetVersion
from autonomous_data_analyst.modules.datasets.repository import DatasetRepository
from autonomous_data_analyst.modules.datasets.schemas import DatasetCreateInput
from autonomous_data_analyst.modules.datasets.service import DatasetRegistryService
from autonomous_data_analyst.modules.datasets.upload_service import (
    DatasetUploadService,
    WorkspaceUploadConcurrencyGuard,
)
from autonomous_data_analyst.modules.datasets.upload_validation import (
    compute_upload_request_fingerprint,
)
from autonomous_data_analyst.modules.identity.rate_limit import (
    RedisRateLimiter,
    resolve_rate_limit_hmac_key,
)
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext, WorkspaceRole
from autonomous_data_analyst.ports.storage import (
    StorageDeleteError,
    StorageObjectKey,
    StorageObjectMetadata,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
API_ROOT = Path(__file__).resolve().parents[2]
TEST_JWT_KEY = "upload-test-jwt-signing-key-min-32-bytes!!!"
TEST_HMAC_KEY = "upload-test-rate-limit-hmac-min-32-bytes!!!"
VALID_PASSWORD = "upload-secure-passphrase-2027-valid!!"

pytestmark = pytest.mark.skipif(
    not (TEST_DATABASE_URL and TEST_REDIS_URL),
    reason="TEST_DATABASE_URL and TEST_REDIS_URL are required.",
)


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _settings(storage_root: Path, **overrides: Any) -> Settings:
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
        "STORAGE_LOCAL_ROOT": str(storage_root),
        "STORAGE_MAX_OBJECT_SIZE_BYTES": 50_000,
        "UPLOAD_MULTIPART_OVERHEAD_BYTES": 65_536,
        "STORAGE_CHUNK_SIZE_BYTES": 8192,
        "UPLOAD_RATE_LIMIT_PER_WORKSPACE": 100,
        "UPLOAD_RATE_LIMIT_WINDOW_SECONDS": 300,
        "UPLOAD_MAX_CONCURRENT_PER_WORKSPACE": 4,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _alembic_cfg(db_url: str) -> Config:
    os.environ["DATABASE_URL"] = db_url
    get_settings.cache_clear()
    cfg = Config(str(API_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(API_ROOT / "migrations"))
    return cfg


async def _clear_rate_limits() -> None:
    assert TEST_REDIS_URL is not None
    client = Redis.from_url(TEST_REDIS_URL, decode_responses=False)
    try:
        async for key in client.scan_iter(match="ada:*"):
            await client.delete(key)
    finally:
        await client.aclose()


async def _register_user(client: httpx.AsyncClient, email: str) -> tuple[UUID, str]:
    resp = await client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": VALID_PASSWORD, "locale": "en"},
    )
    assert resp.status_code == 201, resp.text
    user_id = UUID(resp.json()["data"]["id"])
    login = await client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": VALID_PASSWORD},
    )
    assert login.status_code == 200, login.text
    return user_id, str(login.json()["data"]["access_token"])


def _count_storage_files(root: Path) -> tuple[int, int]:
    blobs = list(root.rglob("*.blob"))
    tmps = list(root.rglob("*.ada.tmp"))
    return len(blobs), len(tmps)


async def _bytes_stream(data: bytes, chunk_size: int = 4096) -> AsyncIterator[bytes]:
    for i in range(0, len(data), chunk_size):
        yield data[i : i + chunk_size]


def _build_service(
    *,
    settings: Settings,
    storage: Any,
    mgr: DatabaseManager,
    redis_client: Redis | None = None,
) -> DatasetUploadService:
    repo = DatasetRepository()
    return DatasetUploadService(
        settings=settings,
        storage=storage,
        dataset_service=DatasetRegistryService(repo),
        dataset_repo=repo,
        idempotency_repo=UploadIdempotencyRepository(),
        session_factory=mgr.session_factory,
        rate_limiter=RedisRateLimiter(
            redis_client,
            hmac_key=resolve_rate_limit_hmac_key(settings),
            fail_closed=False,
        ),
        concurrency_guard=WorkspaceUploadConcurrencyGuard(4),
    )


async def _load_workspace_context(mgr: DatabaseManager, user_id: UUID) -> WorkspaceContext:
    async with session_scope(mgr.session_factory) as s:
        row = (
            await s.execute(
                text(
                    "SELECT w.id, m.id, w.workspace_type, w.name "
                    "FROM public.workspaces w "
                    "JOIN public.workspace_memberships m "
                    "  ON m.workspace_id = w.id AND m.user_id = :u "
                    "WHERE w.owner_user_id = :u"
                ),
                {"u": user_id},
            )
        ).one()
    return WorkspaceContext(
        user_id=user_id,
        workspace_id=row[0],
        membership_id=row[1],
        role=WorkspaceRole.OWNER,
        workspace_type=str(row[2]),
        workspace_name=str(row[3]),
    )


async def _cleanup_users(mgr: DatabaseManager, user_ids: list[UUID]) -> None:
    async with mgr.engine.begin() as conn:
        for uid in user_ids:
            await conn.execute(
                text(
                    "UPDATE public.datasets SET current_version_id = NULL "
                    "WHERE workspace_id IN "
                    "(SELECT id FROM public.workspaces WHERE owner_user_id = :u)"
                ),
                {"u": uid},
            )
            await conn.execute(text("DELETE FROM public.users WHERE id = :u"), {"u": uid})


@pytest.fixture(scope="module")
def migrated_upload_db() -> str:
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)
        command.upgrade(cfg, "0009_harden_upload_idempotency")
        command.upgrade(cfg, "0010_upload_recovery_attempts")
        command.downgrade(cfg, "0009_harden_upload_idempotency")
        command.downgrade(cfg, "0008_create_upload_idempotency")
        command.upgrade(cfg, "head")
        return TEST_DATABASE_URL
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


def test_upload_lifecycle_validation_idempotency_and_isolation(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """End-to-end API, storage, validation, idempotency, isolation, and concurrency tests."""
    storage_root = tmp_path / "storage"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root)
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            try:
                async with mgr.engine.begin() as conn:
                    rev = await conn.run_sync(
                        lambda sc: MigrationContext.configure(sc).get_current_revision()
                    )
                    assert rev == "0011_dataset_ingestion_pipeline"

                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    # 1. Unauthenticated upload rejected (401).
                    unauth = await c.post(
                        "/api/v1/datasets/uploads",
                        data={"name": "NoAuth"},
                        files={"file": ("sales.csv", b"a,b\n1,2\n", "text/csv")},
                    )
                    assert unauth.status_code == 401

                    u_a, tok_a = await _register_user(c, f"up_a_{uuid4().hex[:8]}@example.com")
                    u_b, tok_b = await _register_user(c, f"up_b_{uuid4().hex[:8]}@example.com")
                    created_users.extend([u_a, u_b])
                    hdr_a = {"Authorization": f"Bearer {tok_a}"}
                    hdr_b = {"Authorization": f"Bearer {tok_b}"}

                    # 2. Valid CSV upload creates Dataset + v1 (status=uploaded, no storage key).
                    csv_bytes = "id,city\n1,Москва\n2,Tashkent\n".encode("cp1251")
                    idem_key = f"idem-{uuid4().hex[:12]}"
                    r1 = await c.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={
                            "name": "Regional Sales",
                            "description": "Q1 snapshot",
                            "tags": '["sales","q1"]',
                        },
                        files={"file": ("sales_q1.csv", csv_bytes, "text/csv")},
                    )
                    assert r1.status_code == 201, r1.text
                    body1 = r1.json()
                    d1 = body1["data"]
                    assert d1["version_number"] == 1
                    assert d1["file_format"] == "csv"
                    assert d1["file_size_bytes"] == len(csv_bytes)
                    assert d1["sha256"] == hashlib.sha256(csv_bytes).hexdigest()
                    assert d1["status"] == "uploaded"
                    assert "raw_storage_key" not in d1
                    assert str(storage_root) not in r1.text
                    ds_id = UUID(d1["dataset_id"])
                    assert _count_storage_files(storage_root) == (1, 0)

                    # 3. Idempotent replay (same bytes) returns 200 OK & writes ZERO extra blobs.
                    r1_replay = await c.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={
                            "name": "Regional Sales",
                            "description": "Q1 snapshot",
                            "tags": '["sales","q1"]',
                        },
                        files={"file": ("sales_q1.csv", csv_bytes, "text/csv")},
                    )
                    assert r1_replay.status_code == 200, r1_replay.text
                    assert r1_replay.headers.get("x-idempotency-replayed") == "true"
                    assert (
                        r1_replay.json()["data"]["dataset_version_id"] == d1["dataset_version_id"]
                    )
                    assert _count_storage_files(storage_root) == (1, 0)

                    # 4a. Same key with conflicting metadata -> 409 IDEMPOTENCY_CONFLICT.
                    r1_conflict = await c.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={"name": "DIFFERENT NAME"},
                        files={"file": ("sales_q1.csv", csv_bytes, "text/csv")},
                    )
                    assert r1_conflict.status_code == 409
                    assert r1_conflict.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"
                    assert _count_storage_files(storage_root) == (1, 0)

                    # 4b. Same key & metadata with DIFFERENT file bytes -> 409 IDEMPOTENCY_CONFLICT.
                    r1_diff_bytes = await c.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={
                            "name": "Regional Sales",
                            "description": "Q1 snapshot",
                            "tags": '["sales","q1"]',
                        },
                        files={"file": ("sales_q1.csv", b"id,city\n99,Other\n", "text/csv")},
                    )
                    assert r1_diff_bytes.status_code == 409
                    assert r1_diff_bytes.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"
                    assert _count_storage_files(storage_root) == (1, 0)

                    # 5. Valid Parquet upload creates immutable v2.
                    pq_bytes = b"PAR1" + b"\x01\x02\x03\x04" * 8 + b"PAR1"
                    r2 = await c.post(
                        f"/api/v1/datasets/{ds_id}/versions/uploads",
                        headers=hdr_a,
                        files={"file": ("events.parquet", pq_bytes, "application/octet-stream")},
                    )
                    assert r2.status_code == 201, r2.text
                    assert r2.json()["data"]["version_number"] == 2
                    assert r2.json()["data"]["file_format"] == "parquet"
                    assert _count_storage_files(storage_root) == (2, 0)

                    async with session_scope(mgr.session_factory) as s:
                        ds = (
                            await s.execute(select(Dataset).where(Dataset.id == ds_id))
                        ).scalar_one()
                        assert ds.current_version_id is None
                        v2 = (
                            await s.execute(
                                select(DatasetVersion).where(
                                    DatasetVersion.id
                                    == UUID(r2.json()["data"]["dataset_version_id"])
                                )
                            )
                        ).scalar_one()
                        assert v2.parquet_storage_key is None
                        assert v2.raw_storage_key is not None
                        assert storage.exists(StorageObjectKey.parse(v2.raw_storage_key))

                    # 6. Cross-workspace upload is rejected with 404 DATASET_NOT_FOUND.
                    r_cross = await c.post(
                        f"/api/v1/datasets/{ds_id}/versions/uploads",
                        headers=hdr_b,
                        files={"file": ("evil.csv", b"a,b\n1,2\n", "text/csv")},
                    )
                    assert r_cross.status_code == 404
                    assert r_cross.json()["error"]["code"] == "DATASET_NOT_FOUND"

                    # 7. Validation & security rejections (NO extra blobs or tmps created!).
                    before_blobs = _count_storage_files(storage_root)[0]
                    bad_cases = [
                        ("empty.csv", b"", "text/csv", 422, "EMPTY_FILE"),
                        (
                            "big.csv",
                            b"a,b\n" + b"1,2\n" * 20_000,
                            "text/csv",
                            413,
                            "UPLOAD_TOO_LARGE",
                        ),
                        (
                            "book.xlsx",
                            b"PK\x03\x04fake",
                            "application/octet-stream",
                            422,
                            "UNSUPPORTED_FILE_FORMAT",
                        ),
                        (
                            "fake_csv.csv",
                            b"PAR1" + b"\x00" * 20 + b"PAR1",
                            "text/csv",
                            422,
                            "INVALID_FILE_CONTENT",
                        ),
                        (
                            "bad_pq.parquet",
                            b"not parquet bytes at all",
                            "application/octet-stream",
                            422,
                            "INVALID_FILE_CONTENT",
                        ),
                        (
                            "trunc.parquet",
                            b"PAR1xxxx",
                            "application/octet-stream",
                            422,
                            "INVALID_FILE_CONTENT",
                        ),
                        ("bad_mime.csv", b"a,b\n1,2\n", "image/png", 422, "MIME_TYPE_MISMATCH"),
                        ("../escape.csv", b"a,b\n1,2\n", "text/csv", 422, "INVALID_FILENAME"),
                    ]
                    for fname, data, mime, expected_status, expected_code in bad_cases:
                        rr = await c.post(
                            f"/api/v1/datasets/{ds_id}/versions/uploads",
                            headers=hdr_a,
                            files={"file": (fname, data, mime)},
                        )
                        assert rr.status_code == expected_status, (
                            f"{fname}: {rr.status_code} {rr.text}"
                        )
                        assert rr.json()["error"]["code"] == expected_code, fname
                    assert _count_storage_files(storage_root) == (before_blobs, 0)

                    # 8. Concurrent uploads to the same dataset allocate unique sequential versions.
                    async def upload_concurrent(i: int) -> int:
                        res = await c.post(
                            f"/api/v1/datasets/{ds_id}/versions/uploads",
                            headers=hdr_a,
                            files={"file": (f"c{i}.csv", f"id,v\n{i},x\n".encode(), "text/csv")},
                        )
                        assert res.status_code == 201, res.text
                        return int(res.json()["data"]["version_number"])

                    nums = sorted(await asyncio.gather(*(upload_concurrent(i) for i in range(4))))
                    assert nums == [3, 4, 5, 6]

                    # 9. Compensating delete on pre-commit DB registration failure.
                    blobs_before_fail = _count_storage_files(storage_root)[0]
                    no_raise = httpx.ASGITransport(app=app, raise_app_exceptions=False)
                    with patch(
                        "autonomous_data_analyst.modules.datasets.service."
                        "DatasetRegistryService.create_version",
                        new=AsyncMock(side_effect=RuntimeError("simulated pre-commit fail")),
                    ):
                        async with httpx.AsyncClient(
                            transport=no_raise, base_url="http://testserver"
                        ) as err_c:
                            r_fail = await err_c.post(
                                f"/api/v1/datasets/{ds_id}/versions/uploads",
                                headers=hdr_a,
                                files={"file": ("fail.csv", b"id,v\n9,9\n", "text/csv")},
                            )
                        assert r_fail.status_code == 500
                        assert r_fail.json()["error"]["code"] == "INTERNAL_SERVER_ERROR"
                    assert _count_storage_files(storage_root) == (blobs_before_fail, 0)
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_real_durable_reservation_concurrency_and_crash_recovery(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """Verify real Stage-1 reservation visibility, concurrent rejection, and crash recovery."""
    storage_root = tmp_path / "storage_idem"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root)
        app = create_app(settings)
        real_storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"dur_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                ws_id = ws_ctx.workspace_id

                # Pause inside storage.put_object() to inspect durable DB state mid-upload.
                entered_storage = asyncio.Event()
                allow_finish = asyncio.Event()
                observed_key: list[str] = []

                class PausingStorage:
                    def put_object(
                        self,
                        data: Any,
                        *,
                        key: StorageObjectKey | None = None,
                        content_type: str | None = None,
                        max_bytes: int | None = None,
                    ) -> StorageObjectMetadata:
                        assert key is not None
                        observed_key.append(key.value)
                        entered_storage.set()
                        # Wait synchronously in worker thread via short sleep loop.
                        import time

                        while not allow_finish.is_set():
                            time.sleep(0.02)
                        return real_storage.put_object(
                            data, key=key, content_type=content_type, max_bytes=max_bytes
                        )

                    def exists(self, key: StorageObjectKey) -> bool:
                        return real_storage.exists(key)

                    def delete_object(self, key: StorageObjectKey) -> bool:
                        return real_storage.delete_object(key)

                svc = _build_service(
                    settings=settings,
                    storage=PausingStorage(),
                    mgr=mgr,
                    redis_client=redis_client,
                )
                idem_key = f"real-res-{uuid4().hex[:10]}"
                csv_data = b"id,v\n1,hello\n"
                ds_in = DatasetCreateInput(name="Durable DS")

                upload_task = asyncio.create_task(
                    svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=ds_in,
                        raw_filename="durable.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=idem_key,
                        chunks=_bytes_stream(csv_data),
                    )
                )
                await asyncio.wait_for(entered_storage.wait(), timeout=5.0)

                # Fresh DB session MUST ALREADY SEE committed in_progress + pending_object_key!
                async with mgr.session_factory() as inspect_s:
                    row = (
                        await inspect_s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.workspace_id == ws_id,
                                UploadIdempotencyKey.user_id == u_a,
                                UploadIdempotencyKey.idempotency_key == idem_key,
                            )
                        )
                    ).scalar_one()
                    assert row.status == "in_progress"
                    assert row.pre_stream_fingerprint is not None
                    assert row.request_fingerprint is None
                    assert row.reservation_token is not None
                    assert row.pending_object_key == observed_key[0]

                # Concurrent same-key + same metadata -> UploadInProgressError (409).
                with pytest.raises(UploadInProgressError):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=ds_in,
                        raw_filename="durable.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=idem_key,
                        chunks=_bytes_stream(csv_data),
                    )

                # Concurrent same-key + conflicting metadata -> IdempotencyConflictError (409).
                with pytest.raises(IdempotencyConflictError):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="Other DS"),
                        raw_filename="durable.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=idem_key,
                        chunks=_bytes_stream(csv_data),
                    )

                allow_finish.set()
                outcome = await asyncio.wait_for(upload_task, timeout=10.0)
                assert outcome.replayed is False
                assert _count_storage_files(storage_root) == (1, 0)

                # Simulated interruption BEFORE storage publication (invalid/failing stream).
                fail_stream_key = f"fail-str-{uuid4().hex[:10]}"

                async def broken_stream() -> AsyncIterator[bytes]:
                    yield b"id,v\n"
                    raise RuntimeError("client vanished mid-stream")

                normal_svc = _build_service(
                    settings=settings, storage=real_storage, mgr=mgr, redis_client=redis_client
                )
                with pytest.raises(UploadInterruptedError):
                    await normal_svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="Broken"),
                        raw_filename="broken.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=fail_stream_key,
                        chunks=broken_stream(),
                    )
                async with mgr.session_factory() as s:
                    f_row = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.idempotency_key == fail_stream_key
                            )
                        )
                    ).scalar_one()
                    assert f_row.status == "failed"
                    assert f_row.pending_object_key is None
                # Retry succeeds cleanly.
                ok_retry = await normal_svc.upload_new_dataset(
                    workspace_context=ws_ctx,
                    dataset_input=DatasetCreateInput(name="Broken"),
                    raw_filename="broken.csv",
                    raw_content_type="text/csv",
                    raw_idempotency_key=fail_stream_key,
                    chunks=_bytes_stream(b"id,v\n1,fixed\n"),
                )
                assert ok_retry.response.version_number == 1

                # Simulated interruption AFTER storage publication, BEFORE version registration.
                orphan_key = StorageObjectKey.generate()
                real_storage.put_object(
                    iter([b"id,v\n1,orphan\n"]), key=orphan_key, content_type="text/csv"
                )
                orphan_idem = f"orphan-{uuid4().hex[:10]}"
                async with session_scope(mgr.session_factory) as s:
                    s.add(
                        UploadIdempotencyKey(
                            workspace_id=ws_id,
                            user_id=u_a,
                            idempotency_key=orphan_idem,
                            operation_type="create_dataset",
                            target_dataset_id=None,
                            pre_stream_fingerprint="a" * 64,
                            request_fingerprint="b" * 64,
                            reservation_token=uuid4(),
                            pending_object_key=orphan_key.value,
                            status="in_progress",
                            expires_at=datetime.now(UTC) - timedelta(seconds=30),
                        )
                    )
                    await s.commit()
                rec_status, rec_resp = await normal_svc.reconcile_reservation(
                    workspace_id=ws_id, user_id=u_a, idempotency_key=orphan_idem
                )
                assert rec_status == "deleted"
                assert rec_resp is None
                assert not real_storage.exists(orphan_key)

                # Simulated interruption AFTER version registration, BEFORE idempotency completion.
                # Recovery MUST preserve the object and mark idempotency completed!
                committed_ver_id = outcome.response.dataset_version_id
                async with session_scope(mgr.session_factory) as s:
                    committed_ver = (
                        await s.execute(
                            select(DatasetVersion).where(DatasetVersion.id == committed_ver_id)
                        )
                    ).scalar_one()
                    committed_key = committed_ver.raw_storage_key
                    assert committed_key is not None
                    post_ver_idem = f"postver-{uuid4().hex[:10]}"
                    s.add(
                        UploadIdempotencyKey(
                            workspace_id=ws_id,
                            user_id=u_a,
                            idempotency_key=post_ver_idem,
                            operation_type="create_dataset",
                            target_dataset_id=None,
                            pre_stream_fingerprint="c" * 64,
                            request_fingerprint="d" * 64,
                            reservation_token=uuid4(),
                            pending_object_key=committed_key,
                            status="in_progress",
                            expires_at=datetime.now(UTC) - timedelta(seconds=30),
                        )
                    )
                    await s.commit()
                r_st, r_resp = await normal_svc.reconcile_reservation(
                    workspace_id=ws_id, user_id=u_a, idempotency_key=post_ver_idem
                )
                assert r_st == "committed"
                assert r_resp is not None
                assert r_resp.dataset_version_id == committed_ver_id
                assert real_storage.exists(StorageObjectKey.parse(committed_key))
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_ambiguous_commit_and_compensation_failure_safety(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """Verify ambiguous commit NEVER deletes committed/unknown objects across restarts."""
    storage_root = tmp_path / "storage_ambig"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root)
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"amb_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                ws_id = ws_ctx.workspace_id
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )

                # Case A: PostgreSQL COMMIT succeeds, THEN client receives ConnectionResetError.
                # Object MUST be preserved and DatasetVersion MUST stay readable!
                orig_commit = AsyncSession.commit
                drop_next_commit = {"flag": False}

                async def commit_then_drop(self_s: AsyncSession) -> None:
                    await orig_commit(self_s)
                    if drop_next_commit["flag"]:
                        drop_next_commit["flag"] = False
                        raise ConnectionResetError("simulated drop right after PG commit")

                # Trigger drop ONLY on Stage 3 (the 4th commit for an idempotent upload).
                commit_counter = {"n": 0}

                async def commit_drop_on_n(self_s: AsyncSession) -> None:
                    commit_counter["n"] += 1
                    await orig_commit(self_s)
                    if commit_counter["n"] == 4:
                        raise ConnectionResetError("simulated drop right after PG commit")

                ambig_key = f"ambig-ok-{uuid4().hex[:10]}"
                ambig_bytes = b"id,name\n1,survive\n"
                with patch.object(AsyncSession, "commit", commit_drop_on_n):
                    out_a = await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="Survive Drop"),
                        raw_filename="survive.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=ambig_key,
                        chunks=_bytes_stream(ambig_bytes),
                    )
                assert out_a.response.version_number == 1
                async with mgr.session_factory() as s:
                    ver = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == out_a.response.dataset_version_id
                            )
                        )
                    ).scalar_one()
                    assert ver.raw_storage_key is not None
                    with storage.open_read(
                        StorageObjectKey.parse(ver.raw_storage_key),
                        expected_sha256=hashlib.sha256(ambig_bytes).hexdigest(),
                    ) as fh:
                        assert fh.read() == ambig_bytes

                # Retrying after confirmed ambiguous commit returns exact replay, 0 extra blobs.
                blobs_after_a = _count_storage_files(storage_root)[0]
                retry_a = await svc.upload_new_dataset(
                    workspace_context=ws_ctx,
                    dataset_input=DatasetCreateInput(name="Survive Drop"),
                    raw_filename="survive.csv",
                    raw_content_type="text/csv",
                    raw_idempotency_key=ambig_key,
                    chunks=_bytes_stream(ambig_bytes),
                )
                assert retry_a.replayed is True
                assert retry_a.response.dataset_version_id == out_a.response.dataset_version_id
                assert _count_storage_files(storage_root)[0] == blobs_after_a

                # Case B: Commit fails BEFORE server-side commit -> object IS deleted!
                fail_counter = {"n": 0}

                async def commit_fail_before(self_s: AsyncSession) -> None:
                    fail_counter["n"] += 1
                    if fail_counter["n"] == 4:
                        raise ConnectionError("simulated fail before PG commit")
                    await orig_commit(self_s)

                before_b_blobs = _count_storage_files(storage_root)[0]
                fail_key = f"fail-pre-{uuid4().hex[:10]}"
                with (
                    patch.object(AsyncSession, "commit", commit_fail_before),
                    pytest.raises(ConnectionError),
                ):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="Fail Before"),
                        raw_filename="fail.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=fail_key,
                        chunks=_bytes_stream(b"id,v\n1,gone\n"),
                    )
                assert _count_storage_files(storage_root)[0] == before_b_blobs
                async with mgr.session_factory() as s:
                    fr = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.idempotency_key == fail_key
                            )
                        )
                    ).scalar_one()
                    assert fr.status == "failed"
                    assert fr.pending_object_key is None

                # Case C: Verification query ALSO fails after ambiguous commit -> 503,
                # object PRESERVED, and a brand-new service instance ("process restart") recovers!
                c_counter = {"n": 0}

                async def commit_drop_c(self_s: AsyncSession) -> None:
                    c_counter["n"] += 1
                    await orig_commit(self_s)
                    if c_counter["n"] == 4:
                        raise ConnectionResetError("connection lost on commit")

                before_c_blobs = _count_storage_files(storage_root)[0]
                c_key = f"uncert-{uuid4().hex[:10]}"
                with (
                    patch.object(AsyncSession, "commit", commit_drop_c),
                    patch.object(
                        svc,
                        "_find_committed_version_by_key",
                        new=AsyncMock(side_effect=RuntimeError("db unreachable during verify")),
                    ),
                    pytest.raises(UploadCommitUncertainError),
                ):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="Uncertain"),
                        raw_filename="uncertain.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=c_key,
                        chunks=_bytes_stream(b"id,v\n1,keep\n"),
                    )
                # Blob MUST be preserved!
                assert _count_storage_files(storage_root)[0] == before_c_blobs + 1

                # Simulate API process restart with a brand-new DatasetUploadService instance.
                restarted_svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )
                rc_status, rc_resp = await restarted_svc.reconcile_reservation(
                    workspace_id=ws_id, user_id=u_a, idempotency_key=c_key
                )
                assert rc_status == "committed"
                assert rc_resp is not None
                assert _count_storage_files(storage_root)[0] == before_c_blobs + 1

                # Case D: Compensation delete fails -> pending_object_key preserved &
                # status='reconciliation_required'.
                d_key = f"del-fail-{uuid4().hex[:10]}"
                with (
                    patch.object(
                        DatasetRegistryService,
                        "create_version",
                        new=AsyncMock(side_effect=RuntimeError("registration crash")),
                    ),
                    patch.object(
                        storage,
                        "delete_object",
                        side_effect=StorageDeleteError("disk read-only"),
                    ),
                    pytest.raises(RuntimeError, match="registration crash"),
                ):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="DelFail"),
                        raw_filename="delfail.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=d_key,
                        chunks=_bytes_stream(b"id,v\n1,stuck\n"),
                    )
                async with mgr.session_factory() as s:
                    dr = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.idempotency_key == d_key
                            )
                        )
                    ).scalar_one()
                    assert dr.status == "reconciliation_required"
                    assert dr.last_error_code == "COMPENSATION_DELETE_FAILED"
                    assert dr.pending_object_key is not None
                    stuck_key = dr.pending_object_key
                # Manual recovery after disk recovers deletes the orphan safely.
                st_d, _ = await restarted_svc.reconcile_reservation(
                    workspace_id=ws_id, user_id=u_a, idempotency_key=d_key
                )
                assert st_d == "deleted"
                assert not storage.exists(StorageObjectKey.parse(stuck_key))
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_fingerprint_helper_sanity() -> None:
    """Keep compute_upload_request_fingerprint regression check co-located."""
    fp1 = compute_upload_request_fingerprint(
        operation_type="create_version",
        target_dataset_id=None,
        name=None,
        description=None,
        tags=None,
        original_filename="a.csv",
        file_format=DatasetFileFormat.CSV,
        file_size_bytes=5,
        file_sha256="0" * 64,
    )
    assert len(fp1) == 64


def test_commit_verifier_waits_for_tx3_lock_and_handles_all_outcomes(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """Round 2 P1: verifier acquires FOR UPDATE first and waits for TX3 resolution."""
    storage_root = tmp_path / "storage_race"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root, UPLOAD_VERIFY_LOCK_TIMEOUT_MS=250)
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"race_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                ws_id = ws_ctx.workspace_id
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )
                # Use a generous lock timeout for cases A & B so verifier waits cleanly.
                wait_settings = _settings(storage_root, UPLOAD_VERIFY_LOCK_TIMEOUT_MS=5000)
                wait_svc = _build_service(
                    settings=wait_settings, storage=storage, mgr=mgr, redis_client=redis_client
                )

                async def _seed_attempt(data: bytes) -> tuple[UUID, UUID, StorageObjectMetadata]:
                    obj_key = StorageObjectKey.generate()
                    meta = storage.put_object(iter([data]), key=obj_key, content_type="text/csv")
                    res_id = uuid4()
                    tok = uuid4()
                    now = datetime.now(UTC)
                    async with session_scope(mgr.session_factory) as s:
                        s.add(
                            UploadIdempotencyKey(
                                id=res_id,
                                workspace_id=ws_id,
                                user_id=u_a,
                                idempotency_key=None,
                                is_client_idempotent=False,
                                operation_type="create_dataset",
                                target_dataset_id=None,
                                pre_stream_fingerprint="1" * 64,
                                request_fingerprint="2" * 64,
                                reservation_token=tok,
                                pending_object_key=meta.key.value,
                                expected_sha256=meta.sha256,
                                expected_size_bytes=meta.size_bytes,
                                status="in_progress",
                                created_at=now,
                                updated_at=now,
                                expires_at=now + timedelta(minutes=5),
                            )
                        )
                        await s.commit()
                    return res_id, tok, meta

                # Case A: TX3 holds lock, verifier WAITS, TX3 commits -> object preserved!
                data_a = b"id,v\n1,tx3commit\n"
                res_a, tok_a, meta_a = await _seed_attempt(data_a)
                tx3_locked = asyncio.Event()
                tx3_release = asyncio.Event()

                async def hold_tx3_commit() -> UUID:
                    async with mgr.session_factory() as tx3:
                        await tx3.execute(
                            select(UploadIdempotencyKey)
                            .where(UploadIdempotencyKey.id == res_a)
                            .with_for_update()
                        )
                        ds = Dataset(
                            workspace_id=ws_id,
                            created_by=u_a,
                            name="RaceCommit",
                            tags=[],
                            status="active",
                        )
                        tx3.add(ds)
                        await tx3.flush()
                        ver = DatasetVersion(
                            dataset_id=ds.id,
                            workspace_id=ws_id,
                            version_number=1,
                            original_filename="race.csv",
                            file_format="csv",
                            raw_storage_key=meta_a.key.value,
                            file_size_bytes=meta_a.size_bytes,
                            sha256=meta_a.sha256,
                            status="uploaded",
                        )
                        tx3.add(ver)
                        await tx3.flush()
                        tx3_locked.set()
                        await tx3_release.wait()
                        await tx3.commit()
                        return ver.id

                tx3_task = asyncio.create_task(hold_tx3_commit())
                await asyncio.wait_for(tx3_locked.wait(), timeout=5.0)
                verify_task = asyncio.create_task(
                    wait_svc._verify_commit_outcome_after_exception(
                        workspace_id=ws_id,
                        user_id=u_a,
                        stored_meta=meta_a,
                        reservation_id=res_a,
                        reservation_token=tok_a,
                        final_fingerprint="2" * 64,
                        original_exc=ConnectionResetError("drop"),
                    )
                )
                await asyncio.sleep(0.2)
                assert not verify_task.done(), "Verifier MUST wait for TX3 lock!"
                tx3_release.set()
                ver_id_a = await tx3_task
                out_a = await asyncio.wait_for(verify_task, timeout=5.0)
                assert out_a.response.dataset_version_id == ver_id_a
                assert storage.exists(meta_a.key)

                # Case B: TX3 holds lock, verifier WAITS, TX3 rolls back -> object deleted!
                data_b = b"id,v\n1,tx3rollback\n"
                res_b, tok_b, meta_b = await _seed_attempt(data_b)
                b_locked = asyncio.Event()
                b_release = asyncio.Event()

                async def hold_tx3_rollback() -> None:
                    async with mgr.session_factory() as tx3:
                        await tx3.execute(
                            select(UploadIdempotencyKey)
                            .where(UploadIdempotencyKey.id == res_b)
                            .with_for_update()
                        )
                        b_locked.set()
                        await b_release.wait()
                        await tx3.rollback()

                tx3_b = asyncio.create_task(hold_tx3_rollback())
                await asyncio.wait_for(b_locked.wait(), timeout=5.0)
                verify_b = asyncio.create_task(
                    wait_svc._verify_commit_outcome_after_exception(
                        workspace_id=ws_id,
                        user_id=u_a,
                        stored_meta=meta_b,
                        reservation_id=res_b,
                        reservation_token=tok_b,
                        final_fingerprint="2" * 64,
                        original_exc=ConnectionError("pre-commit drop"),
                    )
                )
                await asyncio.sleep(0.2)
                assert not verify_b.done(), "Verifier MUST wait for TX3 rollback!"
                assert storage.exists(meta_b.key)
                b_release.set()
                await tx3_b
                with pytest.raises(ConnectionError):
                    await asyncio.wait_for(verify_b, timeout=5.0)
                assert not storage.exists(meta_b.key)

                # Case C: Lock timeout (250ms) -> 503 uncertain & object PRESERVED!
                data_c = b"id,v\n1,locktimeout\n"
                res_c, tok_c, meta_c = await _seed_attempt(data_c)
                c_locked = asyncio.Event()
                c_release = asyncio.Event()

                async def hold_too_long() -> None:
                    async with mgr.session_factory() as tx3:
                        await tx3.execute(
                            select(UploadIdempotencyKey)
                            .where(UploadIdempotencyKey.id == res_c)
                            .with_for_update()
                        )
                        c_locked.set()
                        await c_release.wait()
                        await tx3.rollback()

                tx3_c = asyncio.create_task(hold_too_long())
                await asyncio.wait_for(c_locked.wait(), timeout=5.0)
                with pytest.raises(UploadCommitUncertainError):
                    await svc._verify_commit_outcome_after_exception(
                        workspace_id=ws_id,
                        user_id=u_a,
                        stored_meta=meta_c,
                        reservation_id=res_c,
                        reservation_token=tok_c,
                        final_fingerprint="2" * 64,
                        original_exc=ConnectionResetError("drop"),
                    )
                assert storage.exists(meta_c.key)
                c_release.set()
                await tx3_c
                # While lease is still active, reconciliation MUST NOT delete the object!
                st_active, _ = await wait_svc.reconcile_attempt(
                    workspace_id=ws_id, attempt_id=res_c
                )
                assert st_active == "active"
                assert storage.exists(meta_c.key)
                # Once lease expires, recovery safely cleans up the unreferenced orphan.
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.upload_idempotency_keys "
                            "SET expires_at = now() - interval '10 seconds' WHERE id = :id"
                        ),
                        {"id": res_c},
                    )
                st_c, _ = await wait_svc.reconcile_attempt(workspace_id=ws_id, attempt_id=res_c)
                assert st_c == "deleted"
                assert not storage.exists(meta_c.key)
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_unkeyed_upload_durable_recovery_lifecycle(migrated_upload_db: str, tmp_path: Path) -> None:
    """Round 2 P1: uploads WITHOUT Idempotency-Key get durable recovery tracking."""
    storage_root = tmp_path / "storage_unkeyed"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root)
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"unk_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                ws_id = ws_ctx.workspace_id
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )

                # 1. Successful unkeyed upload persists is_client_idempotent=False, key=NULL.
                out1 = await svc.upload_new_dataset(
                    workspace_context=ws_ctx,
                    dataset_input=DatasetCreateInput(name="UnkeyedOK"),
                    raw_filename="u1.csv",
                    raw_content_type="text/csv",
                    raw_idempotency_key=None,
                    chunks=_bytes_stream(b"id,v\n1,ok\n"),
                )
                async with mgr.session_factory() as s:
                    rows = list(
                        (
                            await s.execute(
                                select(UploadIdempotencyKey).where(
                                    UploadIdempotencyKey.workspace_id == ws_id,
                                    UploadIdempotencyKey.is_client_idempotent.is_(False),
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert len(rows) == 1
                    assert rows[0].idempotency_key is None
                    assert rows[0].status == "completed"
                    assert rows[0].response_version_id == out1.response.dataset_version_id

                # 2. Unkeyed upload failing before storage publication marks failed & clears key.
                async def broken() -> AsyncIterator[bytes]:
                    yield b"id,v\n"
                    raise RuntimeError("mid-stream abort")

                with pytest.raises(UploadInterruptedError):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="UnkeyedFail"),
                        raw_filename="uf.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=None,
                        chunks=broken(),
                    )
                async with mgr.session_factory() as s:
                    failed_rows = list(
                        (
                            await s.execute(
                                select(UploadIdempotencyKey).where(
                                    UploadIdempotencyKey.workspace_id == ws_id,
                                    UploadIdempotencyKey.status == "failed",
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert len(failed_rows) == 1
                    assert failed_rows[0].pending_object_key is None

                # 3. Unkeyed upload with COMMIT success then client exception preserves object.
                orig_commit = AsyncSession.commit
                cnt = {"n": 0}

                async def drop_on_4(self_s: AsyncSession) -> None:
                    cnt["n"] += 1
                    await orig_commit(self_s)
                    if cnt["n"] == 4:
                        raise ConnectionResetError("unkeyed post-commit drop")

                with patch.object(AsyncSession, "commit", drop_on_4):
                    out_drop = await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="UnkeyedDrop"),
                        raw_filename="ud.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=None,
                        chunks=_bytes_stream(b"id,v\n1,keep\n"),
                    )
                assert out_drop.response.version_number == 1

                # 4. Unkeyed upload with unknown COMMIT + unavailable verify DB -> 503,
                #    blob preserved, brand-new service instance recovers via reconcile_attempt!
                cnt2 = {"n": 0}

                async def drop_on_4_again(self_s: AsyncSession) -> None:
                    cnt2["n"] += 1
                    await orig_commit(self_s)
                    if cnt2["n"] == 4:
                        raise ConnectionResetError("drop")

                blobs_before = _count_storage_files(storage_root)[0]
                with (
                    patch.object(AsyncSession, "commit", drop_on_4_again),
                    patch.object(
                        svc,
                        "_find_committed_version_by_key",
                        new=AsyncMock(side_effect=RuntimeError("verify db down")),
                    ),
                    pytest.raises(UploadCommitUncertainError),
                ):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="UnkeyedUncertain"),
                        raw_filename="uu.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=None,
                        chunks=_bytes_stream(b"id,v\n1,recover\n"),
                    )
                assert _count_storage_files(storage_root)[0] == blobs_before + 1
                async with mgr.session_factory() as s:
                    stuck = (
                        await s.execute(
                            select(UploadIdempotencyKey)
                            .where(
                                UploadIdempotencyKey.workspace_id == ws_id,
                                UploadIdempotencyKey.is_client_idempotent.is_(False),
                            )
                            .order_by(UploadIdempotencyKey.created_at.desc())
                            .limit(1)
                        )
                    ).scalar_one()
                    stuck_id = stuck.id
                    assert stuck.status == "completed"
                    assert stuck.pending_object_key is None
                    assert stuck.response_version_id is not None
                    ver_obj = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == stuck.response_version_id
                            )
                        )
                    ).scalar_one()
                    assert ver_obj.raw_storage_key is not None
                    assert storage.exists(StorageObjectKey.parse(ver_obj.raw_storage_key))

                restarted = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )
                r_st, r_resp = await restarted.reconcile_attempt(
                    workspace_id=ws_id, attempt_id=stuck_id
                )
                assert r_st == "committed"
                assert r_resp is not None
                assert _count_storage_files(storage_root)[0] == blobs_before + 1
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_active_upload_lease_renewal_and_fencing(migrated_upload_db: str, tmp_path: Path) -> None:
    """Round 2 P2: active upload renews its lease; stale fencing token aborts safely."""
    storage_root = tmp_path / "storage_lease"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(
            storage_root,
            UPLOAD_IDEMPOTENCY_STALE_SECONDS=30,
            UPLOAD_LEASE_RENEW_INTERVAL_SECONDS=0.1,
        )
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"lease_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )

                # 1. Slow stream triggers heartbeat renewal and blocks duplicate reclaim.
                key_ok = f"lease-ok-{uuid4().hex[:10]}"
                first_chunk_sent = asyncio.Event()

                async def slow_stream() -> AsyncIterator[bytes]:
                    yield b"id,v\n1,a\n"
                    first_chunk_sent.set()
                    await asyncio.sleep(0.35)  # spans multiple 0.1s heartbeat renewals
                    yield b"2,b\n"

                t1 = asyncio.create_task(
                    svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="LeaseOK"),
                        raw_filename="lease.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=key_ok,
                        chunks=slow_stream(),
                    )
                )
                await asyncio.wait_for(first_chunk_sent.wait(), timeout=5.0)
                # Duplicate while active cannot reclaim!
                with pytest.raises(UploadInProgressError):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="LeaseOK"),
                        raw_filename="lease.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=key_ok,
                        chunks=_bytes_stream(b"id,v\n1,a\n2,b\n"),
                    )
                out = await asyncio.wait_for(t1, timeout=10.0)
                assert out.response.version_number == 1

                # 2. Fencing: if another owner replaces reservation_token mid-stream,
                #    heartbeat detects loss, aborts upload, and leaves new owner untouched!
                key_fence = f"lease-fn-{uuid4().hex[:10]}"
                fence_started = asyncio.Event()
                new_owner_token = uuid4()

                async def fenced_stream() -> AsyncIterator[bytes]:
                    yield b"id,v\n1,old\n"
                    fence_started.set()
                    await asyncio.sleep(1.5)
                    yield b"2,should_not_finish\n"

                t_stale = asyncio.create_task(
                    svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="Fenced"),
                        raw_filename="f.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=key_fence,
                        chunks=fenced_stream(),
                    )
                )
                await asyncio.wait_for(fence_started.wait(), timeout=5.0)
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.upload_idempotency_keys "
                            "SET reservation_token = :nt WHERE idempotency_key = :k"
                        ),
                        {"nt": new_owner_token, "k": key_fence},
                    )
                with pytest.raises(UploadInProgressError):
                    await asyncio.wait_for(t_stale, timeout=5.0)
                async with mgr.session_factory() as s:
                    row = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.idempotency_key == key_fence
                            )
                        )
                    ).scalar_one()
                    assert row.reservation_token == new_owner_token
                    assert row.status == "in_progress"
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_migration_downgrade_refuses_active_and_unresolved_rows(
    migrated_upload_db: str,
) -> None:
    """Round 2 P2: 0010 and 0009 downgrades MUST refuse to silently delete unsafe rows."""

    async def scenario() -> None:
        cfg = _alembic_cfg(migrated_upload_db)
        mgr = DatabaseManager.from_settings(
            Settings(
                _env_file=None,
                APP_ENV=AppEnv.TEST,
                DATABASE_URL=migrated_upload_db,
            )
        )
        uid = uuid4()
        ws_id = uuid4()
        try:
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO public.users (id, email_normalized, password_hash, locale) "
                        "VALUES (:u, :e, 'argon2-placeholder', 'en')"
                    ),
                    {"u": uid, "e": f"mig_{uuid4().hex[:8]}@example.com"},
                )
                await conn.execute(
                    text(
                        "INSERT INTO public.workspaces "
                        "(id, owner_user_id, workspace_type, name) "
                        "VALUES (:w, :u, 'personal', 'MigWS')"
                    ),
                    {"w": ws_id, "u": uid},
                )
                # Insert unkeyed row -> 0010 downgrade MUST raise!
                await conn.execute(
                    text(
                        "INSERT INTO public.upload_idempotency_keys "
                        "(id, workspace_id, user_id, idempotency_key, is_client_idempotent, "
                        " operation_type, pre_stream_fingerprint, request_fingerprint, "
                        " status, expires_at) "
                        "VALUES (:id, :w, :u, NULL, false, 'create_dataset', :f, NULL, "
                        " 'in_progress', now() + interval '5 minutes')"
                    ),
                    {"id": uuid4(), "w": ws_id, "u": uid, "f": "a" * 64},
                )

            with pytest.raises(RuntimeError, match="Refusing to downgrade 0010"):
                await asyncio.to_thread(command.downgrade, cfg, "0009_harden_upload_idempotency")

            # Remove unkeyed row, insert active keyed row -> 0010 succeeds, 0009 MUST raise!
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM public.upload_idempotency_keys WHERE workspace_id = :w"),
                    {"w": ws_id},
                )
                await conn.execute(
                    text(
                        "INSERT INTO public.upload_idempotency_keys "
                        "(id, workspace_id, user_id, idempotency_key, is_client_idempotent, "
                        " operation_type, pre_stream_fingerprint, request_fingerprint, "
                        " status, expires_at) "
                        "VALUES (:id, :w, :u, 'active-key-1', true, 'create_dataset', :f, NULL, "
                        " 'in_progress', now() + interval '5 minutes')"
                    ),
                    {"id": uuid4(), "w": ws_id, "u": uid, "f": "b" * 64},
                )

            await asyncio.to_thread(command.downgrade, cfg, "0009_harden_upload_idempotency")
            with pytest.raises(RuntimeError, match="Refusing to downgrade 0009"):
                await asyncio.to_thread(command.downgrade, cfg, "0008_create_upload_idempotency")

            # Switch row to reconciliation_required -> 0009 MUST still raise!
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.upload_idempotency_keys "
                        "SET status = 'reconciliation_required', request_fingerprint = :f "
                        "WHERE workspace_id = :w"
                    ),
                    {"w": ws_id, "f": "c" * 64},
                )
            with pytest.raises(RuntimeError, match="Refusing to downgrade 0009"):
                await asyncio.to_thread(command.downgrade, cfg, "0008_create_upload_idempotency")

            # Mark representable completed row -> clean downgrade 0009 -> 0008 -> upgrade head!
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.upload_idempotency_keys "
                        "SET status = 'completed', pending_object_key = NULL "
                        "WHERE workspace_id = :w"
                    ),
                    {"w": ws_id},
                )
            await asyncio.to_thread(command.downgrade, cfg, "0008_create_upload_idempotency")
            await asyncio.to_thread(command.upgrade, cfg, "head")
        finally:
            async with mgr.engine.begin() as conn:
                await conn.execute(text("DELETE FROM public.users WHERE id = :u"), {"u": uid})
            await mgr.dispose()

    _run(scenario())


def test_heartbeat_extends_db_expires_at_and_blocks_reclaim(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """Round 3 P2: heartbeat extends PostgreSQL expires_at past initial lease expiry."""
    storage_root = tmp_path / "storage_hb"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(
            storage_root,
            UPLOAD_IDEMPOTENCY_STALE_SECONDS=30,
            UPLOAD_LEASE_RENEW_INTERVAL_SECONDS=0.1,
        )
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"hb_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )
                idem_key = f"hb-ext-{uuid4().hex[:10]}"
                chunk_sent = asyncio.Event()
                allow_finish = asyncio.Event()

                async def controlled_stream() -> AsyncIterator[bytes]:
                    yield b"id,v\n1,start\n"
                    chunk_sent.set()
                    await allow_finish.wait()
                    yield b"2,end\n"

                upload_task = asyncio.create_task(
                    svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="HBExtend"),
                        raw_filename="hb.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=idem_key,
                        chunks=controlled_stream(),
                    )
                )
                await asyncio.wait_for(chunk_sent.wait(), timeout=5.0)

                # Shorten expires_at deterministically to now + 0.4s (simulating imminent expiry).
                short_initial = datetime.now(UTC) + timedelta(milliseconds=400)
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.upload_idempotency_keys "
                            "SET expires_at = :exp WHERE idempotency_key = :k"
                        ),
                        {"exp": short_initial, "k": idem_key},
                    )

                # Wait past the shortened initial expiration while heartbeat keeps renewing.
                await asyncio.sleep(0.55)
                assert datetime.now(UTC) > short_initial
                async with mgr.session_factory() as s:
                    row = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.idempotency_key == idem_key
                            )
                        )
                    ).scalar_one()
                    assert row.status == "in_progress"
                    assert row.expires_at > short_initial + timedelta(seconds=10)

                # Concurrent retry during renewed lease MUST return UPLOAD_IN_PROGRESS.
                with pytest.raises(UploadInProgressError):
                    await svc.upload_new_dataset(
                        workspace_context=ws_ctx,
                        dataset_input=DatasetCreateInput(name="HBExtend"),
                        raw_filename="hb.csv",
                        raw_content_type="text/csv",
                        raw_idempotency_key=idem_key,
                        chunks=_bytes_stream(b"id,v\n1,start\n2,end\n"),
                    )

                allow_finish.set()
                out = await asyncio.wait_for(upload_task, timeout=10.0)
                assert out.response.version_number == 1
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_reconcile_respects_lease_expiry_and_fencing(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """Round 3 P2: active attempts are protected; expired/reconciliation_required clean safely."""
    storage_root = tmp_path / "storage_elig"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root)
        app = create_app(settings)
        storage = create_storage_backend(settings)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"elg_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                ws_id = ws_ctx.workspace_id
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )
                restarted = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )

                async def _seed(
                    *,
                    key: str | None,
                    status: str,
                    expires_delta: timedelta,
                    data: bytes = b"id,v\n1,x\n",
                ) -> tuple[UUID, UUID, StorageObjectMetadata]:
                    obj_key = StorageObjectKey.generate()
                    meta = storage.put_object(iter([data]), key=obj_key, content_type="text/csv")
                    rid = uuid4()
                    tok = uuid4()
                    now = datetime.now(UTC)
                    async with session_scope(mgr.session_factory) as s:
                        s.add(
                            UploadIdempotencyKey(
                                id=rid,
                                workspace_id=ws_id,
                                user_id=u_a,
                                idempotency_key=key,
                                is_client_idempotent=key is not None,
                                operation_type="create_dataset",
                                target_dataset_id=None,
                                pre_stream_fingerprint="1" * 64,
                                request_fingerprint="2" * 64,
                                reservation_token=tok,
                                pending_object_key=meta.key.value,
                                expected_sha256=meta.sha256,
                                expected_size_bytes=meta.size_bytes,
                                status=status,
                                created_at=now,
                                updated_at=now,
                                expires_at=now + expires_delta,
                            )
                        )
                        await s.commit()
                    return rid, tok, meta

                # 1. Active unkeyed attempt: MUST return "active" & preserve object + pending key.
                r1, _t1, m1 = await _seed(
                    key=None, status="in_progress", expires_delta=timedelta(minutes=5)
                )
                st1, resp1 = await svc.reconcile_attempt(workspace_id=ws_id, attempt_id=r1)
                assert (st1, resp1) == ("active", None)
                assert storage.exists(m1.key)
                async with mgr.session_factory() as s:
                    row1 = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(UploadIdempotencyKey.id == r1)
                        )
                    ).scalar_one()
                    assert row1.pending_object_key == m1.key.value

                # 2. Active keyed attempt: same protection.
                k2 = f"act-k-{uuid4().hex[:10]}"
                _r2, _t2, m2 = await _seed(
                    key=k2, status="in_progress", expires_delta=timedelta(minutes=5)
                )
                st2, resp2 = await svc.reconcile_reservation(
                    workspace_id=ws_id, user_id=u_a, idempotency_key=k2
                )
                assert (st2, resp2) == ("active", None)
                assert storage.exists(m2.key)

                # 3. Fencing token mismatch: stale owner MUST NOT touch row or object.
                st_f, resp_f = await svc.reconcile_attempt(
                    workspace_id=ws_id, attempt_id=r1, expected_reservation_token=uuid4()
                )
                assert (st_f, resp_f) == ("fencing_mismatch", None)
                assert storage.exists(m1.key)

                # 4. Expired unkeyed orphan: safely deleted by restarted service.
                r4, _t4, m4 = await _seed(
                    key=None, status="in_progress", expires_delta=timedelta(seconds=-30)
                )
                st4, _ = await restarted.reconcile_attempt(workspace_id=ws_id, attempt_id=r4)
                assert st4 == "deleted"
                assert not storage.exists(m4.key)

                # 5. Expired keyed orphan: safely deleted by restarted service.
                k5 = f"exp-k-{uuid4().hex[:10]}"
                _r5, _t5, m5 = await _seed(
                    key=k5, status="in_progress", expires_delta=timedelta(seconds=-30)
                )
                st5, _ = await restarted.reconcile_reservation(
                    workspace_id=ws_id, user_id=u_a, idempotency_key=k5
                )
                assert st5 == "deleted"
                assert not storage.exists(m5.key)

                # 6. reconciliation_required with no DatasetVersion: eligible for cleanup.
                r6, _t6, m6 = await _seed(
                    key=None,
                    status="reconciliation_required",
                    expires_delta=timedelta(minutes=5),
                )
                st6, _ = await restarted.reconcile_attempt(workspace_id=ws_id, attempt_id=r6)
                assert st6 == "deleted"
                assert not storage.exists(m6.key)

                # 7. Active attempt that HAS a committed DatasetVersion: preserved & completed!
                r7, _t7, m7 = await _seed(
                    key=None, status="in_progress", expires_delta=timedelta(minutes=5)
                )
                async with session_scope(mgr.session_factory) as s:
                    ds = Dataset(
                        workspace_id=ws_id, created_by=u_a, name="RecCom", tags=[], status="active"
                    )
                    s.add(ds)
                    await s.flush()
                    ver = DatasetVersion(
                        dataset_id=ds.id,
                        workspace_id=ws_id,
                        version_number=1,
                        original_filename="rc.csv",
                        file_format="csv",
                        raw_storage_key=m7.key.value,
                        file_size_bytes=m7.size_bytes,
                        sha256=m7.sha256,
                        status="uploaded",
                    )
                    s.add(ver)
                    await s.commit()
                    ver_id = ver.id
                st7, resp7 = await restarted.reconcile_attempt(workspace_id=ws_id, attempt_id=r7)
                assert st7 == "committed"
                assert resp7 is not None and resp7.dataset_version_id == ver_id
                assert storage.exists(m7.key)
                async with mgr.session_factory() as s:
                    row7 = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(UploadIdempotencyKey.id == r7)
                        )
                    ).scalar_one()
                    assert row7.status == "completed"
                    assert row7.pending_object_key is None
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())


def test_migration_downgrade_with_real_completed_uploads(
    migrated_upload_db: str, tmp_path: Path
) -> None:
    """Round 3 P2: test 0010/0009 downgrade against real production-created completed rows."""
    storage_root = tmp_path / "storage_migreal"
    storage_root.mkdir()

    async def scenario() -> None:
        await _clear_rate_limits()
        settings = _settings(storage_root)
        app = create_app(settings)
        storage = create_storage_backend(settings)
        cfg = _alembic_cfg(migrated_upload_db)
        created_users: list[UUID] = []

        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            redis_client: Redis = app.state.redis_manager.client
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport, base_url="http://testserver"
                ) as c:
                    u_a, _tok = await _register_user(c, f"mreal_{uuid4().hex[:8]}@example.com")
                    created_users.append(u_a)

                ws_ctx = await _load_workspace_context(mgr, u_a)
                svc = _build_service(
                    settings=settings, storage=storage, mgr=mgr, redis_client=redis_client
                )

                # 1. Real completed KEYED upload clears pending_object_key and preserves blob ref.
                keyed_key = f"mig-key-{uuid4().hex[:10]}"
                keyed_data = b"id,v\n1,keyed\n"
                out_k = await svc.upload_new_dataset(
                    workspace_context=ws_ctx,
                    dataset_input=DatasetCreateInput(name="MigKeyed"),
                    raw_filename="mk.csv",
                    raw_content_type="text/csv",
                    raw_idempotency_key=keyed_key,
                    chunks=_bytes_stream(keyed_data),
                )
                async with mgr.session_factory() as s:
                    k_row = (
                        await s.execute(
                            select(UploadIdempotencyKey).where(
                                UploadIdempotencyKey.idempotency_key == keyed_key
                            )
                        )
                    ).scalar_one()
                    assert k_row.status == "completed"
                    assert k_row.pending_object_key is None
                    assert k_row.request_fingerprint is not None
                    k_ver = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == out_k.response.dataset_version_id
                            )
                        )
                    ).scalar_one()
                    assert k_ver.raw_storage_key is not None
                    k_blob_key = StorageObjectKey.parse(k_ver.raw_storage_key)

                # Downgrade 0010 -> 0009 -> 0008 MUST succeed cleanly on real completed keyed row!
                await asyncio.to_thread(command.downgrade, cfg, "0009_harden_upload_idempotency")
                await asyncio.to_thread(command.downgrade, cfg, "0008_create_upload_idempotency")
                await asyncio.to_thread(command.upgrade, cfg, "head")
                assert storage.exists(k_blob_key)

                # Replay still works after downgrade/upgrade round-trip!
                replay_k = await svc.upload_new_dataset(
                    workspace_context=ws_ctx,
                    dataset_input=DatasetCreateInput(name="MigKeyed"),
                    raw_filename="mk.csv",
                    raw_content_type="text/csv",
                    raw_idempotency_key=keyed_key,
                    chunks=_bytes_stream(keyed_data),
                )
                assert replay_k.replayed is True
                assert replay_k.response.dataset_version_id == out_k.response.dataset_version_id

                # 2. Real completed UNKEYED upload intentionally blocks 0010 -> 0009 downgrade
                #    because idempotency_key IS NULL cannot be represented in 0009!
                out_u = await svc.upload_new_dataset(
                    workspace_context=ws_ctx,
                    dataset_input=DatasetCreateInput(name="MigUnkeyed"),
                    raw_filename="mu.csv",
                    raw_content_type="text/csv",
                    raw_idempotency_key=None,
                    chunks=_bytes_stream(b"id,v\n1,unkeyed\n"),
                )
                with pytest.raises(RuntimeError, match="Refusing to downgrade 0010"):
                    await asyncio.to_thread(
                        command.downgrade, cfg, "0009_harden_upload_idempotency"
                    )

                # Verify unkeyed version and storage blob remain intact after refused downgrade.
                async with mgr.session_factory() as s:
                    u_ver = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == out_u.response.dataset_version_id
                            )
                        )
                    ).scalar_one()
                    assert u_ver.raw_storage_key is not None
                    assert storage.exists(StorageObjectKey.parse(u_ver.raw_storage_key))
            finally:
                await _clear_rate_limits()
                await _cleanup_users(mgr, created_users)

    _run(scenario())
