"""Real PostgreSQL 18 + Redis 8 + LocalFilesystemStorageBackend upload tests (TASK 2.2)."""

import asyncio
import hashlib
import os
import sys
from collections.abc import Coroutine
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

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.infrastructure.storage import LocalFilesystemStorageBackend
from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat
from autonomous_data_analyst.modules.datasets.idempotency import UploadIdempotencyKey
from autonomous_data_analyst.modules.datasets.models import Dataset, DatasetVersion
from autonomous_data_analyst.modules.datasets.upload_validation import (
    compute_upload_request_fingerprint,
)
from autonomous_data_analyst.ports.storage import StorageObjectKey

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
        "STORAGE_MAX_OBJECT_SIZE_BYTES": 65_536,
        "STORAGE_CHUNK_SIZE_BYTES": 8192,
        "UPLOAD_MULTIPART_OVERHEAD_BYTES": 65_536,
        "UPLOAD_RATE_LIMIT_PER_WORKSPACE": 100,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _alembic_cfg(url: str) -> Config:
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    return Config(str(API_ROOT / "alembic.ini"))


async def _clear_rate_limits() -> None:
    assert TEST_REDIS_URL is not None
    async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
        for pattern in ("ada:rl:auth:*", "ada:rl:datasets:*"):
            keys = [k async for k in rc.scan_iter(pattern)]
            if keys:
                await rc.delete(*keys)


async def _register_and_login(client: httpx.AsyncClient, email: str) -> tuple[UUID, str]:
    reg = await client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": VALID_PASSWORD, "locale": "en"},
    )
    assert reg.status_code == 201, reg.text
    user_id = UUID(reg.json()["data"]["id"])
    login = await client.post(
        "/api/v1/auth/login",
        json={"email": email, "password": VALID_PASSWORD},
    )
    assert login.status_code == 200, login.text
    return user_id, login.json()["data"]["access_token"]


def _count_storage_files(root: Path) -> tuple[int, int]:
    blobs = list(root.rglob("*.blob"))
    tmps = list(root.rglob("*.ada.tmp"))
    return len(blobs), len(tmps)


@pytest.fixture(scope="module")
def migrated_upload_db() -> str:
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)
        command.upgrade(cfg, "0007_create_dataset_registry")
        command.upgrade(cfg, "0008_create_upload_idempotency")
        command.downgrade(cfg, "0007_create_dataset_registry")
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
        app = create_app(_settings(storage_root))
        async with app.router.lifespan_context(app):
            mgr: DatabaseManager = app.state.db_manager
            storage: LocalFilesystemStorageBackend = app.state.storage_backend
            created_users: list[UUID] = []
            try:
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    # 1. Unauthenticated upload rejected.
                    unauth = await client.post(
                        "/api/v1/datasets/uploads",
                        data={"name": "Nope"},
                        files={"file": ("a.csv", b"id,v\n1,2\n", "text/csv")},
                    )
                    assert unauth.status_code == 401

                    u_a, tok_a = await _register_and_login(
                        client, f"up_a_{uuid4().hex[:6]}@example.com"
                    )
                    u_b, tok_b = await _register_and_login(
                        client, f"up_b_{uuid4().hex[:6]}@example.com"
                    )
                    created_users.extend([u_a, u_b])
                    hdr_a = {"Authorization": f"Bearer {tok_a}"}
                    hdr_b = {"Authorization": f"Bearer {tok_b}"}

                    # 2. Valid initial CSV upload.
                    csv_bytes = b"id,category,amount\n1,alpha,10.5\n2,beta,20.0\n"
                    csv_sha = hashlib.sha256(csv_bytes).hexdigest()
                    idem_key = f"idem-csv-{uuid4().hex[:10]}"
                    r1 = await client.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={"name": "Sales CSV", "description": "Initial", "tags": '["sales"]'},
                        files={"file": ("sales.csv", csv_bytes, "text/csv")},
                    )
                    assert r1.status_code == 201, r1.text
                    body1 = r1.json()["data"]
                    ds_id = UUID(body1["dataset_id"])
                    v1_id = UUID(body1["dataset_version_id"])
                    assert body1["version_number"] == 1
                    assert body1["file_format"] == "csv"
                    assert body1["file_size_bytes"] == len(csv_bytes)
                    assert body1["sha256"] == csv_sha
                    assert body1["status"] == "uploaded"
                    assert "raw_storage_key" not in body1
                    assert "storage" not in r1.text.lower()

                    # Verify DB invariants: current_version_id unset, parquet_storage_key None.
                    async with session_scope(mgr.session_factory) as s:
                        rev = await (await s.connection()).run_sync(
                            lambda c: MigrationContext.configure(c).get_current_revision()
                        )
                        assert rev == "0008_create_upload_idempotency"
                        ds_row = (
                            await s.execute(select(Dataset).where(Dataset.id == ds_id))
                        ).scalar_one()
                        v1_row = (
                            await s.execute(
                                select(DatasetVersion).where(DatasetVersion.id == v1_id)
                            )
                        ).scalar_one()
                        assert ds_row.current_version_id is None
                        assert ds_row.created_by == u_a
                        assert v1_row.parquet_storage_key is None
                        assert v1_row.raw_storage_key is not None
                        stored_key = StorageObjectKey.parse(v1_row.raw_storage_key)
                        assert storage.verify_integrity(stored_key, csv_sha)

                    # 3. Idempotent replay returns original result (200 + replay header), no v2.
                    r_replay = await client.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={"name": "Sales CSV", "description": "Initial", "tags": '["sales"]'},
                        files={"file": ("sales.csv", csv_bytes, "text/csv")},
                    )
                    assert r_replay.status_code == 200, r_replay.text
                    assert r_replay.headers.get("X-Idempotency-Replayed") == "true"
                    assert r_replay.json()["data"]["dataset_version_id"] == str(v1_id)
                    blobs, tmps = _count_storage_files(storage_root)
                    assert blobs == 1 and tmps == 0

                    # 4. Same idempotency key with DIFFERENT payload -> 409 IDEMPOTENCY_CONFLICT.
                    r_conflict = await client.post(
                        "/api/v1/datasets/uploads",
                        headers={**hdr_a, "Idempotency-Key": idem_key},
                        data={"name": "Different Name"},
                        files={"file": ("sales.csv", csv_bytes, "text/csv")},
                    )
                    assert r_conflict.status_code == 409
                    assert r_conflict.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"
                    assert _count_storage_files(storage_root) == (1, 0)

                    # 5. Valid Parquet upload as version 2 (application/octet-stream allowed).
                    pq_bytes = b"PAR1" + b"\x11" * 32 + b"\x20\x00\x00\x00PAR1"
                    pq_sha = hashlib.sha256(pq_bytes).hexdigest()
                    r_v2 = await client.post(
                        f"/api/v1/datasets/{ds_id}/versions/uploads",
                        headers=hdr_a,
                        files={"file": ("sales_v2.parquet", pq_bytes, "application/octet-stream")},
                    )
                    assert r_v2.status_code == 201, r_v2.text
                    assert r_v2.json()["data"]["version_number"] == 2
                    assert r_v2.json()["data"]["file_format"] == "parquet"
                    assert r_v2.json()["data"]["sha256"] == pq_sha
                    assert r_v2.json()["data"]["status"] == "uploaded"

                    # 6. Cross-workspace isolation: User B cannot upload to User A's dataset.
                    r_cross = await client.post(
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
                        rr = await client.post(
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
                        res = await client.post(
                            f"/api/v1/datasets/{ds_id}/versions/uploads",
                            headers=hdr_a,
                            files={"file": (f"c{i}.csv", f"id,v\n{i},x\n".encode(), "text/csv")},
                        )
                        assert res.status_code == 201, res.text
                        return int(res.json()["data"]["version_number"])

                    nums = sorted(await asyncio.gather(*(upload_concurrent(i) for i in range(4))))
                    assert nums == [3, 4, 5, 6]

                    # 9. Active in_progress idempotency reservation returns 409 UPLOAD_IN_PROGRESS;
                    #    expired stale reservation recovers cleanly!
                    stale_key = f"stale-{uuid4().hex[:10]}"
                    stale_bytes = b"a,b\n1,2\n"
                    stale_fp = compute_upload_request_fingerprint(
                        operation_type="create_version",
                        target_dataset_id=ds_id,
                        name=None,
                        description=None,
                        tags=None,
                        original_filename="s.csv",
                        file_format=DatasetFileFormat.CSV,
                        file_size_bytes=len(stale_bytes),
                        file_sha256=hashlib.sha256(stale_bytes).hexdigest(),
                    )
                    async with session_scope(mgr.session_factory) as s:
                        active_idem = UploadIdempotencyKey(
                            workspace_id=(
                                await s.execute(
                                    select(Dataset.workspace_id).where(Dataset.id == ds_id)
                                )
                            ).scalar_one(),
                            user_id=u_a,
                            idempotency_key=stale_key,
                            operation_type="create_version",
                            target_dataset_id=ds_id,
                            request_fingerprint=stale_fp,
                            status="in_progress",
                            expires_at=datetime.now(UTC) + timedelta(minutes=5),
                        )
                        s.add(active_idem)
                        await s.commit()

                    r_prog = await client.post(
                        f"/api/v1/datasets/{ds_id}/versions/uploads",
                        headers={**hdr_a, "Idempotency-Key": stale_key},
                        files={"file": ("s.csv", stale_bytes, "text/csv")},
                    )
                    assert r_prog.status_code == 409
                    assert r_prog.json()["error"]["code"] == "UPLOAD_IN_PROGRESS"

                    # Expire reservation to simulate crash recovery.
                    async with mgr.engine.begin() as conn:
                        await conn.execute(
                            text(
                                "UPDATE public.upload_idempotency_keys "
                                "SET expires_at = :past WHERE idempotency_key = :k"
                            ),
                            {"past": datetime.now(UTC) - timedelta(seconds=10), "k": stale_key},
                        )
                    r_rec = await client.post(
                        f"/api/v1/datasets/{ds_id}/versions/uploads",
                        headers={**hdr_a, "Idempotency-Key": stale_key},
                        files={"file": ("s.csv", b"a,b\n1,2\n", "text/csv")},
                    )
                    assert r_rec.status_code == 201, r_rec.text
                    assert r_rec.json()["data"]["version_number"] == 7

                    # 10. Compensating delete when DB registration fails leaves zero orphaned blob.
                    blobs_before_fail = _count_storage_files(storage_root)[0]
                    no_raise_transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
                    with patch(
                        "autonomous_data_analyst.modules.datasets.service."
                        "DatasetRegistryService.create_version",
                        new=AsyncMock(side_effect=RuntimeError("simulated db fail")),
                    ):
                        async with httpx.AsyncClient(
                            transport=no_raise_transport,
                            base_url="http://testserver",
                        ) as err_client:
                            r_fail = await err_client.post(
                                f"/api/v1/datasets/{ds_id}/versions/uploads",
                                headers=hdr_a,
                                files={"file": ("fail.csv", b"id,v\n9,9\n", "text/csv")},
                            )
                        assert r_fail.status_code == 500
                        assert r_fail.json()["error"]["code"] == "INTERNAL_SERVER_ERROR"
                    assert _count_storage_files(storage_root) == (blobs_before_fail, 0)
            finally:
                await _clear_rate_limits()
                async with mgr.engine.begin() as conn:
                    for uid in created_users:
                        await conn.execute(
                            text(
                                "UPDATE public.datasets SET current_version_id = NULL "
                                "WHERE workspace_id IN "
                                "(SELECT id FROM public.workspaces WHERE owner_user_id = :u)"
                            ),
                            {"u": uid},
                        )
                        await conn.execute(
                            text("DELETE FROM public.users WHERE id = :u"), {"u": uid}
                        )

    _run(scenario())
