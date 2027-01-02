"""Real PostgreSQL 18 integration tests for Dataset Registry & Versioning (TASK 2.1)."""

import asyncio
import os
import sys
from collections.abc import Coroutine
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, PendingRollbackError

from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.modules.datasets.enums import (
    DatasetFileFormat,
    DatasetStatus,
    DatasetVersionStatus,
)
from autonomous_data_analyst.modules.datasets.errors import (
    DatasetNotFoundError,
    DatasetValidationError,
    DatasetVersionNotFoundError,
    InvalidDatasetStateTransitionError,
    InvalidVersionStateTransitionError,
)
from autonomous_data_analyst.modules.datasets.models import Dataset, DatasetVersion
from autonomous_data_analyst.modules.datasets.repository import DatasetRepository
from autonomous_data_analyst.modules.datasets.schemas import (
    DatasetCreateInput,
    DatasetMetadataUpdateInput,
    DatasetVersionCreateInput,
    DatasetVersionProcessingUpdateInput,
)
from autonomous_data_analyst.modules.datasets.service import DatasetRegistryService
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext, WorkspaceRole

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
API_ROOT = Path(__file__).resolve().parents[2]

pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is required.",
)


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _settings() -> Settings:
    assert TEST_DATABASE_URL is not None
    return Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        DATABASE_URL=TEST_DATABASE_URL,
    )


def _alembic_cfg(url: str) -> Config:
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    return Config(str(API_ROOT / "alembic.ini"))


def _make_ctx(user_id: UUID, workspace_id: UUID) -> WorkspaceContext:
    return WorkspaceContext(
        user_id=user_id,
        workspace_id=workspace_id,
        membership_id=uuid4(),
        role=WorkspaceRole.OWNER,
        workspace_type="personal",
        workspace_name="Personal Workspace",
    )


async def _seed_user_and_workspace(mgr: DatabaseManager, label: str) -> tuple[UUID, UUID]:
    uid = uuid4()
    ws_id = uuid4()
    async with mgr.engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO public.users (id, email_normalized, password_hash, locale) "
                "VALUES (:uid, :email, 'hash', 'en')"
            ),
            {"uid": uid, "email": f"{label}_{uid.hex[:8]}@example.com"},
        )
        await conn.execute(
            text(
                "INSERT INTO public.workspaces (id, name, workspace_type, owner_user_id, status) "
                "VALUES (:ws, :name, 'personal', :uid, 'active')"
            ),
            {"ws": ws_id, "name": f"WS {label}", "uid": uid},
        )
        await conn.execute(
            text(
                "INSERT INTO public.workspace_memberships "
                "(id, workspace_id, user_id, role, status) "
                "VALUES (:mid, :ws, :uid, 'owner', 'active')"
            ),
            {"mid": uuid4(), "ws": ws_id, "uid": uid},
        )
    return uid, ws_id


async def _cleanup_users(mgr: DatabaseManager, user_ids: list[UUID]) -> None:
    if not user_ids:
        return
    async with mgr.engine.begin() as conn:
        for uid in user_ids:
            # Break current_version_id pointer before cascade deletion of dataset/versions.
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
def migrated_ds_db() -> str:
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)
        command.upgrade(cfg, "0006_create_audit_events")
        command.upgrade(cfg, "0007_create_dataset_registry")
        return TEST_DATABASE_URL
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


def test_migration_0007_upgrade_downgrade_reupgrade_preserves_phase1(
    migrated_ds_db: str,
) -> None:
    """Verify 0006 -> 0007 -> 0006 -> 0007 preserves existing Phase 1 user/workspace data."""
    assert TEST_DATABASE_URL is not None
    old_url = os.environ.get("DATABASE_URL")
    created_users: list[UUID] = []
    try:
        cfg = _alembic_cfg(TEST_DATABASE_URL)

        async def seed() -> tuple[UUID, UUID]:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                return await _seed_user_and_workspace(mgr, "mig0007")
            finally:
                await mgr.dispose()

        uid, ws_id = _run(seed())
        created_users.append(uid)

        command.downgrade(cfg, "0006_create_audit_events")

        async def verify_downgraded() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.connect() as conn:
                    rev = await conn.run_sync(
                        lambda c: MigrationContext.configure(c).get_current_revision()
                    )
                    assert rev == "0006_create_audit_events"
                    ws_cnt = (
                        await conn.execute(
                            text("SELECT count(*) FROM public.workspaces WHERE id = :ws"),
                            {"ws": ws_id},
                        )
                    ).scalar_one()
                    assert ws_cnt == 1
                    tables = set(
                        (
                            await conn.execute(
                                text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert "datasets" not in tables
                    assert "dataset_versions" not in tables
            finally:
                await mgr.dispose()

        _run(verify_downgraded())
        command.upgrade(cfg, "head")

        async def verify_reupgraded() -> None:
            mgr = DatabaseManager.from_settings(_settings())
            try:
                async with mgr.engine.connect() as conn:
                    rev = await conn.run_sync(
                        lambda c: MigrationContext.configure(c).get_current_revision()
                    )
                    assert rev == "0011_dataset_ingestion_pipeline"
                    ws_cnt = (
                        await conn.execute(
                            text("SELECT count(*) FROM public.workspaces WHERE id = :ws"),
                            {"ws": ws_id},
                        )
                    ).scalar_one()
                    assert ws_cnt == 1
            finally:
                await _cleanup_users(mgr, created_users)
                await mgr.dispose()

        _run(verify_reupgraded())
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


def test_dataset_version_composite_fks_and_constraints(migrated_ds_db: str) -> None:
    """Verify DB rejects cross-workspace versions, cross-dataset pointers, duplicate numbers."""

    async def scenario() -> None:
        mgr = DatabaseManager.from_settings(_settings())
        users: list[UUID] = []
        try:
            u_a, ws_a = await _seed_user_and_workspace(mgr, "ds_fk_a")
            u_b, ws_b = await _seed_user_and_workspace(mgr, "ds_fk_b")
            users.extend([u_a, u_b])
            ctx_a = _make_ctx(u_a, ws_a)
            ctx_b = _make_ctx(u_b, ws_b)
            svc = DatasetRegistryService(DatasetRepository())

            async with session_scope(mgr.session_factory) as s:
                ds_a1 = await svc.create_dataset(s, ctx_a, DatasetCreateInput(name="DS A1"))
                ds_a2 = await svc.create_dataset(s, ctx_a, DatasetCreateInput(name="DS A2"))
                ds_b1 = await svc.create_dataset(s, ctx_b, DatasetCreateInput(name="DS B1"))
                v_a1 = await svc.create_version(
                    s,
                    ctx_a,
                    ds_a1.id,
                    DatasetVersionCreateInput(
                        original_filename="a1.csv",
                        file_format=DatasetFileFormat.CSV,
                        raw_storage_key=f"workspaces/{ws_a}/datasets/{ds_a1.id}/v1/source.bin",
                    ),
                )
                v_b1 = await svc.create_version(
                    s,
                    ctx_b,
                    ds_b1.id,
                    DatasetVersionCreateInput(
                        original_filename="b1.csv",
                        file_format=DatasetFileFormat.CSV,
                        raw_storage_key=f"workspaces/{ws_b}/datasets/{ds_b1.id}/v1/source.bin",
                    ),
                )
                ds_a1_id, ds_a2_id, ds_b1_id = ds_a1.id, ds_a2.id, ds_b1.id
                v_a1_id, v_b1_id = v_a1.id, v_b1.id
                await s.commit()

            # 1. Cross-workspace version row rejected by fk_dataset_versions_dataset_workspace.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.dataset_versions "
                            "(id, dataset_id, workspace_id, version_number, original_filename, "
                            "file_format, status) "
                            "VALUES (:id, :ds, :ws, 2, 'bad.csv', 'csv', 'uploaded')"
                        ),
                        {"id": uuid4(), "ds": ds_a1_id, "ws": ws_b},
                    )

            # 2. Duplicate (dataset_id, version_number) rejected.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.dataset_versions "
                            "(id, dataset_id, workspace_id, version_number, original_filename, "
                            "file_format, status) "
                            "VALUES (:id, :ds, :ws, 1, 'dup.csv', 'csv', 'uploaded')"
                        ),
                        {"id": uuid4(), "ds": ds_a1_id, "ws": ws_a},
                    )

            # 3. current_version_id pointing to another dataset in SAME workspace rejected.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("UPDATE public.datasets SET current_version_id = :vid WHERE id = :ds"),
                        {"vid": v_a1_id, "ds": ds_a2_id},
                    )

            # 4. current_version_id pointing to another WORKSPACE version rejected.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("UPDATE public.datasets SET current_version_id = :vid WHERE id = :ds"),
                        {"vid": v_b1_id, "ds": ds_a1_id},
                    )

            # 5. Cross-dataset lineage rejected by fk_dataset_versions_parent_scope.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.dataset_versions "
                            "(id, dataset_id, workspace_id, version_number, parent_version_id, "
                            "original_filename, file_format, status) "
                            "VALUES (:id, :ds, :ws, 1, :parent, 'bad_lin.csv', 'csv', 'uploaded')"
                        ),
                        {"id": uuid4(), "ds": ds_a2_id, "ws": ws_a, "parent": v_a1_id},
                    )

            # 6. Duplicate non-null raw_storage_key rejected by partial unique index.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.dataset_versions "
                            "(id, dataset_id, workspace_id, version_number, original_filename, "
                            "file_format, raw_storage_key, status) "
                            "VALUES (:id, :ds, :ws, 2, 'dup_key.csv', 'csv', :rk, 'uploaded')"
                        ),
                        {
                            "id": uuid4(),
                            "ds": ds_a1_id,
                            "ws": ws_a,
                            "rk": f"workspaces/{ws_a}/datasets/{ds_a1_id}/v1/source.bin",
                        },
                    )

            # 7. status='deleted' without deleted_at rejected by CHECK constraint.
            with pytest.raises(IntegrityError):
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text("UPDATE public.datasets SET status = 'deleted' WHERE id = :ds"),
                        {"ds": ds_b1_id},
                    )
        finally:
            await _cleanup_users(mgr, users)
            await mgr.dispose()

    _run(scenario())


def test_workspace_isolation_lifecycle_and_concurrency(migrated_ds_db: str) -> None:
    """Verify tenant isolation, lifecycle state machine, rollback, and concurrent versioning."""

    async def scenario() -> None:
        mgr = DatabaseManager.from_settings(_settings())
        users: list[UUID] = []
        try:
            u_a, ws_a = await _seed_user_and_workspace(mgr, "ds_iso_a")
            u_b, ws_b = await _seed_user_and_workspace(mgr, "ds_iso_b")
            users.extend([u_a, u_b])
            ctx_a = _make_ctx(u_a, ws_a)
            ctx_b = _make_ctx(u_b, ws_b)
            svc = DatasetRegistryService(DatasetRepository())

            async with session_scope(mgr.session_factory) as s:
                ds_a = await svc.create_dataset(
                    s, ctx_a, DatasetCreateInput(name="Alpha", tags=["finance"])
                )
                ds_b = await svc.create_dataset(s, ctx_b, DatasetCreateInput(name="Beta"))
                ds_a_id, ds_b_id = ds_a.id, ds_b.id
                await s.commit()

            # Cross-workspace read/list/update/version creation denied with generic 404.
            async with session_scope(mgr.session_factory) as s:
                assert [d.id for d in await svc.list_datasets(s, ctx_a)] == [ds_a_id]
                assert [d.id for d in await svc.list_datasets(s, ctx_b)] == [ds_b_id]
                with pytest.raises(DatasetNotFoundError):
                    await svc.get_dataset(s, ctx_a, ds_b_id)
                with pytest.raises(DatasetNotFoundError):
                    await svc.update_metadata(
                        s, ctx_a, ds_b_id, DatasetMetadataUpdateInput(name="Hijack")
                    )
                with pytest.raises(DatasetNotFoundError):
                    await svc.create_version(
                        s,
                        ctx_a,
                        ds_b_id,
                        DatasetVersionCreateInput(
                            original_filename="evil.csv",
                            file_format=DatasetFileFormat.CSV,
                        ),
                    )

            # Concurrent version creation into ds_a produces strictly sequential 1..10.
            async def create_one(idx: int) -> int:
                async with session_scope(mgr.session_factory) as s:
                    v = await svc.create_version(
                        s,
                        ctx_a,
                        ds_a_id,
                        DatasetVersionCreateInput(
                            original_filename=f"batch_{idx}.parquet",
                            file_format=DatasetFileFormat.PARQUET,
                        ),
                    )
                    vn = v.version_number
                    await s.commit()
                    return vn

            allocated = sorted(await asyncio.gather(*(create_one(i) for i in range(10))))
            assert allocated == list(range(1, 11))

            # Promote version 1 along full FR-014 lifecycle to ready and set current_version_id.
            async with session_scope(mgr.session_factory) as s:
                versions = await svc.list_versions(s, ctx_a, ds_a_id)
                v1 = versions[0]
                v1_id = v1.id
                with pytest.raises(DatasetValidationError):
                    await svc.set_current_version(s, ctx_a, ds_a_id, v1_id)
                with pytest.raises(InvalidVersionStateTransitionError):
                    await svc.transition_version_status(
                        s, ctx_a, ds_a_id, v1_id, DatasetVersionStatus.READY
                    )

                await svc.transition_version_status(
                    s, ctx_a, ds_a_id, v1_id, DatasetVersionStatus.VALIDATING
                )
                await svc.transition_version_status(
                    s, ctx_a, ds_a_id, v1_id, DatasetVersionStatus.CONVERTING
                )
                await svc.transition_version_status(
                    s,
                    ctx_a,
                    ds_a_id,
                    v1_id,
                    DatasetVersionStatus.PROCESSED,
                    updates=DatasetVersionProcessingUpdateInput(
                        parquet_storage_key=f"workspaces/{ws_a}/datasets/{ds_a_id}/v1/data.parquet",
                        parquet_sha256="a" * 64,
                        parquet_file_size_bytes=123,
                        row_count=10,
                        col_count=2,
                        table_schema={"schema_contract_version": 1, "columns": []},
                        parser_name="tabular_processing.pyarrow",
                        parser_version="27.0.0",
                        schema_contract_version=1,
                    ),
                )
                await svc.transition_version_status(
                    s, ctx_a, ds_a_id, v1_id, DatasetVersionStatus.PROFILING
                )
                # Cannot mark ready without parquet_storage_key and sha256.
                with pytest.raises(DatasetValidationError):
                    await svc.transition_version_status(
                        s, ctx_a, ds_a_id, v1_id, DatasetVersionStatus.READY
                    )
                await svc.transition_version_status(
                    s,
                    ctx_a,
                    ds_a_id,
                    v1_id,
                    DatasetVersionStatus.READY,
                    updates=DatasetVersionProcessingUpdateInput(
                        parquet_storage_key=f"workspaces/{ws_a}/datasets/{ds_a_id}/v1/data.parquet",
                        sha256="b" * 64,
                        file_size_bytes=512,
                        row_count=4,
                        col_count=4,
                        quality_score=Decimal("98.00"),
                    ),
                )
                promoted = await svc.set_current_version(s, ctx_a, ds_a_id, v1_id)
                assert promoted.current_version_id == v1_id
                await s.commit()

            # Cross-workspace version lookup denied.
            async with session_scope(mgr.session_factory) as s:
                with pytest.raises(DatasetVersionNotFoundError):
                    await svc.get_version(s, ctx_b, ds_a_id, v1_id)

            # Soft-delete dataset -> deleted_at populated, further mutations rejected.
            async with session_scope(mgr.session_factory) as s:
                deleted = await svc.transition_dataset_status(
                    s, ctx_a, ds_a_id, DatasetStatus.DELETED
                )
                assert deleted.deleted_at is not None
                with pytest.raises(InvalidDatasetStateTransitionError):
                    await svc.update_metadata(
                        s, ctx_a, ds_a_id, DatasetMetadataUpdateInput(name="Nope")
                    )
                await s.commit()

            # Transaction rollback leaves zero partial dataset rows.
            temp_id: UUID | None = None
            with pytest.raises(RuntimeError, match="abort"):
                async with session_scope(mgr.session_factory) as s:
                    temp = await svc.create_dataset(s, ctx_a, DatasetCreateInput(name="RollbackMe"))
                    temp_id = temp.id
                    raise RuntimeError("abort")
            async with session_scope(mgr.session_factory) as s:
                assert temp_id is not None
                assert (
                    await s.execute(select(Dataset).where(Dataset.id == temp_id))
                ).scalar_one_or_none() is None
                # Also confirm DatasetVersion rows match count 10.
                assert (
                    len(
                        (
                            await s.execute(
                                select(DatasetVersion).where(DatasetVersion.dataset_id == ds_a_id)
                            )
                        )
                        .scalars()
                        .all()
                    )
                    == 10
                )
        finally:
            await _cleanup_users(mgr, users)
            await mgr.dispose()

    _run(scenario())


def test_version_immutability_integrity_metadata_concurrency_and_tx_rollback(
    migrated_ds_db: str,
) -> None:
    """Remediation tests: terminal immutability, READY checks, concurrent promote, tx rollback."""

    async def scenario() -> None:
        mgr = DatabaseManager.from_settings(_settings())
        users: list[UUID] = []
        try:
            u_a, ws_a = await _seed_user_and_workspace(mgr, "ds_rem_a")
            u_b, ws_b = await _seed_user_and_workspace(mgr, "ds_rem_b")
            users.extend([u_a, u_b])
            ctx_a = _make_ctx(u_a, ws_a)
            ctx_b = _make_ctx(u_b, ws_b)
            repo = DatasetRepository()
            svc = DatasetRegistryService(repo)

            async with session_scope(mgr.session_factory) as s:
                ds_a1 = await svc.create_dataset(s, ctx_a, DatasetCreateInput(name="Rem A1"))
                ds_a2 = await svc.create_dataset(s, ctx_a, DatasetCreateInput(name="Rem A2"))
                ds_b1 = await svc.create_dataset(s, ctx_b, DatasetCreateInput(name="Rem B1"))
                v1 = await svc.create_version(
                    s,
                    ctx_a,
                    ds_a1.id,
                    DatasetVersionCreateInput(
                        original_filename="v1.parquet", file_format=DatasetFileFormat.PARQUET
                    ),
                )
                v2 = await svc.create_version(
                    s,
                    ctx_a,
                    ds_a1.id,
                    DatasetVersionCreateInput(
                        original_filename="v2.parquet", file_format=DatasetFileFormat.PARQUET
                    ),
                )
                v_fail = await svc.create_version(
                    s,
                    ctx_a,
                    ds_a1.id,
                    DatasetVersionCreateInput(
                        original_filename="vf.csv", file_format=DatasetFileFormat.CSV
                    ),
                )
                v_b = await svc.create_version(
                    s,
                    ctx_b,
                    ds_b1.id,
                    DatasetVersionCreateInput(
                        original_filename="vb.parquet", file_format=DatasetFileFormat.PARQUET
                    ),
                )
                ds_a1_id, ds_a2_id = ds_a1.id, ds_a2.id
                ds_b1_id = ds_b1.id
                v1_id, v2_id, v_fail_id, v_b_id = v1.id, v2.id, v_fail.id, v_b.id
                await s.commit()

            # 1. Invalid skips rejected before READY; missing integrity metadata rejected.
            async with session_scope(mgr.session_factory) as s:
                for bad_target in (
                    DatasetVersionStatus.CONVERTING,
                    DatasetVersionStatus.PROFILING,
                    DatasetVersionStatus.READY,
                ):
                    with pytest.raises(InvalidVersionStateTransitionError):
                        await svc.transition_version_status(s, ctx_a, ds_a1_id, v1_id, bad_target)

                await svc.transition_version_status(
                    s, ctx_a, ds_a1_id, v1_id, DatasetVersionStatus.VALIDATING
                )
                await svc.transition_version_status(
                    s, ctx_a, ds_a1_id, v1_id, DatasetVersionStatus.CONVERTING
                )
                await svc.transition_version_status(
                    s,
                    ctx_a,
                    ds_a1_id,
                    v1_id,
                    DatasetVersionStatus.PROCESSED,
                    updates=DatasetVersionProcessingUpdateInput(
                        parquet_storage_key=f"workspaces/{ws_a}/datasets/{ds_a1_id}/v1/d.pq",
                        parquet_sha256="c" * 64,
                        parquet_file_size_bytes=100,
                        row_count=10,
                        col_count=2,
                        table_schema={"schema_contract_version": 1, "columns": []},
                        parser_name="tabular_processing.pyarrow",
                        parser_version="27.0.0",
                        schema_contract_version=1,
                    ),
                )
                await svc.transition_version_status(
                    s, ctx_a, ds_a1_id, v1_id, DatasetVersionStatus.PROFILING
                )
                # Missing sha256 / file_size_bytes must still fail READY check.
                with pytest.raises(DatasetValidationError):
                    await svc.transition_version_status(
                        s,
                        ctx_a,
                        ds_a1_id,
                        v1_id,
                        DatasetVersionStatus.READY,
                        updates=DatasetVersionProcessingUpdateInput(
                            parquet_storage_key=f"workspaces/{ws_a}/datasets/{ds_a1_id}/v1/d.pq",
                        ),
                    )
                # Full metadata promotes v1 to READY.
                await svc.transition_version_status(
                    s,
                    ctx_a,
                    ds_a1_id,
                    v1_id,
                    DatasetVersionStatus.READY,
                    updates=DatasetVersionProcessingUpdateInput(
                        parquet_storage_key=f"workspaces/{ws_a}/datasets/{ds_a1_id}/v1/d.pq",
                        sha256="c" * 64,
                        file_size_bytes=100,
                        row_count=10,
                        col_count=2,
                    ),
                )
                # Transition v2 and v_b to READY as well; transition v_fail to FAILED.
                for ctx_x, ds_x, vx, tag in (
                    (ctx_a, ds_a1_id, v2_id, "v2"),
                    (ctx_b, ds_b1_id, v_b_id, "vb"),
                ):
                    await svc.transition_version_status(
                        s, ctx_x, ds_x, vx, DatasetVersionStatus.VALIDATING
                    )
                    await svc.transition_version_status(
                        s, ctx_x, ds_x, vx, DatasetVersionStatus.CONVERTING
                    )
                    await svc.transition_version_status(
                        s,
                        ctx_x,
                        ds_x,
                        vx,
                        DatasetVersionStatus.PROCESSED,
                        updates=DatasetVersionProcessingUpdateInput(
                            parquet_storage_key=f"workspaces/{ctx_x.workspace_id}/d/{ds_x}/{tag}.pq",
                            parquet_sha256=("d" if tag == "v2" else "e") * 64,
                            parquet_file_size_bytes=200,
                            row_count=20,
                            col_count=3,
                            table_schema={"schema_contract_version": 1, "columns": []},
                            parser_name="tabular_processing.pyarrow",
                            parser_version="27.0.0",
                            schema_contract_version=1,
                        ),
                    )
                    await svc.transition_version_status(
                        s, ctx_x, ds_x, vx, DatasetVersionStatus.PROFILING
                    )
                    await svc.transition_version_status(
                        s,
                        ctx_x,
                        ds_x,
                        vx,
                        DatasetVersionStatus.READY,
                        updates=DatasetVersionProcessingUpdateInput(
                            parquet_storage_key=f"workspaces/{ctx_x.workspace_id}/d/{ds_x}/{tag}.pq",
                            sha256=("d" if tag == "v2" else "e") * 64,
                            file_size_bytes=200,
                            row_count=20,
                            col_count=3,
                        ),
                    )
                await svc.transition_version_status(
                    s,
                    ctx_a,
                    ds_a1_id,
                    v_fail_id,
                    DatasetVersionStatus.FAILED,
                    updates=DatasetVersionProcessingUpdateInput(error_code="PARSE_ERROR"),
                )
                await s.commit()

            # 2. READY and FAILED versions are strictly immutable via service AND repository.
            async with session_scope(mgr.session_factory) as s:
                for target in (
                    DatasetVersionStatus.UPLOADED,
                    DatasetVersionStatus.VALIDATING,
                    DatasetVersionStatus.CONVERTING,
                    DatasetVersionStatus.PROFILING,
                    DatasetVersionStatus.READY,
                    DatasetVersionStatus.FAILED,
                ):
                    with pytest.raises(InvalidVersionStateTransitionError):
                        await svc.transition_version_status(s, ctx_a, ds_a1_id, v1_id, target)
                    with pytest.raises(InvalidVersionStateTransitionError):
                        await svc.transition_version_status(s, ctx_a, ds_a1_id, v_fail_id, target)

                ready_row = await repo.get_version(
                    s, workspace_id=ws_a, dataset_id=ds_a1_id, version_id=v1_id
                )
                failed_row = await repo.get_version(
                    s, workspace_id=ws_a, dataset_id=ds_a1_id, version_id=v_fail_id
                )
                assert ready_row is not None and failed_row is not None
                with pytest.raises(InvalidVersionStateTransitionError):
                    await repo.update_version_processing_state(
                        s,
                        ready_row,
                        status=DatasetVersionStatus.PROFILING.value,
                        error_code=None,
                        parquet_storage_key=None,
                        file_size_bytes=None,
                        sha256="f" * 64,
                        row_count=None,
                        col_count=None,
                        schema_json=None,
                        profile_json=None,
                        quality_report_json=None,
                        quality_score=None,
                    )
                with pytest.raises(InvalidVersionStateTransitionError):
                    await repo.update_version_processing_state(
                        s,
                        failed_row,
                        status=DatasetVersionStatus.UPLOADED.value,
                        error_code=None,
                        parquet_storage_key=None,
                        file_size_bytes=None,
                        sha256=None,
                        row_count=None,
                        col_count=None,
                        schema_json=None,
                        profile_json=None,
                        quality_report_json=None,
                        quality_score=None,
                    )
                # Cannot promote FAILED, cross-dataset READY, or cross-workspace READY version.
                with pytest.raises(DatasetValidationError):
                    await svc.set_current_version(s, ctx_a, ds_a1_id, v_fail_id)
                with pytest.raises(DatasetVersionNotFoundError):
                    await svc.set_current_version(s, ctx_a, ds_a2_id, v1_id)
                with pytest.raises(DatasetVersionNotFoundError):
                    await svc.set_current_version(s, ctx_a, ds_a1_id, v_b_id)

            # 3. Concurrent set_current_version() promoting two READY versions serializes cleanly.
            async def promote(vid: UUID) -> UUID:
                async with session_scope(mgr.session_factory) as s:
                    ds = await svc.set_current_version(s, ctx_a, ds_a1_id, vid)
                    chosen = ds.current_version_id
                    await s.commit()
                    assert chosen is not None
                    return chosen

            results = await asyncio.gather(promote(v1_id), promote(v2_id))
            assert set(results).issubset({v1_id, v2_id})
            async with session_scope(mgr.session_factory) as s:
                final_ds = await svc.get_dataset(s, ctx_a, ds_a1_id)
                assert final_ds.current_version_id in {v1_id, v2_id}

            # 4. Transaction behavior after IntegrityError: repo/service NEVER auto-rollbacks;
            #    caller must explicitly roll back before reusing the session.
            async with mgr.session_factory() as s:
                with pytest.raises(IntegrityError):
                    await repo.create_version(
                        s,
                        dataset_id=ds_a1_id,
                        workspace_id=ws_a,
                        version_number=1,  # duplicate!
                        parent_version_id=None,
                        original_filename="dup.csv",
                        file_format="csv",
                        raw_storage_key=None,
                        parquet_storage_key=None,
                        file_size_bytes=None,
                        sha256=None,
                        row_count=None,
                        col_count=None,
                        status="uploaded",
                        schema_json=None,
                        profile_json=None,
                        quality_report_json=None,
                        quality_score=None,
                        lineage_spec=None,
                        now=v1.created_at,
                    )
                assert s.in_transaction()
                with pytest.raises(PendingRollbackError):
                    await repo.get_dataset(s, workspace_id=ws_a, dataset_id=ds_a1_id)
                await s.rollback()
                recovered = await repo.get_dataset(s, workspace_id=ws_a, dataset_id=ds_a1_id)
                assert recovered is not None and recovered.id == ds_a1_id
        finally:
            await _cleanup_users(mgr, users)
            await mgr.dispose()

    _run(scenario())
