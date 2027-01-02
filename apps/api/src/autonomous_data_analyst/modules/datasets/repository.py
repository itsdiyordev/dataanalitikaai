"""Strictly workspace-scoped async PostgreSQL repository for Datasets (MOD-05).

Rules:
- Every lookup, list, and mutation helper requires an explicit ``workspace_id``.
- No unscoped repository methods are exposed for ordinary application operations.
- Repository methods NEVER commit or roll back caller-owned AsyncSessions.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.modules.datasets.enums import (
    ALLOWED_VERSION_TRANSITIONS,
    DatasetVersionStatus,
)
from autonomous_data_analyst.modules.datasets.errors import InvalidVersionStateTransitionError
from autonomous_data_analyst.modules.datasets.models import Dataset, DatasetVersion


class DatasetRepository:
    """Data-access layer for ``datasets`` and ``dataset_versions``."""

    async def create_dataset(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        created_by: UUID | None,
        name: str,
        description: str | None,
        tags: list[str],
        status: str,
        now: datetime,
    ) -> Dataset:
        dataset = Dataset(
            workspace_id=workspace_id,
            created_by=created_by,
            name=name,
            description=description,
            tags=list(tags),
            status=status,
            current_version_id=None,
            deleted_at=None,
            created_at=now,
            updated_at=now,
        )
        session.add(dataset)
        await session.flush()
        return dataset

    async def get_dataset(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
    ) -> Dataset | None:
        result = await session.execute(
            select(Dataset).where(
                Dataset.id == dataset_id,
                Dataset.workspace_id == workspace_id,
            )
        )
        return result.scalar_one_or_none()

    async def get_dataset_for_update(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
    ) -> Dataset | None:
        """Lock the parent dataset row to serialize version numbering and pointer updates."""
        result = await session.execute(
            select(Dataset)
            .where(
                Dataset.id == dataset_id,
                Dataset.workspace_id == workspace_id,
            )
            .with_for_update()
        )
        return result.scalar_one_or_none()

    async def list_datasets(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        status: str | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> list[Dataset]:
        stmt = select(Dataset).where(Dataset.workspace_id == workspace_id)
        if status is not None:
            stmt = stmt.where(Dataset.status == status)
        stmt = (
            stmt.order_by(Dataset.updated_at.desc(), Dataset.id.asc()).limit(limit).offset(offset)
        )
        result = await session.execute(stmt)
        return list(result.scalars().all())

    async def get_max_version_number(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
    ) -> int:
        """Return highest version_number for ``(workspace_id, dataset_id)`` (0 if none).

        Callers MUST hold ``FOR UPDATE`` on the parent ``datasets`` row when using
        this value to allocate the next sequential version number.
        """
        result = await session.execute(
            select(func.coalesce(func.max(DatasetVersion.version_number), 0)).where(
                DatasetVersion.workspace_id == workspace_id,
                DatasetVersion.dataset_id == dataset_id,
            )
        )
        return int(result.scalar_one())

    async def create_version(
        self,
        session: AsyncSession,
        *,
        dataset_id: UUID,
        workspace_id: UUID,
        version_number: int,
        parent_version_id: UUID | None,
        original_filename: str,
        file_format: str,
        raw_storage_key: str | None,
        parquet_storage_key: str | None,
        file_size_bytes: int | None,
        sha256: str | None,
        row_count: int | None,
        col_count: int | None,
        status: str,
        schema_json: dict[str, Any] | list[Any] | None,
        profile_json: dict[str, Any] | None,
        quality_report_json: dict[str, Any] | None,
        quality_score: Decimal | None,
        lineage_spec: dict[str, Any] | None,
        now: datetime,
    ) -> DatasetVersion:
        version = DatasetVersion(
            dataset_id=dataset_id,
            workspace_id=workspace_id,
            version_number=version_number,
            parent_version_id=parent_version_id,
            original_filename=original_filename,
            file_format=file_format,
            raw_storage_key=raw_storage_key,
            parquet_storage_key=parquet_storage_key,
            file_size_bytes=file_size_bytes,
            sha256=sha256,
            row_count=row_count,
            col_count=col_count,
            status=status,
            error_code=None,
            schema_json=schema_json,
            profile_json=profile_json,
            quality_report_json=quality_report_json,
            quality_score=quality_score,
            lineage_spec=lineage_spec,
            created_at=now,
        )
        session.add(version)
        await session.flush()
        return version

    async def get_version(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
        version_id: UUID,
    ) -> DatasetVersion | None:
        result = await session.execute(
            select(DatasetVersion).where(
                DatasetVersion.workspace_id == workspace_id,
                DatasetVersion.dataset_id == dataset_id,
                DatasetVersion.id == version_id,
            )
        )
        return result.scalar_one_or_none()

    async def get_version_for_update(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
        version_id: UUID,
    ) -> DatasetVersion | None:
        """Lock a dataset version row to serialize lifecycle transitions."""
        result = await session.execute(
            select(DatasetVersion)
            .where(
                DatasetVersion.workspace_id == workspace_id,
                DatasetVersion.dataset_id == dataset_id,
                DatasetVersion.id == version_id,
            )
            .with_for_update()
        )
        return result.scalar_one_or_none()

    async def get_version_by_number(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
        version_number: int,
    ) -> DatasetVersion | None:
        result = await session.execute(
            select(DatasetVersion).where(
                DatasetVersion.workspace_id == workspace_id,
                DatasetVersion.dataset_id == dataset_id,
                DatasetVersion.version_number == version_number,
            )
        )
        return result.scalar_one_or_none()

    async def get_version_by_raw_storage_key(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        raw_storage_key: str,
    ) -> DatasetVersion | None:
        """Look up a committed version by workspace and opaque ``raw_storage_key``."""
        result = await session.execute(
            select(DatasetVersion).where(
                DatasetVersion.workspace_id == workspace_id,
                DatasetVersion.raw_storage_key == raw_storage_key,
            )
        )
        return result.scalar_one_or_none()

    async def list_versions(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        dataset_id: UUID,
    ) -> list[DatasetVersion]:
        result = await session.execute(
            select(DatasetVersion)
            .where(
                DatasetVersion.workspace_id == workspace_id,
                DatasetVersion.dataset_id == dataset_id,
            )
            .order_by(DatasetVersion.version_number.asc())
        )
        return list(result.scalars().all())

    async def update_dataset_metadata(
        self,
        session: AsyncSession,
        dataset: Dataset,
        *,
        name: str,
        description: str | None,
        tags: list[str],
        now: datetime,
    ) -> Dataset:
        dataset.name = name
        dataset.description = description
        dataset.tags = list(tags)
        dataset.updated_at = now
        await session.flush()
        return dataset

    async def update_dataset_status(
        self,
        session: AsyncSession,
        dataset: Dataset,
        *,
        status: str,
        deleted_at: datetime | None,
        now: datetime,
    ) -> Dataset:
        dataset.status = status
        dataset.deleted_at = deleted_at
        dataset.updated_at = now
        await session.flush()
        return dataset

    async def set_current_version(
        self,
        session: AsyncSession,
        dataset: Dataset,
        *,
        version_id: UUID | None,
        now: datetime,
    ) -> Dataset:
        dataset.current_version_id = version_id
        dataset.updated_at = now
        await session.flush()
        return dataset

    async def update_version_processing_state(
        self,
        session: AsyncSession,
        version: DatasetVersion,
        *,
        status: str,
        error_code: str | None,
        parquet_storage_key: str | None,
        file_size_bytes: int | None,
        sha256: str | None,
        row_count: int | None,
        col_count: int | None,
        schema_json: dict[str, Any] | list[Any] | None,
        profile_json: dict[str, Any] | None,
        quality_report_json: dict[str, Any] | None,
        quality_score: Decimal | None,
        parquet_file_size_bytes: int | None = None,
        parquet_sha256: str | None = None,
        parser_name: str | None = None,
        parser_version: str | None = None,
        schema_contract_version: int | None = None,
    ) -> DatasetVersion:
        """Update only lifecycle and derived processing metadata on a non-terminal version.

        Enforces the immutable-version invariant even if called directly:
        - ``READY`` and ``FAILED`` versions are terminal and cannot be modified.
        - Once ``PROCESSED`` is reached, normalized Parquet metadata, row/col counts,
          and schema metadata cannot be overwritten.
        """
        current_status = DatasetVersionStatus(version.status)
        if current_status in (DatasetVersionStatus.READY, DatasetVersionStatus.FAILED):
            raise InvalidVersionStateTransitionError(
                f"Cannot modify terminal dataset version in status '{current_status.value}'."
            )
        target_status = DatasetVersionStatus(status)
        if target_status not in ALLOWED_VERSION_TRANSITIONS[current_status]:
            raise InvalidVersionStateTransitionError()

        immutable_after_processed = current_status in (
            DatasetVersionStatus.PROCESSED,
            DatasetVersionStatus.PROFILING,
        )
        version.status = status
        version.error_code = error_code
        if not immutable_after_processed:
            if parquet_storage_key is not None:
                version.parquet_storage_key = parquet_storage_key
            if file_size_bytes is not None:
                version.file_size_bytes = file_size_bytes
            if sha256 is not None:
                version.sha256 = sha256
            if parquet_file_size_bytes is not None:
                version.parquet_file_size_bytes = parquet_file_size_bytes
            if parquet_sha256 is not None:
                version.parquet_sha256 = parquet_sha256
            if parser_name is not None:
                version.parser_name = parser_name
            if parser_version is not None:
                version.parser_version = parser_version
            if schema_contract_version is not None:
                version.schema_contract_version = schema_contract_version
            if row_count is not None:
                version.row_count = row_count
            if col_count is not None:
                version.col_count = col_count
            if schema_json is not None:
                version.schema_json = schema_json
        if profile_json is not None:
            version.profile_json = profile_json
        if quality_report_json is not None:
            version.quality_report_json = quality_report_json
        if quality_score is not None:
            version.quality_score = quality_score
        await session.flush()
        return version
