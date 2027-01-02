"""Application service for Dataset Registry & Versioning (MOD-05, ADR-008).

Security & transaction rules:
- Every public method requires a verified ``WorkspaceContext`` (never a raw
  untrusted client ``workspace_id``).
- Cross-workspace lookups raise generic ``DatasetNotFoundError`` /
  ``DatasetVersionNotFoundError`` without disclosing foreign resource existence.
- Service methods participate in caller-owned PostgreSQL transactions and NEVER
  commit or roll back independently. After an ``IntegrityError`` or
  ``DuplicateVersionNumberError``, the caller MUST call ``await session.rollback()``
  before executing further statements on the session.
- Lock ordering (deadlock-free): parent ``datasets`` row ``FOR UPDATE`` first,
  then ``dataset_versions`` row ``FOR UPDATE``. Database constraints provide the
  final integrity backstop.
"""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.modules.datasets.enums import (
    ALLOWED_DATASET_TRANSITIONS,
    ALLOWED_VERSION_TRANSITIONS,
    DatasetStatus,
    DatasetVersionStatus,
)
from autonomous_data_analyst.modules.datasets.errors import (
    DatasetNotFoundError,
    DatasetValidationError,
    DatasetVersionNotFoundError,
    DuplicateVersionNumberError,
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
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext

MAX_LIST_LIMIT = 100


class DatasetRegistryService:
    """Business logic for workspace-scoped datasets and immutable dataset versions."""

    def __init__(self, repository: DatasetRepository) -> None:
        self._repository = repository

    async def create_dataset(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        payload: DatasetCreateInput,
        *,
        now: datetime | None = None,
    ) -> Dataset:
        """Create an active logical dataset scoped to ``workspace_context.workspace_id``."""
        ts = (now or datetime.now(UTC)).astimezone(UTC)
        return await self._repository.create_dataset(
            session,
            workspace_id=workspace_context.workspace_id,
            created_by=workspace_context.user_id,
            name=payload.name,
            description=payload.description,
            tags=payload.tags,
            status=DatasetStatus.ACTIVE.value,
            now=ts,
        )

    async def get_dataset(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
    ) -> Dataset:
        """Return a dataset owned by ``workspace_context.workspace_id`` or raise 404."""
        dataset = await self._repository.get_dataset(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
        )
        if dataset is None:
            raise DatasetNotFoundError()
        return dataset

    async def list_datasets(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        *,
        status: DatasetStatus | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> list[Dataset]:
        """List datasets strictly within ``workspace_context.workspace_id``."""
        if limit < 1 or limit > MAX_LIST_LIMIT:
            raise DatasetValidationError(f"limit must be between 1 and {MAX_LIST_LIMIT}.")
        if offset < 0:
            raise DatasetValidationError("offset must be non-negative.")
        return await self._repository.list_datasets(
            session,
            workspace_id=workspace_context.workspace_id,
            status=status.value if status is not None else None,
            limit=limit,
            offset=offset,
        )

    async def update_metadata(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        payload: DatasetMetadataUpdateInput,
        *,
        now: datetime | None = None,
    ) -> Dataset:
        """Update name, description, or tags on a non-deleted dataset."""
        dataset = await self._repository.get_dataset_for_update(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
        )
        if dataset is None:
            raise DatasetNotFoundError()
        if DatasetStatus(dataset.status) is DatasetStatus.DELETED:
            raise InvalidDatasetStateTransitionError("Deleted datasets cannot be modified.")

        ts = (now or datetime.now(UTC)).astimezone(UTC)
        fields_set = payload.model_fields_set
        new_name = payload.name if payload.name is not None else dataset.name
        new_description = (
            payload.description if "description" in fields_set else dataset.description
        )
        new_tags = payload.tags if payload.tags is not None else list(dataset.tags)
        return await self._repository.update_dataset_metadata(
            session,
            dataset,
            name=new_name,
            description=new_description,
            tags=new_tags,
            now=ts,
        )

    async def transition_dataset_status(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        target_status: DatasetStatus,
        *,
        now: datetime | None = None,
    ) -> Dataset:
        """Transition dataset lifecycle state according to ``ALLOWED_DATASET_TRANSITIONS``."""
        dataset = await self._repository.get_dataset_for_update(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
        )
        if dataset is None:
            raise DatasetNotFoundError()

        current = DatasetStatus(dataset.status)
        if target_status not in ALLOWED_DATASET_TRANSITIONS[current]:
            raise InvalidDatasetStateTransitionError()

        ts = (now or datetime.now(UTC)).astimezone(UTC)
        deleted_at = ts if target_status is DatasetStatus.DELETED else None
        return await self._repository.update_dataset_status(
            session,
            dataset,
            status=target_status.value,
            deleted_at=deleted_at,
            now=ts,
        )

    async def create_version(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        payload: DatasetVersionCreateInput,
        *,
        now: datetime | None = None,
    ) -> DatasetVersion:
        """Atomically allocate the next version number under parent dataset row lock."""
        dataset = await self._repository.get_dataset_for_update(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
        )
        if dataset is None:
            raise DatasetNotFoundError()
        if DatasetStatus(dataset.status) is DatasetStatus.DELETED:
            raise InvalidDatasetStateTransitionError("Cannot create versions on a deleted dataset.")

        if payload.parent_version_id is not None:
            parent = await self._repository.get_version(
                session,
                workspace_id=workspace_context.workspace_id,
                dataset_id=dataset_id,
                version_id=payload.parent_version_id,
            )
            if parent is None:
                raise DatasetVersionNotFoundError()

        # Safe because caller holds SELECT ... FOR UPDATE on the parent datasets row.
        next_version = (
            await self._repository.get_max_version_number(
                session,
                workspace_id=workspace_context.workspace_id,
                dataset_id=dataset_id,
            )
            + 1
        )
        ts = (now or datetime.now(UTC)).astimezone(UTC)
        try:
            return await self._repository.create_version(
                session,
                dataset_id=dataset.id,
                workspace_id=workspace_context.workspace_id,
                version_number=next_version,
                parent_version_id=payload.parent_version_id,
                original_filename=payload.original_filename,
                file_format=payload.file_format.value,
                raw_storage_key=payload.raw_storage_key,
                parquet_storage_key=payload.parquet_storage_key,
                file_size_bytes=payload.file_size_bytes,
                sha256=payload.sha256,
                row_count=payload.row_count,
                col_count=payload.col_count,
                status=DatasetVersionStatus.UPLOADED.value,
                schema_json=payload.table_schema,
                profile_json=payload.profile_json,
                quality_report_json=payload.quality_report_json,
                quality_score=payload.quality_score,
                lineage_spec=payload.lineage_spec,
                now=ts,
            )
        except IntegrityError as exc:
            if "uq_dataset_versions_dataset_version_number" in str(exc):
                raise DuplicateVersionNumberError() from None
            raise

    async def get_version(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        version_id: UUID,
    ) -> DatasetVersion:
        """Return a version strictly matching workspace and dataset ownership."""
        version = await self._repository.get_version(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
            version_id=version_id,
        )
        if version is None:
            raise DatasetVersionNotFoundError()
        return version

    async def list_versions(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
    ) -> list[DatasetVersion]:
        """List versions of a dataset owned by ``workspace_context.workspace_id``."""
        await self.get_dataset(session, workspace_context, dataset_id)
        return await self._repository.list_versions(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
        )

    async def transition_version_status(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        version_id: UUID,
        target_status: DatasetVersionStatus,
        *,
        updates: DatasetVersionProcessingUpdateInput | None = None,
    ) -> DatasetVersion:
        """Transition a dataset version along the approved FR-014 state machine."""
        version = await self._repository.get_version_for_update(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
            version_id=version_id,
        )
        if version is None:
            raise DatasetVersionNotFoundError()

        current = DatasetVersionStatus(version.status)
        if target_status not in ALLOWED_VERSION_TRANSITIONS[current]:
            raise InvalidVersionStateTransitionError()

        meta = updates or DatasetVersionProcessingUpdateInput()
        if target_status is DatasetVersionStatus.PROCESSED:
            effective_key = (
                meta.parquet_storage_key
                if meta.parquet_storage_key is not None
                else version.parquet_storage_key
            )
            effective_pq_sha = (
                meta.parquet_sha256 if meta.parquet_sha256 is not None else version.parquet_sha256
            )
            effective_pq_size = (
                meta.parquet_file_size_bytes
                if meta.parquet_file_size_bytes is not None
                else version.parquet_file_size_bytes
            )
            effective_rows = meta.row_count if meta.row_count is not None else version.row_count
            effective_cols = meta.col_count if meta.col_count is not None else version.col_count
            effective_schema = (
                meta.table_schema if meta.table_schema is not None else version.schema_json
            )
            effective_parser = (
                meta.parser_name if meta.parser_name is not None else version.parser_name
            )
            effective_parser_ver = (
                meta.parser_version if meta.parser_version is not None else version.parser_version
            )
            effective_contract_ver = (
                meta.schema_contract_version
                if meta.schema_contract_version is not None
                else version.schema_contract_version
            )
            if (
                not effective_key
                or not effective_pq_sha
                or effective_pq_size is None
                or effective_rows is None
                or effective_cols is None
                or effective_schema is None
                or not effective_parser
                or not effective_parser_ver
                or effective_contract_ver is None
            ):
                raise DatasetValidationError(
                    "parquet_storage_key, parquet_sha256, parquet_file_size_bytes, "
                    "row_count, col_count, schema_json, parser_name, parser_version, "
                    "and schema_contract_version are required before marking version processed."
                )

        if target_status is DatasetVersionStatus.READY:
            effective_key = (
                meta.parquet_storage_key
                if meta.parquet_storage_key is not None
                else version.parquet_storage_key
            )
            effective_sha = meta.sha256 if meta.sha256 is not None else version.sha256
            effective_size = (
                meta.file_size_bytes
                if meta.file_size_bytes is not None
                else version.file_size_bytes
            )
            effective_rows = meta.row_count if meta.row_count is not None else version.row_count
            effective_cols = meta.col_count if meta.col_count is not None else version.col_count
            if (
                not effective_key
                or not effective_sha
                or effective_size is None
                or effective_rows is None
                or effective_cols is None
            ):
                raise DatasetValidationError(
                    "parquet_storage_key, sha256, file_size_bytes, row_count, and col_count "
                    "are required before marking version ready."
                )

        effective_error_code = (
            meta.error_code if target_status is DatasetVersionStatus.FAILED else None
        )
        return await self._repository.update_version_processing_state(
            session,
            version,
            status=target_status.value,
            error_code=effective_error_code,
            parquet_storage_key=meta.parquet_storage_key,
            file_size_bytes=meta.file_size_bytes,
            sha256=meta.sha256,
            parquet_file_size_bytes=meta.parquet_file_size_bytes,
            parquet_sha256=meta.parquet_sha256,
            parser_name=meta.parser_name,
            parser_version=meta.parser_version,
            schema_contract_version=meta.schema_contract_version,
            row_count=meta.row_count,
            col_count=meta.col_count,
            schema_json=meta.table_schema,
            profile_json=meta.profile_json,
            quality_report_json=meta.quality_report_json,
            quality_score=meta.quality_score,
        )

    async def set_current_version(
        self,
        session: AsyncSession,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        version_id: UUID,
        *,
        now: datetime | None = None,
    ) -> Dataset:
        """Safely promote a ``ready`` version belonging to the exact dataset & workspace."""
        dataset = await self._repository.get_dataset_for_update(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset_id,
        )
        if dataset is None:
            raise DatasetNotFoundError()
        if DatasetStatus(dataset.status) is DatasetStatus.DELETED:
            raise InvalidDatasetStateTransitionError(
                "Cannot change current version of a deleted dataset."
            )

        version = await self._repository.get_version_for_update(
            session,
            workspace_id=workspace_context.workspace_id,
            dataset_id=dataset.id,
            version_id=version_id,
        )
        if version is None:
            raise DatasetVersionNotFoundError()
        if DatasetVersionStatus(version.status) is not DatasetVersionStatus.READY:
            raise DatasetValidationError("Only a ready version can be promoted as current.")

        ts = (now or datetime.now(UTC)).astimezone(UTC)
        return await self._repository.set_current_version(
            session,
            dataset,
            version_id=version.id,
            now=ts,
        )
