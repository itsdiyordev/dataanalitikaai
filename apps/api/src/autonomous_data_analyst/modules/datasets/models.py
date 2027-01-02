"""SQLAlchemy ORM models for Dataset Registry & Versioning (MOD-05, ADR-008).

PostgreSQL enforces strict composite tenant/ownership integrity:
- ``dataset_versions(dataset_id, workspace_id)`` -> ``datasets(id, workspace_id)``
- ``datasets(id, workspace_id, current_version_id)`` ->
  ``dataset_versions(dataset_id, workspace_id, id)``
- ``dataset_versions(dataset_id, workspace_id, parent_version_id)`` ->
  ``dataset_versions(dataset_id, workspace_id, id)``
- ``UNIQUE(dataset_id, version_number)``

Application-level scoping via ``WorkspaceContext`` is mandatory; PostgreSQL RLS
(``OD-014``) remains OPEN and is NOT implemented here.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from autonomous_data_analyst.infrastructure.database.base import Base, CreatedAtUTC, UpdatedAtUTC


class Dataset(Base):
    """Logical dataset owned by a single workspace."""

    __tablename__ = "datasets"
    __table_args__ = (
        UniqueConstraint("id", "workspace_id", name="uq_datasets_id_workspace"),
        ForeignKeyConstraint(
            ["id", "workspace_id", "current_version_id"],
            [
                "dataset_versions.dataset_id",
                "dataset_versions.workspace_id",
                "dataset_versions.id",
            ],
            name="fk_datasets_current_version_scope",
            use_alter=True,
        ),
        CheckConstraint("length(btrim(name)) > 0", name="name_non_empty"),
        CheckConstraint("jsonb_typeof(tags) = 'array'", name="tags_array"),
        CheckConstraint("octet_length(tags::text) <= 4096", name="tags_size_limit"),
        CheckConstraint(
            "status IN ('active', 'archived', 'deleted')",
            name="status_allowlist",
        ),
        CheckConstraint(
            "(status = 'deleted' AND deleted_at IS NOT NULL) OR "
            "(status <> 'deleted' AND deleted_at IS NULL)",
            name="deleted_at_matches_status",
        ),
        Index("ix_datasets_workspace_status_updated", "workspace_id", "status", "updated_at"),
        Index("ix_datasets_workspace_name", "workspace_id", "name"),
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    workspace_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
    )
    created_by: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    tags: Mapped[list[str]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=text("'[]'::jsonb"),
    )
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text("'active'"),
    )
    current_version_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[CreatedAtUTC]
    updated_at: Mapped[UpdatedAtUTC]


class DatasetVersion(Base):
    """Immutable version record of a logical dataset (ADR-008)."""

    __tablename__ = "dataset_versions"
    __table_args__ = (
        UniqueConstraint(
            "dataset_id",
            "version_number",
            name="uq_dataset_versions_dataset_version_number",
        ),
        UniqueConstraint(
            "dataset_id",
            "workspace_id",
            "id",
            name="uq_dataset_versions_dataset_ws_id",
        ),
        ForeignKeyConstraint(
            ["dataset_id", "workspace_id"],
            ["datasets.id", "datasets.workspace_id"],
            name="fk_dataset_versions_dataset_workspace",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["dataset_id", "workspace_id", "parent_version_id"],
            [
                "dataset_versions.dataset_id",
                "dataset_versions.workspace_id",
                "dataset_versions.id",
            ],
            name="fk_dataset_versions_parent_scope",
        ),
        CheckConstraint("version_number > 0", name="version_number_positive"),
        CheckConstraint(
            "length(btrim(original_filename)) > 0",
            name="original_filename_non_empty",
        ),
        CheckConstraint(
            "file_format IN ('csv', 'parquet', 'xlsx')",
            name="file_format_allowlist",
        ),
        CheckConstraint(
            "file_size_bytes IS NULL OR file_size_bytes >= 0",
            name="file_size_non_negative",
        ),
        CheckConstraint(
            "sha256 IS NULL OR (length(sha256) = 64 AND sha256 ~ '^[0-9a-f]{64}$')",
            name="sha256_hex64",
        ),
        CheckConstraint("row_count IS NULL OR row_count >= 0", name="row_count_non_negative"),
        CheckConstraint("col_count IS NULL OR col_count >= 0", name="col_count_non_negative"),
        CheckConstraint(
            "status IN ('uploaded', 'validating', 'converting', 'processed', "
            "'profiling', 'ready', 'failed')",
            name="status_allowlist",
        ),
        CheckConstraint(
            "parquet_file_size_bytes IS NULL OR parquet_file_size_bytes >= 0",
            name="parquet_size_non_negative",
        ),
        CheckConstraint(
            "parquet_sha256 IS NULL OR (length(parquet_sha256) = 64 "
            "AND parquet_sha256 ~ '^[0-9a-f]{64}$')",
            name="parquet_sha256_hex64",
        ),
        CheckConstraint(
            "schema_contract_version IS NULL OR schema_contract_version > 0",
            name="schema_contract_version_positive",
        ),
        CheckConstraint(
            "ingestion_attempt_count >= 0",
            name="ingestion_attempt_count_non_negative",
        ),
        CheckConstraint(
            "ingestion_generation_count >= 1",
            name="ingestion_generation_count_positive",
        ),
        CheckConstraint(
            "(ingestion_lease_owner IS NULL AND ingestion_lease_expires_at IS NULL) "
            "OR (ingestion_lease_owner IS NOT NULL AND ingestion_lease_expires_at IS NOT NULL)",
            name="ingestion_lease_consistency",
        ),
        CheckConstraint(
            "(ingestion_completed_attempt_id IS NULL AND ingestion_completed_lease_token IS NULL) "
            "OR (ingestion_completed_attempt_id IS NOT NULL "
            "AND ingestion_completed_lease_token IS NOT NULL)",
            name="ingestion_completed_identity_consistency",
        ),
        CheckConstraint(
            "schema_json IS NULL OR jsonb_typeof(schema_json) IN ('object', 'array')",
            name="schema_json_type",
        ),
        CheckConstraint(
            "profile_json IS NULL OR jsonb_typeof(profile_json) = 'object'",
            name="profile_json_object",
        ),
        CheckConstraint(
            "quality_report_json IS NULL OR jsonb_typeof(quality_report_json) = 'object'",
            name="quality_report_json_object",
        ),
        CheckConstraint(
            "quality_score IS NULL OR (quality_score >= 0 AND quality_score <= 100)",
            name="quality_score_range",
        ),
        CheckConstraint(
            "lineage_spec IS NULL OR jsonb_typeof(lineage_spec) = 'object'",
            name="lineage_spec_object",
        ),
        Index(
            "uq_dataset_versions_raw_storage_key",
            "raw_storage_key",
            unique=True,
            postgresql_where=text("raw_storage_key IS NOT NULL"),
        ),
        Index(
            "uq_dataset_versions_parquet_storage_key",
            "parquet_storage_key",
            unique=True,
            postgresql_where=text("parquet_storage_key IS NOT NULL"),
        ),
        Index(
            "ix_dataset_versions_workspace_dataset_created",
            "workspace_id",
            "dataset_id",
            "created_at",
        ),
        Index("ix_dataset_versions_dataset_status", "dataset_id", "status"),
        Index(
            "ix_dataset_versions_ingestion_lease_expiry",
            "ingestion_lease_expires_at",
            postgresql_where=text("ingestion_lease_owner IS NOT NULL"),
        ),
        Index(
            "ix_dataset_versions_status_updated",
            "status",
            "ingestion_updated_at",
        ),
        Index(
            "ix_dataset_versions_uploaded_recovery",
            "created_at",
            postgresql_where=text("status = 'uploaded' AND ingestion_lease_owner IS NULL"),
        ),
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    dataset_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    workspace_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    parent_version_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    original_filename: Mapped[str] = mapped_column(String(255), nullable=False)
    file_format: Mapped[str] = mapped_column(String(16), nullable=False)
    raw_storage_key: Mapped[str | None] = mapped_column(String(512), nullable=True)
    parquet_storage_key: Mapped[str | None] = mapped_column(String(512), nullable=True)
    file_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    parquet_file_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    parquet_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    parser_name: Mapped[str | None] = mapped_column(String(64), nullable=True)
    parser_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    schema_contract_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    row_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    col_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text("'uploaded'"),
    )
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    ingestion_attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    ingestion_generation_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("1"),
    )
    ingestion_lease_owner: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    ingestion_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ingestion_completed_attempt_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    ingestion_completed_lease_token: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    ingestion_next_attempt_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ingestion_started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ingestion_completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ingestion_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ingestion_last_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    schema_json: Mapped[dict[str, Any] | list[Any] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    profile_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    quality_report_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    quality_score: Mapped[Decimal | None] = mapped_column(Numeric(5, 2), nullable=True)
    lineage_spec: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    created_at: Mapped[CreatedAtUTC]


class DatasetIngestionArtifact(Base):
    """Durable staging and orphan-cleanup ledger for normalized Parquet artifacts (TASK 2.4)."""

    __tablename__ = "dataset_ingestion_artifacts"
    __table_args__ = (
        CheckConstraint(
            "artifact_kind IN ('parquet_normalized')",
            name="kind_allowlist",
        ),
        CheckConstraint(
            "status IN ('staging', 'committed', 'pending_delete', 'deleted')",
            name="status_allowlist",
        ),
        CheckConstraint(
            "sha256 IS NULL OR (length(sha256) = 64 AND sha256 ~ '^[0-9a-f]{64}$')",
            name="sha256_hex64",
        ),
        CheckConstraint(
            "size_bytes IS NULL OR size_bytes >= 0",
            name="size_non_negative",
        ),
        CheckConstraint(
            "delete_attempt_count >= 0",
            name="delete_attempts_non_negative",
        ),
        Index(
            "ix_ingestion_artifacts_cleanup",
            "status",
            "updated_at",
            postgresql_where=text("status IN ('staging', 'pending_delete')"),
        ),
        Index(
            "ix_ingestion_artifacts_version",
            "dataset_version_id",
            "status",
        ),
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    dataset_version_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
    )
    workspace_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    storage_key: Mapped[str] = mapped_column(String(512), nullable=False, unique=True)
    artifact_kind: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text("'parquet_normalized'"),
    )
    attempt_lease_token: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text("'staging'"),
    )
    sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    delete_attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    last_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("clock_timestamp()"),
    )
    updated_at: Mapped[UpdatedAtUTC]
