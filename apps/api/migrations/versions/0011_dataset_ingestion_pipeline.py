"""Add ingestion pipeline columns, artifacts staging table, and outbox DLQ.

Revision ID: 0011_dataset_ingestion_pipeline
Revises: 0010_upload_recovery_attempts
Create Date: 2027-01-02 17:15:00+05:00

Implements approved TASK 2.4 decisions ING-DEC-01 through ING-DEC-06:
- Additive columns on ``dataset_versions`` for normalized Parquet metadata,
  parser provenance, execution leasing/fencing, durable completion replay
  identity (no raw tokens), retry tracking, and lifecycle timestamps.
- Extends ``ck_dataset_versions_status_allowlist`` with ``'processed'``.
- Creates ``dataset_ingestion_artifacts`` staging/cleanup ledger with
  ``FK -> dataset_versions.id ON DELETE SET NULL`` so keys survive hard delete.
- Adds ``max_attempts`` and ``dead_lettered_at`` to ``outbox_events`` and
  updates partial dispatch/recovery indexes to exclude dead-lettered rows.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0011_dataset_ingestion_pipeline"
down_revision: str | None = "0010_upload_recovery_attempts"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Apply additive TASK 2.4 schema changes."""
    # ------------------------------------------------------------------
    # 1. dataset_versions additive ingestion columns & constraints
    # ------------------------------------------------------------------
    op.add_column(
        "dataset_versions",
        sa.Column("parquet_file_size_bytes", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("parquet_sha256", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("parser_name", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("parser_version", sa.String(length=32), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("schema_contract_version", sa.Integer(), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column(
            "ingestion_attempt_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
    )
    op.add_column(
        "dataset_versions",
        sa.Column(
            "ingestion_generation_count",
            sa.Integer(),
            server_default=sa.text("1"),
            nullable=False,
        ),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_lease_owner", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_completed_attempt_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_completed_lease_token", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_next_attempt_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_started_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_completed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_updated_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "dataset_versions",
        sa.Column("ingestion_last_error_code", sa.String(length=64), nullable=True),
    )

    op.drop_constraint(
        op.f("ck_dataset_versions_status_allowlist"),
        "dataset_versions",
        type_="check",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_status_allowlist"),
        "dataset_versions",
        "status IN ('uploaded', 'validating', 'converting', 'processed', "
        "'profiling', 'ready', 'failed')",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_parquet_size_non_negative"),
        "dataset_versions",
        "parquet_file_size_bytes IS NULL OR parquet_file_size_bytes >= 0",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_parquet_sha256_hex64"),
        "dataset_versions",
        "parquet_sha256 IS NULL OR (length(parquet_sha256) = 64 "
        "AND parquet_sha256 ~ '^[0-9a-f]{64}$')",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_schema_contract_version_positive"),
        "dataset_versions",
        "schema_contract_version IS NULL OR schema_contract_version > 0",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_ingestion_attempt_count_non_negative"),
        "dataset_versions",
        "ingestion_attempt_count >= 0",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_ingestion_generation_count_positive"),
        "dataset_versions",
        "ingestion_generation_count >= 1",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_ingestion_lease_consistency"),
        "dataset_versions",
        "(ingestion_lease_owner IS NULL AND ingestion_lease_expires_at IS NULL) "
        "OR (ingestion_lease_owner IS NOT NULL AND ingestion_lease_expires_at IS NOT NULL)",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_ingestion_completed_identity_consistency"),
        "dataset_versions",
        "(ingestion_completed_attempt_id IS NULL AND ingestion_completed_lease_token IS NULL) "
        "OR (ingestion_completed_attempt_id IS NOT NULL "
        "AND ingestion_completed_lease_token IS NOT NULL)",
    )

    op.create_index(
        "ix_dataset_versions_ingestion_lease_expiry",
        "dataset_versions",
        ["ingestion_lease_expires_at"],
        unique=False,
        postgresql_where=sa.text("ingestion_lease_owner IS NOT NULL"),
    )
    op.create_index(
        "ix_dataset_versions_status_updated",
        "dataset_versions",
        ["status", "ingestion_updated_at"],
        unique=False,
    )
    op.create_index(
        "ix_dataset_versions_uploaded_recovery",
        "dataset_versions",
        ["created_at"],
        unique=False,
        postgresql_where=sa.text("status = 'uploaded' AND ingestion_lease_owner IS NULL"),
    )

    # ------------------------------------------------------------------
    # 2. dataset_ingestion_artifacts staging & orphan cleanup table
    # ------------------------------------------------------------------
    op.create_table(
        "dataset_ingestion_artifacts",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("dataset_version_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("storage_key", sa.String(length=512), nullable=False),
        sa.Column(
            "artifact_kind",
            sa.String(length=32),
            server_default=sa.text("'parquet_normalized'"),
            nullable=False,
        ),
        sa.Column("attempt_lease_token", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'staging'"),
            nullable=False,
        ),
        sa.Column("sha256", sa.String(length=64), nullable=True),
        sa.Column("size_bytes", sa.BigInteger(), nullable=True),
        sa.Column(
            "delete_attempt_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
        sa.Column("last_error_code", sa.String(length=64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("clock_timestamp()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "artifact_kind IN ('parquet_normalized')",
            name=op.f("ck_dataset_ingestion_artifacts_kind_allowlist"),
        ),
        sa.CheckConstraint(
            "status IN ('staging', 'committed', 'pending_delete', 'deleted')",
            name=op.f("ck_dataset_ingestion_artifacts_status_allowlist"),
        ),
        sa.CheckConstraint(
            "sha256 IS NULL OR (length(sha256) = 64 AND sha256 ~ '^[0-9a-f]{64}$')",
            name=op.f("ck_dataset_ingestion_artifacts_sha256_hex64"),
        ),
        sa.CheckConstraint(
            "size_bytes IS NULL OR size_bytes >= 0",
            name=op.f("ck_dataset_ingestion_artifacts_size_non_negative"),
        ),
        sa.CheckConstraint(
            "delete_attempt_count >= 0",
            name=op.f("ck_dataset_ingestion_artifacts_delete_attempts_non_negative"),
        ),
        sa.ForeignKeyConstraint(
            ["dataset_version_id"],
            ["dataset_versions.id"],
            name=op.f("fk_dataset_ingestion_artifacts_dataset_version_id_dataset_versions"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_dataset_ingestion_artifacts")),
        sa.UniqueConstraint(
            "storage_key",
            name=op.f("uq_dataset_ingestion_artifacts_storage_key"),
        ),
    )
    op.create_index(
        "ix_ingestion_artifacts_cleanup",
        "dataset_ingestion_artifacts",
        ["status", "updated_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('staging', 'pending_delete')"),
    )
    op.create_index(
        "ix_ingestion_artifacts_version",
        "dataset_ingestion_artifacts",
        ["dataset_version_id", "status"],
        unique=False,
    )

    # ------------------------------------------------------------------
    # 3. outbox_events DLQ columns & updated partial indexes
    # ------------------------------------------------------------------
    op.add_column(
        "outbox_events",
        sa.Column(
            "max_attempts",
            sa.Integer(),
            server_default=sa.text("20"),
            nullable=False,
        ),
    )
    op.add_column(
        "outbox_events",
        sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_check_constraint(
        op.f("ck_outbox_events_max_attempts_positive"),
        "outbox_events",
        "max_attempts >= 1",
    )

    op.drop_index("ix_outbox_events_pending_dispatch", table_name="outbox_events")
    op.create_index(
        "ix_outbox_events_pending_dispatch",
        "outbox_events",
        ["next_attempt_at", "created_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL AND dead_lettered_at IS NULL"),
    )
    op.drop_index("ix_outbox_events_lease_recovery", table_name="outbox_events")
    op.create_index(
        "ix_outbox_events_lease_recovery",
        "outbox_events",
        ["lease_expires_at"],
        unique=False,
        postgresql_where=sa.text(
            "published_at IS NULL AND dead_lettered_at IS NULL AND lease_expires_at IS NOT NULL"
        ),
    )
    op.create_index(
        "ix_outbox_events_dead_lettered",
        "outbox_events",
        ["dead_lettered_at"],
        unique=False,
        postgresql_where=sa.text("dead_lettered_at IS NOT NULL"),
    )


def downgrade() -> None:
    """Safely revert migration 0011 ONLY when no incompatible data exists."""
    conn = op.get_bind()

    processed_count = conn.execute(
        sa.text("SELECT count(*) FROM public.dataset_versions WHERE status = 'processed'")
    ).scalar_one()
    if processed_count:
        raise RuntimeError(
            f"Refusing to downgrade 0011: {processed_count} dataset_versions row(s) are in "
            "'processed' status."
        )

    unresolved_artifacts = conn.execute(
        sa.text(
            "SELECT count(*) FROM public.dataset_ingestion_artifacts "
            "WHERE status IN ('staging', 'pending_delete')"
        )
    ).scalar_one()
    if unresolved_artifacts:
        raise RuntimeError(
            f"Refusing to downgrade 0011: {unresolved_artifacts} unresolved "
            "dataset_ingestion_artifacts row(s) exist in 'staging' or 'pending_delete'."
        )

    dead_lettered = conn.execute(
        sa.text("SELECT count(*) FROM public.outbox_events WHERE dead_lettered_at IS NOT NULL")
    ).scalar_one()
    if dead_lettered:
        raise RuntimeError(
            f"Refusing to downgrade 0011: {dead_lettered} dead-lettered outbox_events row(s) exist."
        )

    op.drop_index("ix_outbox_events_dead_lettered", table_name="outbox_events")
    op.drop_index("ix_outbox_events_lease_recovery", table_name="outbox_events")
    op.create_index(
        "ix_outbox_events_lease_recovery",
        "outbox_events",
        ["lease_expires_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL AND lease_expires_at IS NOT NULL"),
    )
    op.drop_index("ix_outbox_events_pending_dispatch", table_name="outbox_events")
    op.create_index(
        "ix_outbox_events_pending_dispatch",
        "outbox_events",
        ["next_attempt_at", "created_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.drop_constraint(
        op.f("ck_outbox_events_max_attempts_positive"),
        "outbox_events",
        type_="check",
    )
    op.drop_column("outbox_events", "dead_lettered_at")
    op.drop_column("outbox_events", "max_attempts")

    op.drop_index("ix_ingestion_artifacts_version", table_name="dataset_ingestion_artifacts")
    op.drop_index("ix_ingestion_artifacts_cleanup", table_name="dataset_ingestion_artifacts")
    op.drop_table("dataset_ingestion_artifacts")

    op.drop_index("ix_dataset_versions_uploaded_recovery", table_name="dataset_versions")
    op.drop_index("ix_dataset_versions_status_updated", table_name="dataset_versions")
    op.drop_index("ix_dataset_versions_ingestion_lease_expiry", table_name="dataset_versions")

    for ck_name in (
        "ck_dataset_versions_ingestion_completed_identity_consistency",
        "ck_dataset_versions_ingestion_lease_consistency",
        "ck_dataset_versions_ingestion_generation_count_positive",
        "ck_dataset_versions_ingestion_attempt_count_non_negative",
        "ck_dataset_versions_schema_contract_version_positive",
        "ck_dataset_versions_parquet_sha256_hex64",
        "ck_dataset_versions_parquet_size_non_negative",
    ):
        op.drop_constraint(op.f(ck_name), "dataset_versions", type_="check")

    op.drop_constraint(
        op.f("ck_dataset_versions_status_allowlist"),
        "dataset_versions",
        type_="check",
    )
    op.create_check_constraint(
        op.f("ck_dataset_versions_status_allowlist"),
        "dataset_versions",
        "status IN ('uploaded', 'validating', 'converting', 'profiling', 'ready', 'failed')",
    )

    for col_name in (
        "ingestion_last_error_code",
        "ingestion_updated_at",
        "ingestion_completed_at",
        "ingestion_started_at",
        "ingestion_next_attempt_at",
        "ingestion_completed_lease_token",
        "ingestion_completed_attempt_id",
        "ingestion_lease_expires_at",
        "ingestion_lease_owner",
        "ingestion_generation_count",
        "ingestion_attempt_count",
        "schema_contract_version",
        "parser_version",
        "parser_name",
        "parquet_sha256",
        "parquet_file_size_bytes",
    ):
        op.drop_column("dataset_versions", col_name)
