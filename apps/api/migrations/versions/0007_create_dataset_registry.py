"""Create datasets and dataset_versions tables with composite integrity FKs.

Revision ID: 0007_create_dataset_registry
Revises: 0006_create_audit_events
Create Date: 2027-01-02 12:55:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0007_create_dataset_registry"
down_revision: str | None = "0006_create_audit_events"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create datasets and dataset_versions tables and composite ownership FKs."""
    op.create_table(
        "datasets",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "tags",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'active'"),
            nullable=False,
        ),
        sa.Column("current_version_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("length(btrim(name)) > 0", name=op.f("ck_datasets_name_non_empty")),
        sa.CheckConstraint("jsonb_typeof(tags) = 'array'", name=op.f("ck_datasets_tags_array")),
        sa.CheckConstraint(
            "octet_length(tags::text) <= 4096",
            name=op.f("ck_datasets_tags_size_limit"),
        ),
        sa.CheckConstraint(
            "status IN ('active', 'archived', 'deleted')",
            name=op.f("ck_datasets_status_allowlist"),
        ),
        sa.CheckConstraint(
            "(status = 'deleted' AND deleted_at IS NOT NULL) OR "
            "(status <> 'deleted' AND deleted_at IS NULL)",
            name=op.f("ck_datasets_deleted_at_matches_status"),
        ),
        sa.ForeignKeyConstraint(
            ["workspace_id"],
            ["workspaces.id"],
            name=op.f("fk_datasets_workspace_id_workspaces"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["created_by"],
            ["users.id"],
            name=op.f("fk_datasets_created_by_users"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_datasets")),
        sa.UniqueConstraint("id", "workspace_id", name="uq_datasets_id_workspace"),
    )
    op.create_index(
        "ix_datasets_workspace_status_updated",
        "datasets",
        ["workspace_id", "status", "updated_at"],
        unique=False,
    )
    op.create_index(
        "ix_datasets_workspace_name",
        "datasets",
        ["workspace_id", "name"],
        unique=False,
    )

    op.create_table(
        "dataset_versions",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("dataset_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version_number", sa.Integer(), nullable=False),
        sa.Column("parent_version_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("original_filename", sa.String(length=255), nullable=False),
        sa.Column("file_format", sa.String(length=16), nullable=False),
        sa.Column("raw_storage_key", sa.String(length=512), nullable=True),
        sa.Column("parquet_storage_key", sa.String(length=512), nullable=True),
        sa.Column("file_size_bytes", sa.BigInteger(), nullable=True),
        sa.Column("sha256", sa.String(length=64), nullable=True),
        sa.Column("row_count", sa.BigInteger(), nullable=True),
        sa.Column("col_count", sa.Integer(), nullable=True),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'uploaded'"),
            nullable=False,
        ),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("schema_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("profile_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("quality_report_json", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("quality_score", sa.Numeric(precision=5, scale=2), nullable=True),
        sa.Column("lineage_spec", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "version_number > 0",
            name=op.f("ck_dataset_versions_version_number_positive"),
        ),
        sa.CheckConstraint(
            "length(btrim(original_filename)) > 0",
            name=op.f("ck_dataset_versions_original_filename_non_empty"),
        ),
        sa.CheckConstraint(
            "file_format IN ('csv', 'parquet', 'xlsx')",
            name=op.f("ck_dataset_versions_file_format_allowlist"),
        ),
        sa.CheckConstraint(
            "file_size_bytes IS NULL OR file_size_bytes >= 0",
            name=op.f("ck_dataset_versions_file_size_non_negative"),
        ),
        sa.CheckConstraint(
            "sha256 IS NULL OR (length(sha256) = 64 AND sha256 ~ '^[0-9a-f]{64}$')",
            name=op.f("ck_dataset_versions_sha256_hex64"),
        ),
        sa.CheckConstraint(
            "row_count IS NULL OR row_count >= 0",
            name=op.f("ck_dataset_versions_row_count_non_negative"),
        ),
        sa.CheckConstraint(
            "col_count IS NULL OR col_count >= 0",
            name=op.f("ck_dataset_versions_col_count_non_negative"),
        ),
        sa.CheckConstraint(
            "status IN ('uploaded', 'validating', 'converting', 'profiling', 'ready', 'failed')",
            name=op.f("ck_dataset_versions_status_allowlist"),
        ),
        sa.CheckConstraint(
            "schema_json IS NULL OR jsonb_typeof(schema_json) IN ('object', 'array')",
            name=op.f("ck_dataset_versions_schema_json_type"),
        ),
        sa.CheckConstraint(
            "profile_json IS NULL OR jsonb_typeof(profile_json) = 'object'",
            name=op.f("ck_dataset_versions_profile_json_object"),
        ),
        sa.CheckConstraint(
            "quality_report_json IS NULL OR jsonb_typeof(quality_report_json) = 'object'",
            name=op.f("ck_dataset_versions_quality_report_json_object"),
        ),
        sa.CheckConstraint(
            "quality_score IS NULL OR (quality_score >= 0 AND quality_score <= 100)",
            name=op.f("ck_dataset_versions_quality_score_range"),
        ),
        sa.CheckConstraint(
            "lineage_spec IS NULL OR jsonb_typeof(lineage_spec) = 'object'",
            name=op.f("ck_dataset_versions_lineage_spec_object"),
        ),
        sa.ForeignKeyConstraint(
            ["dataset_id", "workspace_id"],
            ["datasets.id", "datasets.workspace_id"],
            name="fk_dataset_versions_dataset_workspace",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["dataset_id", "workspace_id", "parent_version_id"],
            [
                "dataset_versions.dataset_id",
                "dataset_versions.workspace_id",
                "dataset_versions.id",
            ],
            name="fk_dataset_versions_parent_scope",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_dataset_versions")),
        sa.UniqueConstraint(
            "dataset_id",
            "version_number",
            name="uq_dataset_versions_dataset_version_number",
        ),
        sa.UniqueConstraint(
            "dataset_id",
            "workspace_id",
            "id",
            name="uq_dataset_versions_dataset_ws_id",
        ),
    )
    op.create_index(
        "uq_dataset_versions_raw_storage_key",
        "dataset_versions",
        ["raw_storage_key"],
        unique=True,
        postgresql_where=sa.text("raw_storage_key IS NOT NULL"),
    )
    op.create_index(
        "uq_dataset_versions_parquet_storage_key",
        "dataset_versions",
        ["parquet_storage_key"],
        unique=True,
        postgresql_where=sa.text("parquet_storage_key IS NOT NULL"),
    )
    op.create_index(
        "ix_dataset_versions_workspace_dataset_created",
        "dataset_versions",
        ["workspace_id", "dataset_id", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_dataset_versions_dataset_status",
        "dataset_versions",
        ["dataset_id", "status"],
        unique=False,
    )

    # Composite FK guaranteeing datasets.current_version_id belongs strictly
    # to the exact same (dataset_id, workspace_id).
    op.create_foreign_key(
        "fk_datasets_current_version_scope",
        source_table="datasets",
        referent_table="dataset_versions",
        local_cols=["id", "workspace_id", "current_version_id"],
        remote_cols=["dataset_id", "workspace_id", "id"],
    )


def downgrade() -> None:
    """Drop dataset registry tables without affecting Phase 1 tables or data."""
    op.drop_constraint(
        "fk_datasets_current_version_scope",
        table_name="datasets",
        type_="foreignkey",
    )
    op.drop_index("ix_dataset_versions_dataset_status", table_name="dataset_versions")
    op.drop_index(
        "ix_dataset_versions_workspace_dataset_created",
        table_name="dataset_versions",
    )
    op.drop_index(
        "uq_dataset_versions_parquet_storage_key",
        table_name="dataset_versions",
    )
    op.drop_index(
        "uq_dataset_versions_raw_storage_key",
        table_name="dataset_versions",
    )
    op.drop_table("dataset_versions")
    op.drop_index("ix_datasets_workspace_name", table_name="datasets")
    op.drop_index("ix_datasets_workspace_status_updated", table_name="datasets")
    op.drop_table("datasets")
