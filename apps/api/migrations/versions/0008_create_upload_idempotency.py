"""Create durable upload_idempotency_keys table for TASK 2.2.

Revision ID: 0008_create_upload_idempotency
Revises: 0007_create_dataset_registry
Create Date: 2027-01-02 13:20:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0008_create_upload_idempotency"
down_revision: str | None = "0007_create_dataset_registry"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create upload_idempotency_keys table scoped by (workspace_id, user_id, key)."""
    op.create_table(
        "upload_idempotency_keys",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("operation_type", sa.String(length=32), nullable=False),
        sa.Column("target_dataset_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("request_fingerprint", sa.String(length=64), nullable=False),
        sa.Column(
            "status",
            sa.String(length=24),
            server_default=sa.text("'in_progress'"),
            nullable=False,
        ),
        sa.Column("response_dataset_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("response_version_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("response_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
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
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "length(btrim(idempotency_key)) >= 8",
            name=op.f("ck_upload_idempotency_keys_key_min_len"),
        ),
        sa.CheckConstraint(
            "operation_type IN ('create_dataset', 'create_version')",
            name=op.f("ck_upload_idempotency_keys_operation_allowlist"),
        ),
        sa.CheckConstraint(
            "length(request_fingerprint) = 64 AND request_fingerprint ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_upload_idempotency_keys_fingerprint_hex64"),
        ),
        sa.CheckConstraint(
            "status IN ('in_progress', 'completed', 'failed')",
            name=op.f("ck_upload_idempotency_keys_status_allowlist"),
        ),
        sa.CheckConstraint(
            "response_payload IS NULL OR jsonb_typeof(response_payload) = 'object'",
            name=op.f("ck_upload_idempotency_keys_response_payload_object"),
        ),
        sa.ForeignKeyConstraint(
            ["workspace_id"],
            ["workspaces.id"],
            name=op.f("fk_upload_idempotency_keys_workspace_id_workspaces"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name=op.f("fk_upload_idempotency_keys_user_id_users"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_upload_idempotency_keys")),
        sa.UniqueConstraint(
            "workspace_id",
            "user_id",
            "idempotency_key",
            name="uq_upload_idempotency_scope_key",
        ),
    )
    op.create_index(
        "ix_upload_idempotency_status_expires",
        "upload_idempotency_keys",
        ["status", "expires_at"],
        unique=False,
    )


def downgrade() -> None:
    """Drop upload_idempotency_keys cleanly without modifying TASK 2.1 or Phase 1 tables."""
    op.drop_index(
        "ix_upload_idempotency_status_expires",
        table_name="upload_idempotency_keys",
    )
    op.drop_table("upload_idempotency_keys")
