"""Additive migration hardening upload_idempotency_keys for two-stage durable reservations.

Revision ID: 0009_harden_upload_idempotency
Revises: 0008_create_upload_idempotency
Create Date: 2027-01-02 14:00:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0009_harden_upload_idempotency"
down_revision: str | None = "0008_create_upload_idempotency"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add two-stage fingerprint, fencing token, pending object recovery metadata, and status."""
    op.add_column(
        "upload_idempotency_keys",
        sa.Column("pre_stream_fingerprint", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "upload_idempotency_keys",
        sa.Column("reservation_token", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "upload_idempotency_keys",
        sa.Column("pending_object_key", sa.String(length=128), nullable=True),
    )
    op.add_column(
        "upload_idempotency_keys",
        sa.Column("expected_sha256", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "upload_idempotency_keys",
        sa.Column("expected_size_bytes", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "upload_idempotency_keys",
        sa.Column("last_error_code", sa.String(length=64), nullable=True),
    )

    op.alter_column(
        "upload_idempotency_keys",
        "request_fingerprint",
        existing_type=sa.String(length=64),
        nullable=True,
    )

    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_fingerprint_hex64"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_status_allowlist"),
        "upload_idempotency_keys",
        type_="check",
    )

    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_fingerprint_hex64"),
        "upload_idempotency_keys",
        "request_fingerprint IS NULL OR "
        "(length(request_fingerprint) = 64 AND request_fingerprint ~ '^[0-9a-f]{64}$')",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_pre_fp_hex64"),
        "upload_idempotency_keys",
        "pre_stream_fingerprint IS NULL OR "
        "(length(pre_stream_fingerprint) = 64 AND pre_stream_fingerprint ~ '^[0-9a-f]{64}$')",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_expected_sha256_hex64"),
        "upload_idempotency_keys",
        "expected_sha256 IS NULL OR "
        "(length(expected_sha256) = 64 AND expected_sha256 ~ '^[0-9a-f]{64}$')",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_expected_size_nonneg"),
        "upload_idempotency_keys",
        "expected_size_bytes IS NULL OR expected_size_bytes >= 0",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_status_allowlist"),
        "upload_idempotency_keys",
        "status IN ('in_progress', 'completed', 'failed', 'reconciliation_required')",
    )

    op.create_index(
        "ix_upload_idempotency_pending_object_key",
        "upload_idempotency_keys",
        ["pending_object_key"],
        unique=False,
        postgresql_where=sa.text("pending_object_key IS NOT NULL"),
    )


def downgrade() -> None:
    """Revert additive hardening columns back to 0008 only when no unsafe rows exist."""
    bind = op.get_bind()
    unsafe_count = bind.execute(
        sa.text(
            "SELECT count(*) FROM public.upload_idempotency_keys "
            "WHERE status IN ('in_progress', 'reconciliation_required') "
            "   OR request_fingerprint IS NULL "
            "   OR pending_object_key IS NOT NULL"
        )
    ).scalar_one()
    if unsafe_count > 0:
        raise RuntimeError(
            f"Refusing to downgrade 0009_harden_upload_idempotency: {unsafe_count} active "
            "or unresolved upload_idempotency_keys row(s) exist (status in "
            "'in_progress'/'reconciliation_required', NULL request_fingerprint, or "
            "non-NULL pending_object_key). Reconcile or resolve these records before "
            "retrying downgrade."
        )

    op.drop_index(
        "ix_upload_idempotency_pending_object_key",
        table_name="upload_idempotency_keys",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_status_allowlist"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_expected_size_nonneg"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_expected_sha256_hex64"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_pre_fp_hex64"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_fingerprint_hex64"),
        "upload_idempotency_keys",
        type_="check",
    )

    op.alter_column(
        "upload_idempotency_keys",
        "request_fingerprint",
        existing_type=sa.String(length=64),
        nullable=False,
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_fingerprint_hex64"),
        "upload_idempotency_keys",
        "length(request_fingerprint) = 64 AND request_fingerprint ~ '^[0-9a-f]{64}$'",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_status_allowlist"),
        "upload_idempotency_keys",
        "status IN ('in_progress', 'completed', 'failed')",
    )

    op.drop_column("upload_idempotency_keys", "last_error_code")
    op.drop_column("upload_idempotency_keys", "expected_size_bytes")
    op.drop_column("upload_idempotency_keys", "expected_sha256")
    op.drop_column("upload_idempotency_keys", "pending_object_key")
    op.drop_column("upload_idempotency_keys", "reservation_token")
    op.drop_column("upload_idempotency_keys", "pre_stream_fingerprint")
