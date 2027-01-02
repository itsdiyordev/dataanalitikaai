"""Add durable internal recovery tracking for unkeyed uploads (TASK 2.2 round 2).

Revision ID: 0010_upload_recovery_attempts
Revises: 0009_harden_upload_idempotency
Create Date: 2027-01-02 14:30:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010_upload_recovery_attempts"
down_revision: str | None = "0009_harden_upload_idempotency"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Allow durable internal attempt rows without a client-supplied Idempotency-Key.

    PostgreSQL UNIQUE (workspace_id, user_id, idempotency_key) treats NULL keys as
    distinct, so unkeyed attempts never collide with each other or with client keys.
    ``is_client_idempotent`` cleanly separates client idempotency replay semantics
    from internal crash-recovery semantics.
    """
    op.add_column(
        "upload_idempotency_keys",
        sa.Column(
            "is_client_idempotent",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
    )
    op.alter_column(
        "upload_idempotency_keys",
        "idempotency_key",
        existing_type=sa.String(length=128),
        nullable=True,
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_key_min_len"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_key_min_len"),
        "upload_idempotency_keys",
        "idempotency_key IS NULL OR length(btrim(idempotency_key)) >= 8",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_client_key_consistency"),
        "upload_idempotency_keys",
        "is_client_idempotent = (idempotency_key IS NOT NULL)",
    )


def downgrade() -> None:
    """Revert to 0009 only when no unkeyed upload-attempt rows exist."""
    bind = op.get_bind()
    unkeyed_count = bind.execute(
        sa.text(
            "SELECT count(*) FROM public.upload_idempotency_keys "
            "WHERE idempotency_key IS NULL OR is_client_idempotent = false"
        )
    ).scalar_one()
    if unkeyed_count > 0:
        raise RuntimeError(
            f"Refusing to downgrade 0010_upload_recovery_attempts: {unkeyed_count} "
            "unkeyed upload-attempt row(s) exist (idempotency_key IS NULL). "
            "Reconcile and archive/remove resolved unkeyed rows before retrying downgrade."
        )

    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_client_key_consistency"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.drop_constraint(
        op.f("ck_upload_idempotency_keys_key_min_len"),
        "upload_idempotency_keys",
        type_="check",
    )
    op.create_check_constraint(
        op.f("ck_upload_idempotency_keys_key_min_len"),
        "upload_idempotency_keys",
        "length(btrim(idempotency_key)) >= 8",
    )
    op.alter_column(
        "upload_idempotency_keys",
        "idempotency_key",
        existing_type=sa.String(length=128),
        nullable=False,
    )
    op.drop_column("upload_idempotency_keys", "is_client_idempotent")
