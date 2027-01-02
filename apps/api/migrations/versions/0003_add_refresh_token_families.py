"""Add refresh_token_families table to serialize family-level mutations.

Revision ID: 0003_add_refresh_token_families
Revises: 0002_create_identity_auth_tables
Create Date: 2027-01-02 09:15:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0003_add_refresh_token_families"
down_revision: str | None = "0002_create_identity_auth_tables"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create ``refresh_token_families``, backfill existing rows, and enforce FK."""
    op.create_table(
        "refresh_token_families",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revocation_reason", sa.String(length=64), nullable=True),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name=op.f("fk_refresh_token_families_user_id_users"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_refresh_token_families")),
    )
    op.create_index(
        "ix_refresh_token_families_user_active",
        "refresh_token_families",
        ["user_id", "revoked_at"],
        unique=False,
    )
    op.create_index(
        "ix_refresh_token_families_expires_at",
        "refresh_token_families",
        ["expires_at"],
        unique=False,
    )

    # Backfill any pre-existing refresh_tokens rows so FK creation succeeds on upgraded DBs.
    op.execute(
        sa.text(
            """
            INSERT INTO public.refresh_token_families
                (id, user_id, created_at, expires_at, revoked_at, revocation_reason)
            SELECT
                family_id,
                user_id,
                MIN(issued_at),
                MAX(family_expires_at),
                CASE
                    WHEN BOOL_OR(revoked_at IS NOT NULL) THEN MAX(revoked_at)
                    ELSE NULL
                END,
                MAX(revocation_reason)
            FROM public.refresh_tokens
            GROUP BY family_id, user_id
            """
        )
    )

    op.create_foreign_key(
        op.f("fk_refresh_tokens_family_id_refresh_token_families"),
        "refresh_tokens",
        "refresh_token_families",
        ["family_id"],
        ["id"],
        ondelete="CASCADE",
    )


def downgrade() -> None:
    """Remove FK and drop ``refresh_token_families`` without deleting tokens or outbox."""
    op.drop_constraint(
        op.f("fk_refresh_tokens_family_id_refresh_token_families"),
        "refresh_tokens",
        type_="foreignkey",
    )
    op.drop_index("ix_refresh_token_families_expires_at", table_name="refresh_token_families")
    op.drop_index("ix_refresh_token_families_user_active", table_name="refresh_token_families")
    op.drop_table("refresh_token_families")
