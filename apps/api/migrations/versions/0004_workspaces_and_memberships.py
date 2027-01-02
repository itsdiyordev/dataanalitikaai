"""Create workspaces and workspace_memberships tables with user backfill.

Revision ID: 0004_workspaces_and_memberships
Revises: 0003_add_refresh_token_families
Create Date: 2027-01-02 09:30:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0004_workspaces_and_memberships"
down_revision: str | None = "0003_add_refresh_token_families"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create personal-workspace tables and backfill existing users deterministically."""
    op.create_table(
        "workspaces",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column(
            "workspace_type",
            sa.String(length=32),
            server_default=sa.text("'personal'"),
            nullable=False,
        ),
        sa.Column("owner_user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'active'"),
            nullable=False,
        ),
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
        sa.CheckConstraint(
            "length(btrim(name)) > 0",
            name=op.f("ck_workspaces_name_non_empty"),
        ),
        sa.CheckConstraint(
            "workspace_type = 'personal'",
            name=op.f("ck_workspaces_type_personal_only"),
        ),
        sa.CheckConstraint(
            "status IN ('active', 'disabled')",
            name=op.f("ck_workspaces_status_allowlist"),
        ),
        sa.ForeignKeyConstraint(
            ["owner_user_id"],
            ["users.id"],
            name=op.f("fk_workspaces_owner_user_id_users"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_workspaces")),
        sa.UniqueConstraint("id", "owner_user_id", name="uq_workspaces_id_owner"),
    )
    op.create_index(
        "uq_workspaces_personal_owner",
        "workspaces",
        ["owner_user_id"],
        unique=True,
        postgresql_where=sa.text("workspace_type = 'personal'"),
    )
    op.create_index(
        "ix_workspaces_owner_status",
        "workspaces",
        ["owner_user_id", "status"],
        unique=False,
    )

    op.create_table(
        "workspace_memberships",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "role",
            sa.String(length=32),
            server_default=sa.text("'owner'"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'active'"),
            nullable=False,
        ),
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
        sa.CheckConstraint("role = 'owner'", name=op.f("ck_workspace_memberships_role_owner_only")),
        sa.CheckConstraint(
            "status IN ('active', 'inactive')",
            name=op.f("ck_workspace_memberships_status_allowlist"),
        ),
        sa.ForeignKeyConstraint(
            ["workspace_id"],
            ["workspaces.id"],
            name=op.f("fk_workspace_memberships_workspace_id_workspaces"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name=op.f("fk_workspace_memberships_user_id_users"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_workspace_memberships")),
        sa.UniqueConstraint(
            "workspace_id",
            "user_id",
            name="uq_workspace_memberships_workspace_user",
        ),
    )
    op.create_index(
        "uq_workspace_memberships_active_owner",
        "workspace_memberships",
        ["workspace_id"],
        unique=True,
        postgresql_where=sa.text("role = 'owner' AND status = 'active'"),
    )
    op.create_index(
        "ix_workspace_memberships_user_status",
        "workspace_memberships",
        ["user_id", "status"],
        unique=False,
    )

    # Deterministic transactional backfill for existing users (preserves all auth/outbox state).
    op.execute(
        sa.text(
            """
            INSERT INTO public.workspaces (id, name, workspace_type, owner_user_id, status)
            SELECT
                gen_random_uuid(),
                CASE
                    WHEN u.locale = 'ru' THEN 'Персональное пространство'
                    ELSE 'Personal Workspace'
                END,
                'personal',
                u.id,
                'active'
            FROM public.users AS u
            WHERE NOT EXISTS (
                SELECT 1
                FROM public.workspaces AS w
                WHERE w.owner_user_id = u.id
                  AND w.workspace_type = 'personal'
            )
            """
        )
    )
    op.execute(
        sa.text(
            """
            INSERT INTO public.workspace_memberships (id, workspace_id, user_id, role, status)
            SELECT
                gen_random_uuid(),
                w.id,
                w.owner_user_id,
                'owner',
                'active'
            FROM public.workspaces AS w
            WHERE w.workspace_type = 'personal'
              AND NOT EXISTS (
                  SELECT 1
                  FROM public.workspace_memberships AS m
                  WHERE m.workspace_id = w.id
                    AND m.user_id = w.owner_user_id
              )
            """
        )
    )


def downgrade() -> None:
    """Drop workspace tables cleanly without modifying users, refresh tokens, or outbox."""
    op.drop_index("ix_workspace_memberships_user_status", table_name="workspace_memberships")
    op.drop_index("uq_workspace_memberships_active_owner", table_name="workspace_memberships")
    op.drop_table("workspace_memberships")
    op.drop_index("ix_workspaces_owner_status", table_name="workspaces")
    op.drop_index("uq_workspaces_personal_owner", table_name="workspaces")
    op.drop_table("workspaces")
