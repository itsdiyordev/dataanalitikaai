"""Create append-only, hash-chained audit_events table with mutation triggers.

Revision ID: 0006_create_audit_events
Revises: 0005_enforce_workspace_owner_fk
Create Date: 2027-01-02 10:05:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0006_create_audit_events"
down_revision: str | None = "0005_enforce_workspace_owner_fk"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create audit_events table, indexes, and append-only PostgreSQL triggers."""
    op.create_table(
        "audit_events",
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("actor_user_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("workspace_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "timestamp",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("action_type", sa.String(length=64), nullable=False),
        sa.Column("resource_type", sa.String(length=64), nullable=False),
        sa.Column("resource_id", sa.String(length=128), nullable=True),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("trace_id", sa.String(length=128), nullable=True),
        sa.Column(
            "metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("chain_scope_key", sa.String(length=64), nullable=False),
        sa.Column("chain_position", sa.BigInteger(), nullable=False),
        sa.Column("prev_hash", sa.String(length=64), nullable=False),
        sa.Column("entry_hash", sa.String(length=64), nullable=False),
        sa.Column(
            "hash_version",
            sa.String(length=16),
            server_default=sa.text("'sha256-v1'"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('allowed', 'blocked', 'failed')",
            name=op.f("ck_audit_events_status_allowlist"),
        ),
        sa.CheckConstraint(
            "chain_position > 0",
            name=op.f("ck_audit_events_chain_position_positive"),
        ),
        sa.CheckConstraint(
            "length(btrim(action_type)) > 0",
            name=op.f("ck_audit_events_action_type_non_empty"),
        ),
        sa.CheckConstraint(
            "length(btrim(resource_type)) > 0",
            name=op.f("ck_audit_events_resource_type_non_empty"),
        ),
        sa.CheckConstraint(
            "length(prev_hash) = 64 AND prev_hash ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_audit_events_prev_hash_hex64"),
        ),
        sa.CheckConstraint(
            "length(entry_hash) = 64 AND entry_hash ~ '^[0-9a-f]{64}$'",
            name=op.f("ck_audit_events_entry_hash_hex64"),
        ),
        sa.CheckConstraint(
            "hash_version = 'sha256-v1'",
            name=op.f("ck_audit_events_hash_version_v1"),
        ),
        sa.CheckConstraint(
            "jsonb_typeof(metadata) = 'object'",
            name=op.f("ck_audit_events_metadata_object"),
        ),
        sa.CheckConstraint(
            "octet_length(metadata::text) <= 4096",
            name=op.f("ck_audit_events_metadata_size_limit"),
        ),
        sa.CheckConstraint(
            "(workspace_id IS NULL AND chain_scope_key = 'global') OR "
            "(workspace_id IS NOT NULL AND chain_scope_key = 'workspace:' || workspace_id::text)",
            name=op.f("ck_audit_events_chain_scope_matches_workspace"),
        ),
        sa.PrimaryKeyConstraint("event_id", name=op.f("pk_audit_events")),
        sa.UniqueConstraint(
            "chain_scope_key",
            "chain_position",
            name="uq_audit_events_scope_position",
        ),
    )
    op.create_index(
        "ix_audit_events_workspace_timestamp",
        "audit_events",
        ["workspace_id", "timestamp"],
        unique=False,
    )
    op.create_index(
        "ix_audit_events_action_status",
        "audit_events",
        ["action_type", "status"],
        unique=False,
    )
    op.create_index(
        "ix_audit_events_trace_id",
        "audit_events",
        ["trace_id"],
        unique=False,
    )

    # Supplementary database-level append-only safeguard (does not guard against a
    # superuser or table owner who can disable or drop triggers).
    op.execute(
        sa.text(
            """
            CREATE FUNCTION public.prevent_audit_events_mutation()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                RAISE EXCEPTION
                    'audit_events is append-only; % operations are prohibited',
                    TG_OP
                    USING ERRCODE = 'restrict_violation';
            END;
            $$;
            """
        )
    )
    op.execute(
        sa.text(
            """
            CREATE TRIGGER trg_audit_events_no_update_delete
            BEFORE UPDATE OR DELETE ON public.audit_events
            FOR EACH ROW
            EXECUTE FUNCTION public.prevent_audit_events_mutation();
            """
        )
    )
    op.execute(
        sa.text(
            """
            CREATE TRIGGER trg_audit_events_no_truncate
            BEFORE TRUNCATE ON public.audit_events
            FOR EACH STATEMENT
            EXECUTE FUNCTION public.prevent_audit_events_mutation();
            """
        )
    )


def downgrade() -> None:
    """Drop audit triggers, helper function, indexes, and audit_events table."""
    op.execute(
        sa.text("DROP TRIGGER IF EXISTS trg_audit_events_no_truncate ON public.audit_events")
    )
    op.execute(
        sa.text("DROP TRIGGER IF EXISTS trg_audit_events_no_update_delete ON public.audit_events")
    )
    op.execute(sa.text("DROP FUNCTION IF EXISTS public.prevent_audit_events_mutation()"))
    op.drop_index("ix_audit_events_trace_id", table_name="audit_events")
    op.drop_index("ix_audit_events_action_status", table_name="audit_events")
    op.drop_index("ix_audit_events_workspace_timestamp", table_name="audit_events")
    op.drop_table("audit_events")
