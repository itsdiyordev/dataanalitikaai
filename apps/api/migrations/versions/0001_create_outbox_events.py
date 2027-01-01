"""Create durable outbox_events table for Transactional Outbox.

Revision ID: 0001_create_outbox_events
Revises:
Create Date: 2027-01-01 18:45:00+05:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_create_outbox_events"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create ``outbox_events`` table with constraints and partial indexes."""
    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("schema_version", sa.String(length=32), nullable=False),
        sa.Column("aggregate_type", sa.String(length=64), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("correlation_id", sa.String(length=128), nullable=True),
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("lease_owner", sa.String(length=128), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_code", sa.String(length=64), nullable=True),
        sa.Column("last_error_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name=op.f("ck_outbox_events_attempt_count_non_negative"),
        ),
        sa.CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name=op.f("ck_outbox_events_payload_is_object"),
        ),
        sa.CheckConstraint(
            "length(btrim(event_type)) > 0",
            name=op.f("ck_outbox_events_event_type_non_empty"),
        ),
        sa.CheckConstraint(
            "length(btrim(schema_version)) > 0",
            name=op.f("ck_outbox_events_schema_version_non_empty"),
        ),
        sa.CheckConstraint(
            "length(btrim(aggregate_type)) > 0",
            name=op.f("ck_outbox_events_aggregate_type_non_empty"),
        ),
        sa.CheckConstraint(
            "idempotency_key IS NULL OR length(btrim(idempotency_key)) > 0",
            name=op.f("ck_outbox_events_idempotency_key_non_empty"),
        ),
        sa.CheckConstraint(
            "(lease_owner IS NULL AND lease_expires_at IS NULL) "
            "OR (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name=op.f("ck_outbox_events_lease_consistency"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_outbox_events")),
    )
    op.create_index(
        "uq_outbox_events_idempotency_key",
        "outbox_events",
        ["idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "ix_outbox_events_pending_dispatch",
        "outbox_events",
        ["next_attempt_at", "created_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.create_index(
        "ix_outbox_events_lease_recovery",
        "outbox_events",
        ["lease_expires_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL AND lease_expires_at IS NOT NULL"),
    )
    op.create_index(
        "ix_outbox_events_aggregate",
        "outbox_events",
        ["aggregate_type", "aggregate_id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop ``outbox_events`` indexes and table."""
    op.drop_index("ix_outbox_events_aggregate", table_name="outbox_events")
    op.drop_index("ix_outbox_events_lease_recovery", table_name="outbox_events")
    op.drop_index("ix_outbox_events_pending_dispatch", table_name="outbox_events")
    op.drop_index("uq_outbox_events_idempotency_key", table_name="outbox_events")
    op.drop_table("outbox_events")
