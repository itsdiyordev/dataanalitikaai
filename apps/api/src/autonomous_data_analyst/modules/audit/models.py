"""SQLAlchemy ORM model for append-only, hash-chained audit events (FR-083, SEC-019).

Intentional historical-reference design:
- ``actor_user_id`` and ``workspace_id`` deliberately have NO foreign keys to
  ``users`` or ``workspaces`` so that historical security audit events are NEVER
  deleted or mutated via cascade when an account or workspace is removed.
- Database triggers and the restricted ``ada_audit_writer`` role enforce
  append-only protection (supplementary to privileged DBA controls).
"""

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from autonomous_data_analyst.infrastructure.database.base import Base


class AuditEvent(Base):
    """Append-only tamper-evident audit event record."""

    __tablename__ = "audit_events"
    __table_args__ = (
        CheckConstraint("status IN ('allowed', 'blocked', 'failed')", name="status_allowlist"),
        CheckConstraint("chain_position > 0", name="chain_position_positive"),
        CheckConstraint("length(btrim(action_type)) > 0", name="action_type_non_empty"),
        CheckConstraint("length(btrim(resource_type)) > 0", name="resource_type_non_empty"),
        CheckConstraint(
            "length(prev_hash) = 64 AND prev_hash ~ '^[0-9a-f]{64}$'",
            name="prev_hash_hex64",
        ),
        CheckConstraint(
            "length(entry_hash) = 64 AND entry_hash ~ '^[0-9a-f]{64}$'",
            name="entry_hash_hex64",
        ),
        CheckConstraint("hash_version = 'sha256-v1'", name="hash_version_v1"),
        CheckConstraint("jsonb_typeof(metadata) = 'object'", name="metadata_object"),
        CheckConstraint("octet_length(metadata::text) <= 4096", name="metadata_size_limit"),
        CheckConstraint(
            "(workspace_id IS NULL AND chain_scope_key = 'global') OR "
            "(workspace_id IS NOT NULL AND chain_scope_key = 'workspace:' || workspace_id::text)",
            name="chain_scope_matches_workspace",
        ),
        UniqueConstraint(
            "chain_scope_key",
            "chain_position",
            name="uq_audit_events_scope_position",
        ),
        Index("ix_audit_events_workspace_timestamp", "workspace_id", "timestamp"),
        Index("ix_audit_events_action_status", "action_type", "status"),
        Index("ix_audit_events_trace_id", "trace_id"),
    )

    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    actor_user_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    workspace_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    action_type: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    trace_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    event_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )
    chain_scope_key: Mapped[str] = mapped_column(String(64), nullable=False)
    chain_position: Mapped[int] = mapped_column(BigInteger, nullable=False)
    prev_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    entry_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    hash_version: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default=text("'sha256-v1'"),
    )
