"""SQLAlchemy 2.1 ORM model for the durable ``outbox_events`` table (ADR-003, TASK 1.7.2)."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, Index, Integer, String, event, func, inspect, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.engine import Connection
from sqlalchemy.orm import Mapped, Mapper, mapped_column

from autonomous_data_analyst.infrastructure.database.base import Base
from autonomous_data_analyst.infrastructure.outbox.errors import OutboxEventImmutableError

# Fields defining event identity and content: immutable after insertion.
IMMUTABLE_OUTBOX_FIELDS: tuple[str, ...] = (
    "id",
    "event_type",
    "schema_version",
    "aggregate_type",
    "aggregate_id",
    "payload",
    "correlation_id",
    "idempotency_key",
    "created_at",
)

# Fields representing dispatcher delivery state: mutable by the future Dispatcher.
MUTABLE_OUTBOX_DELIVERY_FIELDS: tuple[str, ...] = (
    "attempt_count",
    "next_attempt_at",
    "published_at",
    "lease_owner",
    "lease_expires_at",
    "last_error_code",
    "last_error_at",
)


class OutboxEvent(Base):
    """Durable PostgreSQL Transactional Outbox record.

    NOTE: No foreign key is attached to ``aggregate_id`` yet because domain
    aggregate tables (``analysis_jobs``, ``datasets``) are not introduced in
    Phase 1.7.2. The column supports future logical correlation cleanly.
    """

    __tablename__ = "outbox_events"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False)
    aggregate_type: Mapped[str] = mapped_column(String(64), nullable=False)
    aggregate_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    correlation_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    max_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("20"),
    )
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    last_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_error_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    dead_lettered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        CheckConstraint("attempt_count >= 0", name="attempt_count_non_negative"),
        CheckConstraint("max_attempts >= 1", name="max_attempts_positive"),
        CheckConstraint("jsonb_typeof(payload) = 'object'", name="payload_is_object"),
        CheckConstraint("length(btrim(event_type)) > 0", name="event_type_non_empty"),
        CheckConstraint("length(btrim(schema_version)) > 0", name="schema_version_non_empty"),
        CheckConstraint("length(btrim(aggregate_type)) > 0", name="aggregate_type_non_empty"),
        CheckConstraint(
            "idempotency_key IS NULL OR length(btrim(idempotency_key)) > 0",
            name="idempotency_key_non_empty",
        ),
        CheckConstraint(
            "(lease_owner IS NULL AND lease_expires_at IS NULL) "
            "OR (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="lease_consistency",
        ),
        # Enforces DB-level idempotency while allowing multiple NULL keys.
        Index(
            "uq_outbox_events_idempotency_key",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        # Dispatcher query: WHERE published_at IS NULL AND dead_lettered_at IS NULL
        # AND next_attempt_at <= now() ORDER BY next_attempt_at, created_at FOR UPDATE SKIP LOCKED.
        Index(
            "ix_outbox_events_pending_dispatch",
            "next_attempt_at",
            "created_at",
            postgresql_where=text("published_at IS NULL AND dead_lettered_at IS NULL"),
        ),
        # Stale lease recovery: WHERE published_at IS NULL AND dead_lettered_at IS NULL
        # AND lease_expires_at <= now().
        Index(
            "ix_outbox_events_lease_recovery",
            "lease_expires_at",
            postgresql_where=text(
                "published_at IS NULL AND dead_lettered_at IS NULL AND lease_expires_at IS NOT NULL"
            ),
        ),
        # Operator DLQ inspection lookup.
        Index(
            "ix_outbox_events_dead_lettered",
            "dead_lettered_at",
            postgresql_where=text("dead_lettered_at IS NOT NULL"),
        ),
        # Diagnostic / audit lookup by owning aggregate.
        Index("ix_outbox_events_aggregate", "aggregate_type", "aggregate_id"),
    )


@event.listens_for(OutboxEvent, "before_update")
def _prevent_immutable_field_mutation(
    _mapper: Mapper[OutboxEvent],
    _connection: Connection,
    target: OutboxEvent,
) -> None:
    """Block accidental ORM mutation of event identity/content fields after insert."""
    state = inspect(target)
    for field_name in IMMUTABLE_OUTBOX_FIELDS:
        if state.attrs[field_name].history.has_changes():
            raise OutboxEventImmutableError(
                f"Cannot modify immutable outbox event field '{field_name}'."
            )
