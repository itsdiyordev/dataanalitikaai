"""Transactional Outbox Producer writing into a caller-owned AsyncSession.

Critical safety guarantees (TASK 1.7.2.1):
- NEVER calls ``session.commit()`` or ``session.rollback()``.
- NEVER opens an independent DB transaction or alters isolation level.
- NEVER publishes to Redis or invokes Taskiq tasks.
- Uses PostgreSQL ``INSERT ... ON CONFLICT DO NOTHING`` on the partial unique
  index ``uq_outbox_events_idempotency_key`` and **always** raises
  ``DuplicateOutboxEventError`` on a duplicate ``idempotency_key`` (regardless
  of whether the payload matches or differs). This prevents a business
  transaction from silently committing a new business change while omitting
  its required new Outbox event.
- IMPORTANT: Callers MUST allow ``DuplicateOutboxEventError`` to propagate out
  of ``async with session.begin():`` so the enclosing transaction rolls back.
  PostgreSQL ``ON CONFLICT DO NOTHING`` does not automatically abort the
  transaction; swallowing the exception and committing anyway would break
  atomicity.
- Higher-level idempotency ("return previous operation result") belongs in an
  Application Service *outside* the rolled-back business transaction.
- Logs metadata references ONLY (never event payload contents or secrets).
"""

import logging
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.infrastructure.outbox.envelope import OutboxEventEnvelope
from autonomous_data_analyst.infrastructure.outbox.errors import (
    DuplicateOutboxEventError,
    OutboxPersistenceError,
)
from autonomous_data_analyst.infrastructure.outbox.models import OutboxEvent

logger = logging.getLogger("autonomous_data_analyst.outbox.producer")


@dataclass(frozen=True, slots=True)
class OutboxAppendResult:
    """Metadata summary returned after a new outbox event is appended."""

    event_id: UUID
    event_type: str
    schema_version: str
    aggregate_type: str
    aggregate_id: UUID
    created_at: datetime
    idempotency_key: str | None


class OutboxProducer:
    """Appends validated ``OutboxEventEnvelope`` records inside caller transactions."""

    async def append_event(
        self,
        session: AsyncSession,
        event: OutboxEventEnvelope,
    ) -> OutboxAppendResult:
        """Persist a new outbox event into ``session`` without committing.

        Raises:
            DuplicateOutboxEventError: If ``event.idempotency_key`` already exists
                in ``outbox_events`` (whether or not payload/metadata match).
            OutboxPersistenceError: On any other database persistence failure
                (sanitized; no SQL or payload leakage).
        """
        values: dict[str, object] = {
            "id": event.id,
            "event_type": event.event_type,
            "schema_version": event.schema_version,
            "aggregate_type": event.aggregate_type,
            "aggregate_id": event.aggregate_id,
            "payload": event.payload,
            "correlation_id": event.correlation_id,
            "idempotency_key": event.idempotency_key,
            "created_at": event.created_at,
            "next_attempt_at": (
                event.available_at if event.available_at is not None else event.created_at
            ),
            "attempt_count": 0,
        }

        try:
            stmt = pg_insert(OutboxEvent).values(**values)
            if event.idempotency_key is not None:
                stmt = stmt.on_conflict_do_nothing(
                    index_elements=[OutboxEvent.idempotency_key],
                    index_where=OutboxEvent.idempotency_key.is_not(None),
                )
            returning_stmt = stmt.returning(
                OutboxEvent.id,
                OutboxEvent.event_type,
                OutboxEvent.schema_version,
                OutboxEvent.aggregate_type,
                OutboxEvent.aggregate_id,
                OutboxEvent.created_at,
                OutboxEvent.idempotency_key,
            )

            inserted = (await session.execute(returning_stmt)).one_or_none()
            if inserted is None:
                logger.info(
                    "Duplicate outbox event rejected",
                    extra={
                        "event": "outbox_event_duplicate_rejected",
                        "event_type": event.event_type,
                        "schema_version": event.schema_version,
                        "aggregate_type": event.aggregate_type,
                        "aggregate_id": str(event.aggregate_id),
                        "correlation_id": event.correlation_id,
                    },
                )
                raise DuplicateOutboxEventError()

            logger.info(
                "Outbox event appended",
                extra={
                    "event": "outbox_event_appended",
                    "outbox_event_id": str(inserted.id),
                    "event_type": inserted.event_type,
                    "schema_version": inserted.schema_version,
                    "aggregate_type": inserted.aggregate_type,
                    "aggregate_id": str(inserted.aggregate_id),
                    "correlation_id": event.correlation_id,
                    "has_idempotency_key": inserted.idempotency_key is not None,
                },
            )
            return OutboxAppendResult(
                event_id=inserted.id,
                event_type=inserted.event_type,
                schema_version=inserted.schema_version,
                aggregate_type=inserted.aggregate_type,
                aggregate_id=inserted.aggregate_id,
                created_at=inserted.created_at,
                idempotency_key=inserted.idempotency_key,
            )
        except DuplicateOutboxEventError:
            raise
        except SQLAlchemyError as exc:
            logger.warning(
                "Outbox event persistence failed",
                extra={
                    "event": "outbox_event_persistence_failed",
                    "error_type": type(exc).__name__,
                    "event_type": event.event_type,
                },
            )
            raise OutboxPersistenceError() from exc
