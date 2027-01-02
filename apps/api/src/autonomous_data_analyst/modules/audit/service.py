"""Application service for append-only, hash-chained audit logging (FR-083, BCM-14)."""

import logging
from datetime import UTC, datetime
from uuid import uuid4

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.modules.audit.errors import AuditValidationError, AuditWriteError
from autonomous_data_analyst.modules.audit.hashing import (
    GENESIS_HASH,
    HASH_VERSION,
    compute_entry_hash,
    derive_chain_scope_key,
    normalize_timestamp_utc,
)
from autonomous_data_analyst.modules.audit.models import AuditEvent
from autonomous_data_analyst.modules.audit.repository import AuditRepository
from autonomous_data_analyst.modules.audit.schemas import AuditEventInput

logger = logging.getLogger("autonomous_data_analyst.audit")


class AuditService:
    """Single safe interface for recording tamper-evident audit events.

    Participates in the caller-owned PostgreSQL transaction; NEVER commits or
    rolls back on its own so callers keep full atomicity guarantees.
    """

    def __init__(self, repository: AuditRepository) -> None:
        self._repository = repository

    async def record_event(
        self,
        session: AsyncSession,
        event: AuditEventInput,
        *,
        now: datetime | None = None,
    ) -> AuditEvent:
        """Validate, chain-link, and flush one audit event inside ``session``."""
        try:
            validated = AuditEventInput.model_validate(event)
        except ValidationError:
            logger.error(
                "Audit event validation failed",
                extra={"event": "audit_validation_failed"},
            )
            raise AuditValidationError() from None

        trace_id = validated.trace_id if validated.trace_id is not None else get_trace_id()
        if trace_id is not None:
            trace_id = trace_id[:128]
        timestamp = normalize_timestamp_utc(now if now is not None else datetime.now(UTC))
        chain_scope_key = derive_chain_scope_key(validated.workspace_id)
        event_id = uuid4()
        metadata_copy = dict(validated.metadata)

        try:
            # Acquire transaction-scoped advisory lock BEFORE reading chain head
            # so concurrent appends within the same scope cannot fork or collide.
            await self._repository.acquire_chain_lock(session, chain_scope_key=chain_scope_key)
            head = await self._repository.get_latest_chain_head(
                session, chain_scope_key=chain_scope_key
            )
            if head is None:
                prev_hash = GENESIS_HASH
                chain_position = 1
            else:
                prev_position, prev_hash = head
                chain_position = prev_position + 1

            entry_hash = compute_entry_hash(
                hash_version=HASH_VERSION,
                chain_scope_key=chain_scope_key,
                chain_position=chain_position,
                prev_hash=prev_hash,
                event_id=event_id,
                actor_user_id=validated.actor_user_id,
                workspace_id=validated.workspace_id,
                timestamp=timestamp,
                action_type=validated.action_type,
                resource_type=validated.resource_type,
                resource_id=validated.resource_id,
                status=validated.status.value,
                trace_id=trace_id,
                metadata=metadata_copy,
            )
            record = AuditEvent(
                event_id=event_id,
                actor_user_id=validated.actor_user_id,
                workspace_id=validated.workspace_id,
                timestamp=timestamp,
                action_type=validated.action_type,
                resource_type=validated.resource_type,
                resource_id=validated.resource_id,
                status=validated.status.value,
                trace_id=trace_id,
                event_metadata=metadata_copy,
                chain_scope_key=chain_scope_key,
                chain_position=chain_position,
                prev_hash=prev_hash,
                entry_hash=entry_hash,
                hash_version=HASH_VERSION,
            )
            return await self._repository.insert_event(session, record)
        except SQLAlchemyError as exc:
            # Log only exception class name — never SQL text, params, or secret values.
            logger.error(
                "Audit event persistence failed",
                extra={
                    "event": "audit_write_failed",
                    "action_type": validated.action_type,
                    "error_type": type(exc).__name__,
                },
            )
            raise AuditWriteError() from None
