"""Transactional Outbox infrastructure package (TASK 1.7.2 / 1.7.2.1)."""

from autonomous_data_analyst.infrastructure.outbox.envelope import (
    MAX_OUTBOX_PAYLOAD_BYTES,
    MAX_OUTBOX_PAYLOAD_DEPTH,
    OutboxEventEnvelope,
)
from autonomous_data_analyst.infrastructure.outbox.errors import (
    DuplicateOutboxEventError,
    OutboxError,
    OutboxEventImmutableError,
    OutboxPersistenceError,
)
from autonomous_data_analyst.infrastructure.outbox.models import (
    IMMUTABLE_OUTBOX_FIELDS,
    MUTABLE_OUTBOX_DELIVERY_FIELDS,
    OutboxEvent,
)
from autonomous_data_analyst.infrastructure.outbox.producer import (
    OutboxAppendResult,
    OutboxProducer,
)

__all__ = [
    "DuplicateOutboxEventError",
    "IMMUTABLE_OUTBOX_FIELDS",
    "MAX_OUTBOX_PAYLOAD_BYTES",
    "MAX_OUTBOX_PAYLOAD_DEPTH",
    "MUTABLE_OUTBOX_DELIVERY_FIELDS",
    "OutboxAppendResult",
    "OutboxError",
    "OutboxEvent",
    "OutboxEventEnvelope",
    "OutboxEventImmutableError",
    "OutboxPersistenceError",
    "OutboxProducer",
]
