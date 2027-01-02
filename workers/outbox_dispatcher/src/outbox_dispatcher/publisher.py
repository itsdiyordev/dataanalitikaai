"""Producer-only Taskiq Redis Stream publisher with conservative outcome classification.

Uses the official public API of ``taskiq==0.13.0`` / ``taskiq-redis==1.2.4``:
- ``TaskiqMessage`` -> ``JSONFormatter().dumps()`` -> ``BrokerMessage``
- ``await RedisStreamBroker.kick(broker_message)``

Retry policy (redis-py 8.2.1, TASK 1.7.4.1):
- Explicitly passes ``retry=redis.asyncio.retry.Retry(NoBackoff(), 0)``,
  ``retry_on_error=[]``, and ``retry_on_timeout=False`` so automatic hidden
  ``XADD`` retries are disabled. All retry ownership lives in PostgreSQL.

Outcome classification:
- ``PUBLISHED``: ``broker.kick()`` returned cleanly (Redis accepted ``XADD``).
- ``DEFINITE_FAILURE``: Pre-network rejection (unsupported route, envelope
  validation, serialization) OR explicit Redis server rejection
  (``ResponseError``, ``AuthenticationError``).
- ``AMBIGUOUS_FAILURE``: Any connection error, ``OSError``, timeout, or
  unexpected ``RedisError`` once ``broker.kick()`` has started, because Redis
  may already have executed ``XADD`` before the error occurred.
- ``asyncio.CancelledError``: logged as ambiguous and **re-raised** immediately
  (never swallowed, never marked published).
"""

import asyncio
import logging
from dataclasses import dataclass
from enum import StrEnum
from uuid import uuid4

from pydantic import ValidationError
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.exceptions import AuthenticationError, RedisError, ResponseError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from taskiq.formatters.json_formatter import JSONFormatter
from taskiq.message import TaskiqMessage
from taskiq_redis import RedisStreamBroker

from outbox_dispatcher.errors import UnsupportedEventTypeError
from outbox_dispatcher.models import ClaimedOutboxEvent
from outbox_dispatcher.routing import MANUAL_ACK_TASKS, resolve_task_name
from outbox_dispatcher.settings import DispatcherSettings
from outbox_dispatcher.transport import to_transport_envelope

logger = logging.getLogger("outbox_dispatcher.publisher")


class PublishStatus(StrEnum):
    """Conservative outcome categories for one Redis Stream publish attempt."""

    PUBLISHED = "published"
    DEFINITE_FAILURE = "definite_failure"
    AMBIGUOUS_FAILURE = "ambiguous_failure"


@dataclass(frozen=True, slots=True)
class PublishOutcome:
    """Result returned by ``TaskiqRedisPublisher.publish``."""

    status: PublishStatus
    transport_task_id: str | None = None
    error_code: str | None = None


def _redact_lease(lease_token: str) -> str:
    return f"{lease_token[:8]}..." if len(lease_token) >= 8 else "<short>"


class TaskiqRedisPublisher:
    """Publishes allowlisted Outbox events to Redis Streams via ``RedisStreamBroker.kick()``."""

    def __init__(self, settings: DispatcherSettings, *, broker: RedisStreamBroker | None = None):
        if broker is None:
            if settings.outbox_redis_url is None:
                raise ValueError("OUTBOX_REDIS_URL is not configured.")
            # Disable hidden redis-py command retries; PostgreSQL owns retry scheduling.
            broker = RedisStreamBroker(
                url=settings.outbox_redis_url.get_secret_value(),
                queue_name=settings.outbox_redis_queue_name,
                consumer_group_name=settings.outbox_redis_consumer_group,
                consumer_id=settings.outbox_redis_consumer_group_start_id,
                mkstream=True,
                socket_connect_timeout=settings.outbox_redis_connect_timeout_seconds,
                socket_timeout=settings.outbox_redis_socket_timeout_seconds,
                health_check_interval=30,
                retry_on_timeout=False,
                retry_on_error=[],
                retry=AsyncRetry(NoBackoff(), 0),
            )
        self._broker = broker
        self._formatter = JSONFormatter()
        self._queue_name = settings.outbox_redis_queue_name

    async def startup(self) -> None:
        """Initialize Redis Stream consumer group (never starts a listener)."""
        await self._broker.startup()

    async def shutdown(self) -> None:
        """Close the broker's Redis connection pool cleanly."""
        await self._broker.shutdown()

    async def publish(self, event: ClaimedOutboxEvent) -> PublishOutcome:
        """Validate, serialize (JSON-only), and publish one claimed event via ``broker.kick``."""
        log_ctx = {
            "outbox_event_id": str(event.id),
            "event_type": event.event_type,
            "correlation_id": event.correlation_id,
            "attempt_count": event.attempt_count,
            "lease_token": _redact_lease(event.lease_owner),
        }
        try:
            task_name = resolve_task_name(event.event_type, event.schema_version)
        except UnsupportedEventTypeError:
            logger.warning(
                "Unsupported outbox event type/version; not published",
                extra={
                    "event": "outbox_event_publish_failed",
                    "error_code": "UNSUPPORTED_EVENT_TYPE",
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.DEFINITE_FAILURE,
                error_code="UNSUPPORTED_EVENT_TYPE",
            )

        try:
            envelope = to_transport_envelope(event)
        except (ValidationError, ValueError, TypeError):
            logger.warning(
                "Invalid outbox transport envelope; not published",
                extra={
                    "event": "outbox_event_publish_failed",
                    "error_code": "PUBLISH_VALIDATION_ERROR",
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.DEFINITE_FAILURE,
                error_code="PUBLISH_VALIDATION_ERROR",
            )

        # Fresh transport task_id per attempt; stable business identity is outbox_event_id.
        transport_task_id = str(uuid4())
        labels: dict[str, object] = {
            "queue_name": self._queue_name,
            "outbox_event_id": str(envelope.outbox_event_id),
            "schema_version": envelope.schema_version,
            "correlation_id": envelope.correlation_id,
        }
        if task_name in MANUAL_ACK_TASKS:
            labels["ack_type"] = "manual"
        try:
            taskiq_msg = TaskiqMessage(
                task_id=transport_task_id,
                task_name=task_name,
                labels=labels,
                args=[],
                kwargs={"envelope": envelope.model_dump(mode="json")},
            )
            broker_msg = self._formatter.dumps(taskiq_msg)
        except (ValidationError, ValueError, TypeError):
            logger.warning(
                "Failed to serialize Taskiq transport message; not published",
                extra={
                    "event": "outbox_event_publish_failed",
                    "error_code": "PUBLISH_SERIALIZATION_ERROR",
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.DEFINITE_FAILURE,
                error_code="PUBLISH_SERIALIZATION_ERROR",
            )

        logger.info(
            "Publishing outbox event to Redis Stream",
            extra={"event": "outbox_event_publish_started", **log_ctx},
        )
        try:
            await self._broker.kick(broker_msg)
        except asyncio.CancelledError:
            logger.warning(
                "Publish cancelled in-flight; outcome is ambiguous",
                extra={
                    "event": "outbox_event_publish_ambiguous",
                    "error_code": "PUBLISH_AMBIGUOUS_OUTCOME",
                    "transport_task_id": transport_task_id,
                    **log_ctx,
                },
            )
            raise
        except (AuthenticationError, ResponseError):
            # Explicit Redis server rejection: XADD was not accepted.
            logger.warning(
                "Redis server explicitly rejected publish command",
                extra={
                    "event": "outbox_event_publish_failed",
                    "error_code": "PUBLISH_REJECTED",
                    "transport_task_id": transport_task_id,
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.DEFINITE_FAILURE,
                transport_task_id=transport_task_id,
                error_code="PUBLISH_REJECTED",
            )
        except (TimeoutError, RedisTimeoutError):
            logger.warning(
                "Ambiguous Redis publish outcome (timeout)",
                extra={
                    "event": "outbox_event_publish_ambiguous",
                    "error_code": "PUBLISH_TIMEOUT",
                    "transport_task_id": transport_task_id,
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.AMBIGUOUS_FAILURE,
                transport_task_id=transport_task_id,
                error_code="PUBLISH_TIMEOUT",
            )
        except (RedisConnectionError, OSError):
            # Conservative: connection may have dropped after Redis accepted XADD.
            logger.warning(
                "Ambiguous Redis publish outcome (connection error)",
                extra={
                    "event": "outbox_event_publish_ambiguous",
                    "error_code": "PUBLISH_CONNECTION_ERROR",
                    "transport_task_id": transport_task_id,
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.AMBIGUOUS_FAILURE,
                transport_task_id=transport_task_id,
                error_code="PUBLISH_CONNECTION_ERROR",
            )
        except RedisError:
            # Unknown Redis error after publish started -> fail conservatively.
            logger.warning(
                "Ambiguous Redis publish outcome (broker error)",
                extra={
                    "event": "outbox_event_publish_ambiguous",
                    "error_code": "PUBLISH_AMBIGUOUS_OUTCOME",
                    "transport_task_id": transport_task_id,
                    **log_ctx,
                },
            )
            return PublishOutcome(
                status=PublishStatus.AMBIGUOUS_FAILURE,
                transport_task_id=transport_task_id,
                error_code="PUBLISH_AMBIGUOUS_OUTCOME",
            )

        logger.info(
            "Outbox event accepted by Redis Stream",
            extra={
                "event": "outbox_event_publish_succeeded",
                "transport_task_id": transport_task_id,
                **log_ctx,
            },
        )
        return PublishOutcome(
            status=PublishStatus.PUBLISHED,
            transport_task_id=transport_task_id,
        )
