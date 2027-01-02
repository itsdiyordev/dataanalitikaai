"""PostgreSQL-only Outbox claiming, leasing, renewal, completion, and retry repository.

Architecture & security guarantees (TASK 1.7.3 / 1.7.4):
- Uses textual SQL against ``public.outbox_events`` (zero import dependency on
  ``apps/api`` or FastAPI).
- Claiming is atomic via ``FOR UPDATE SKIP LOCKED`` and PostgreSQL server time
  (``clock_timestamp()``), never local machine clock.
- Generates a unique UUID lease token per ``claim_batch()``; ``OUTBOX_DISPATCHER_ID``
  is logged only for diagnostics.
- Claim transactions commit **before** returning rows so PostgreSQL row locks
  are never held during network publishing.
- Updates ONLY delivery metadata columns (``attempt_count``, ``next_attempt_at``,
  ``published_at``, ``lease_owner``, ``lease_expires_at``, ``last_error_code``,
  ``last_error_at``).
- ``published_at`` confirms Redis transport acceptance ONLY — it does NOT mean
  a Taskiq Worker has completed execution.
- Lease token fencing protects **database state**; it does NOT prevent duplicate
  transport delivery (at-least-once semantics).
- Logs metadata references ONLY (never payloads, URLs, or secrets).
"""

import logging
from collections.abc import Sequence
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from outbox_dispatcher.errors import DispatcherPersistenceError, LostLeaseError
from outbox_dispatcher.models import (
    ClaimedOutboxEvent,
    DeadLetterResult,
    PublishCompletionResult,
    RetryReleaseResult,
)
from outbox_dispatcher.retry import compute_retry_delay_seconds, validate_error_code
from outbox_dispatcher.settings import DispatcherSettings

logger = logging.getLogger("outbox_dispatcher.repository")


def _redact_lease_token(lease_token: str) -> str:
    """Return a short non-secret prefix of a lease token for safe log correlation."""
    return f"{lease_token[:8]}..." if len(lease_token) >= 8 else "<short>"


_CLAIM_BATCH_SQL = text(
    """
    WITH candidates AS (
        SELECT id
        FROM public.outbox_events
        WHERE published_at IS NULL
          AND dead_lettered_at IS NULL
          AND next_attempt_at <= clock_timestamp()
          AND (
              lease_expires_at IS NULL
              OR lease_expires_at <= clock_timestamp()
          )
        ORDER BY next_attempt_at, created_at, id
        FOR UPDATE SKIP LOCKED
        LIMIT :batch_size
    )
    UPDATE public.outbox_events AS events
    SET
        lease_owner = :lease_token,
        lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds),
        attempt_count = events.attempt_count + 1
    FROM candidates
    WHERE events.id = candidates.id
    RETURNING
        events.id,
        events.event_type,
        events.schema_version,
        events.aggregate_type,
        events.aggregate_id,
        events.payload,
        events.correlation_id,
        events.idempotency_key,
        events.created_at,
        events.attempt_count,
        events.max_attempts,
        events.lease_owner,
        events.lease_expires_at
    """
)

_MARK_PUBLISHED_SQL = text(
    """
    UPDATE public.outbox_events
    SET
        published_at = clock_timestamp(),
        lease_owner = NULL,
        lease_expires_at = NULL
    WHERE id = :event_id
      AND lease_owner = :lease_token
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
    RETURNING id, published_at
    """
)

_RENEW_LEASE_SQL = text(
    """
    UPDATE public.outbox_events
    SET
        lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds)
    WHERE id = ANY(:event_ids)
      AND lease_owner = :lease_token
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
      AND lease_expires_at > clock_timestamp()
    """
)

_RELEASE_FOR_RETRY_SQL = text(
    """
    UPDATE public.outbox_events
    SET
        lease_owner = NULL,
        lease_expires_at = NULL,
        next_attempt_at = clock_timestamp() + make_interval(secs => :delay_seconds),
        last_error_code = :error_code,
        last_error_at = clock_timestamp()
    WHERE id = :event_id
      AND lease_owner = :lease_token
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
    RETURNING
        id,
        attempt_count,
        next_attempt_at,
        last_error_code,
        last_error_at
    """
)

_MARK_DEAD_LETTER_SQL = text(
    """
    UPDATE public.outbox_events
    SET
        lease_owner = NULL,
        lease_expires_at = NULL,
        dead_lettered_at = clock_timestamp(),
        last_error_code = :error_code,
        last_error_at = clock_timestamp()
    WHERE id = :event_id
      AND lease_owner = :lease_token
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
    RETURNING
        id,
        attempt_count,
        dead_lettered_at,
        last_error_code,
        last_error_at
    """
)


class OutboxClaimRepository:
    """Owns short dispatcher DB transactions for claiming, leasing, and completion."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: DispatcherSettings,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings

    async def claim_batch(
        self,
        *,
        batch_size: int | None = None,
        lease_duration_seconds: float | None = None,
    ) -> list[ClaimedOutboxEvent]:
        """Atomically claim eligible outbox rows and commit their lease immediately."""
        effective_batch = self._settings.outbox_batch_size if batch_size is None else batch_size
        effective_lease = (
            self._settings.outbox_lease_duration_seconds
            if lease_duration_seconds is None
            else lease_duration_seconds
        )
        if effective_batch < 1 or effective_batch > 500:
            raise ValueError("batch_size must be within [1, 500].")
        if effective_lease <= 0:
            raise ValueError("lease_duration_seconds must be > 0.")

        lease_token = str(uuid4())
        logger.debug(
            "Starting outbox claim batch",
            extra={
                "event": "outbox_claim_batch_started",
                "batch_size": effective_batch,
                "lease_token": _redact_lease_token(lease_token),
            },
        )
        try:
            async with self._session_factory() as session, session.begin():
                result = await session.execute(
                    _CLAIM_BATCH_SQL,
                    {
                        "batch_size": effective_batch,
                        "lease_token": lease_token,
                        "lease_seconds": effective_lease,
                    },
                )
                rows = result.mappings().all()
        except SQLAlchemyError as exc:
            logger.warning(
                "Outbox claim_batch failed",
                extra={"event": "outbox_claim_failed", "error_type": type(exc).__name__},
            )
            raise DispatcherPersistenceError() from exc

        claimed = [
            ClaimedOutboxEvent(
                id=row["id"],
                event_type=row["event_type"],
                schema_version=row["schema_version"],
                aggregate_type=row["aggregate_type"],
                aggregate_id=row["aggregate_id"],
                payload=row["payload"],
                correlation_id=row["correlation_id"],
                idempotency_key=row["idempotency_key"],
                created_at=row["created_at"],
                attempt_count=row["attempt_count"],
                max_attempts=row["max_attempts"],
                lease_owner=row["lease_owner"],
                lease_expires_at=row["lease_expires_at"],
            )
            for row in rows
        ]
        if claimed:
            logger.info(
                "Completed outbox claim batch",
                extra={
                    "event": "outbox_claim_batch_completed",
                    "claimed_count": len(claimed),
                    "lease_token": _redact_lease_token(lease_token),
                },
            )
        return claimed

    async def renew_lease(
        self,
        *,
        event_ids: Sequence[UUID],
        lease_token: str,
        lease_duration_seconds: float | None = None,
    ) -> int:
        """Extend leases ONLY for still-active, unpublished rows owned by ``lease_token``.

        Never resurrects an expired lease that another Dispatcher could reclaim.
        Returns the exact number of renewed rows.
        """
        if not event_ids:
            return 0
        if not lease_token:
            raise ValueError("lease_token must not be empty.")
        effective_lease = (
            self._settings.outbox_lease_duration_seconds
            if lease_duration_seconds is None
            else lease_duration_seconds
        )
        if effective_lease <= 0:
            raise ValueError("lease_duration_seconds must be > 0.")

        try:
            async with self._session_factory() as session, session.begin():
                result = await session.execute(
                    _RENEW_LEASE_SQL,
                    {
                        "event_ids": list(event_ids),
                        "lease_token": lease_token,
                        "lease_seconds": effective_lease,
                    },
                )
                renewed = int(getattr(result, "rowcount", 0) or 0)
        except SQLAlchemyError as exc:
            logger.warning(
                "Outbox renew_lease failed",
                extra={
                    "event": "outbox_lease_renew_failed",
                    "error_type": type(exc).__name__,
                    "requested_count": len(event_ids),
                },
            )
            raise DispatcherPersistenceError() from exc

        logger.info(
            "Renewed active outbox leases",
            extra={
                "event": "outbox_event_lease_renewed",
                "requested_count": len(event_ids),
                "renewed_count": renewed,
                "lease_token": _redact_lease_token(lease_token),
            },
        )
        return renewed

    async def mark_published(
        self,
        *,
        event_id: UUID,
        lease_token: str,
        event_type: str | None = None,
        correlation_id: str | None = None,
        attempt_count: int | None = None,
    ) -> PublishCompletionResult:
        """Mark an event accepted by Redis transport using lease-token fencing.

        Raises:
            LostLeaseError: If ``lease_token`` no longer matches ``lease_owner`` or
                the row was already marked published.
            DispatcherPersistenceError: On other sanitized database errors.
        """
        if not lease_token:
            raise ValueError("lease_token must not be empty.")

        try:
            async with self._session_factory() as session, session.begin():
                result = await session.execute(
                    _MARK_PUBLISHED_SQL,
                    {"event_id": event_id, "lease_token": lease_token},
                )
                row = result.mappings().one_or_none()
        except SQLAlchemyError as exc:
            logger.warning(
                "Outbox mark_published failed",
                extra={
                    "event": "outbox_mark_published_failed",
                    "outbox_event_id": str(event_id),
                    "event_type": event_type,
                    "correlation_id": correlation_id,
                    "error_type": type(exc).__name__,
                },
            )
            raise DispatcherPersistenceError() from exc

        if row is None:
            logger.warning(
                "Lost lease while marking outbox event published",
                extra={
                    "event": "outbox_event_lease_lost",
                    "outbox_event_id": str(event_id),
                    "event_type": event_type,
                    "correlation_id": correlation_id,
                    "attempt_count": attempt_count,
                    "lease_token": _redact_lease_token(lease_token),
                },
            )
            raise LostLeaseError()

        logger.info(
            "Outbox event marked published",
            extra={
                "event": "outbox_event_marked_published",
                "outbox_event_id": str(row["id"]),
                "event_type": event_type,
                "correlation_id": correlation_id,
                "attempt_count": attempt_count,
                "lease_token": _redact_lease_token(lease_token),
            },
        )
        return PublishCompletionResult(event_id=row["id"], published_at=row["published_at"])

    async def release_for_retry(
        self,
        *,
        event_id: UUID,
        lease_token: str,
        attempt_count: int,
        error_code: str,
        event_type: str | None = None,
        correlation_id: str | None = None,
    ) -> RetryReleaseResult:
        """Release a claimed row for retry with capped backoff and lease-token fencing."""
        sanitized_code = validate_error_code(error_code)
        if not lease_token:
            raise ValueError("lease_token must not be empty.")

        delay_seconds = compute_retry_delay_seconds(
            attempt_count,
            base_seconds=self._settings.outbox_retry_base_seconds,
            max_seconds=self._settings.outbox_retry_max_seconds,
            jitter_ratio=self._settings.outbox_retry_jitter_ratio,
        )

        try:
            async with self._session_factory() as session, session.begin():
                result = await session.execute(
                    _RELEASE_FOR_RETRY_SQL,
                    {
                        "event_id": event_id,
                        "lease_token": lease_token,
                        "delay_seconds": delay_seconds,
                        "error_code": sanitized_code,
                    },
                )
                row = result.mappings().one_or_none()
        except SQLAlchemyError as exc:
            logger.warning(
                "Outbox release_for_retry failed",
                extra={
                    "event": "outbox_release_failed",
                    "outbox_event_id": str(event_id),
                    "error_type": type(exc).__name__,
                },
            )
            raise DispatcherPersistenceError() from exc

        if row is None:
            logger.warning(
                "Stale lease token attempted release_for_retry",
                extra={
                    "event": "outbox_event_lease_lost",
                    "outbox_event_id": str(event_id),
                    "event_type": event_type,
                    "correlation_id": correlation_id,
                    "lease_token": _redact_lease_token(lease_token),
                },
            )
            raise LostLeaseError()

        logger.info(
            "Outbox event retry scheduled",
            extra={
                "event": "outbox_event_retry_scheduled",
                "outbox_event_id": str(row["id"]),
                "event_type": event_type,
                "correlation_id": correlation_id,
                "attempt_count": row["attempt_count"],
                "error_code": row["last_error_code"],
                "delay_seconds": round(delay_seconds, 3),
                "lease_token": _redact_lease_token(lease_token),
            },
        )
        return RetryReleaseResult(
            event_id=row["id"],
            attempt_count=row["attempt_count"],
            next_attempt_at=row["next_attempt_at"],
            last_error_code=row["last_error_code"],
            last_error_at=row["last_error_at"],
        )

    async def mark_dead_letter(
        self,
        *,
        event_id: UUID,
        lease_token: str,
        error_code: str,
        event_type: str | None = None,
        correlation_id: str | None = None,
    ) -> DeadLetterResult:
        """Move a permanently failed or retry-exhausted event to dead-letter state."""
        sanitized_code = validate_error_code(error_code)
        if not lease_token:
            raise ValueError("lease_token must not be empty.")

        try:
            async with self._session_factory() as session, session.begin():
                result = await session.execute(
                    _MARK_DEAD_LETTER_SQL,
                    {
                        "event_id": event_id,
                        "lease_token": lease_token,
                        "error_code": sanitized_code,
                    },
                )
                row = result.mappings().one_or_none()
        except SQLAlchemyError as exc:
            logger.warning(
                "Outbox mark_dead_letter failed",
                extra={
                    "event": "outbox_dead_letter_failed",
                    "outbox_event_id": str(event_id),
                    "error_type": type(exc).__name__,
                },
            )
            raise DispatcherPersistenceError() from exc

        if row is None:
            logger.warning(
                "Stale lease token attempted mark_dead_letter",
                extra={
                    "event": "outbox_event_lease_lost",
                    "outbox_event_id": str(event_id),
                    "event_type": event_type,
                    "correlation_id": correlation_id,
                    "lease_token": _redact_lease_token(lease_token),
                },
            )
            raise LostLeaseError()

        logger.warning(
            "Outbox event dead-lettered",
            extra={
                "event": "outbox_event_dead_lettered",
                "outbox_event_id": str(row["id"]),
                "event_type": event_type,
                "correlation_id": correlation_id,
                "attempt_count": row["attempt_count"],
                "error_code": row["last_error_code"],
                "lease_token": _redact_lease_token(lease_token),
            },
        )
        return DeadLetterResult(
            event_id=row["id"],
            attempt_count=row["attempt_count"],
            dead_lettered_at=row["dead_lettered_at"],
            last_error_code=row["last_error_code"],
            last_error_at=row["last_error_at"],
        )
