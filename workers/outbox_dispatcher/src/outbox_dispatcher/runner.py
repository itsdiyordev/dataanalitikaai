"""Continuous Outbox Dispatcher loop with batch lease heartbeat & graceful shutdown."""

import asyncio
import logging
from collections.abc import Callable
from contextlib import suppress
from uuid import UUID

from outbox_dispatcher.errors import DispatcherError, LostLeaseError
from outbox_dispatcher.models import ClaimedOutboxEvent
from outbox_dispatcher.publisher import PublishStatus, TaskiqRedisPublisher
from outbox_dispatcher.repository import OutboxClaimRepository
from outbox_dispatcher.settings import DispatcherSettings

logger = logging.getLogger("outbox_dispatcher.runner")

_PERMANENT_OUTBOX_ERROR_CODES: frozenset[str] = frozenset(
    {
        "UNSUPPORTED_EVENT_TYPE",
        "PUBLISH_VALIDATION_ERROR",
        "PUBLISH_SERIALIZATION_ERROR",
        "SERIALIZATION_ERROR",
    }
)


class OutboxDispatcherRunner:
    """Coordinates claim → heartbeat → Redis publish → mark_published / release_for_retry."""

    def __init__(
        self,
        repository: OutboxClaimRepository,
        publisher: TaskiqRedisPublisher,
        settings: DispatcherSettings,
    ) -> None:
        self._repository = repository
        self._publisher = publisher
        self._settings = settings
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        """Signal the polling loop to stop claiming new batches."""
        self._stop_event.set()

    async def process_one_batch(self) -> int:
        """Claim and process a single batch with an active lease-renewal heartbeat.

        ``state_lock`` serializes PostgreSQL finalization (``mark_published`` /
        ``release_for_retry`` + removing the ID from ``remaining_ids``) against
        ``heartbeat_loop``'s ``renew_lease`` call, preventing false ``lease_lost``
        triggers when a heartbeat tick coincides with completing an event. Slow
        network publishes execute strictly OUTSIDE ``state_lock``.
        """
        claimed = await self._repository.claim_batch()
        if not claimed:
            return 0

        lease_token = claimed[0].lease_owner
        remaining_ids: set[UUID] = {evt.id for evt in claimed}
        lease_lost = False
        heartbeat_stop = asyncio.Event()
        state_lock = asyncio.Lock()

        async def heartbeat_loop() -> None:
            nonlocal lease_lost
            interval = self._settings.outbox_lease_renewal_interval_seconds
            while not heartbeat_stop.is_set() and remaining_ids:
                try:
                    await asyncio.wait_for(heartbeat_stop.wait(), timeout=interval)
                    return
                except TimeoutError:
                    pass
                async with state_lock:
                    if heartbeat_stop.is_set() or lease_lost:
                        return
                    active_ids = list(remaining_ids)
                    if not active_ids:
                        return
                    try:
                        renewed = await self._repository.renew_lease(
                            event_ids=active_ids,
                            lease_token=lease_token,
                        )
                        if renewed < len(active_ids):
                            lease_lost = True
                            logger.warning(
                                "Heartbeat renewed fewer leases than expected; "
                                "stopping batch updates",
                                extra={
                                    "event": "outbox_event_lease_lost",
                                    "expected_count": len(active_ids),
                                    "renewed_count": renewed,
                                },
                            )
                            return
                    except DispatcherError:
                        lease_lost = True
                        return

        def _is_lease_lost() -> bool:
            return lease_lost

        hb_task = asyncio.create_task(heartbeat_loop())
        try:
            for event in claimed:
                if lease_lost:
                    break
                still_owned = await self._dispatch_single_event(
                    event,
                    state_lock=state_lock,
                    remaining_ids=remaining_ids,
                    is_lease_lost=_is_lease_lost,
                )
                if not still_owned:
                    lease_lost = True
                    break
        finally:
            heartbeat_stop.set()
            with suppress(asyncio.CancelledError):
                await hb_task
        return len(claimed)

    async def _dispatch_single_event(
        self,
        event: ClaimedOutboxEvent,
        *,
        state_lock: asyncio.Lock | None = None,
        remaining_ids: set[UUID] | None = None,
        is_lease_lost: Callable[[], bool] | None = None,
    ) -> bool:
        """Strictly enforce ``Redis publish -> PostgreSQL mark_published`` ordering.

        Returns ``False`` only when a ``LostLeaseError`` proves the batch lease was lost.
        """
        outcome = await self._publisher.publish(event)
        lock = state_lock if state_lock is not None else asyncio.Lock()

        async with lock:
            if is_lease_lost is not None and is_lease_lost():
                return False
            if outcome.status is PublishStatus.PUBLISHED:
                try:
                    await self._repository.mark_published(
                        event_id=event.id,
                        lease_token=event.lease_owner,
                        event_type=event.event_type,
                        correlation_id=event.correlation_id,
                        attempt_count=event.attempt_count,
                    )
                except LostLeaseError:
                    # Redis accepted the message, but lease was lost before mark_published.
                    # Event stays unpublished and may be republished later (at-least-once).
                    return False
                except DispatcherError:
                    return True
                if remaining_ids is not None:
                    remaining_ids.discard(event.id)
                return True

            error_code = outcome.error_code or "UNKNOWN_DISPATCH_ERROR"
            should_dead_letter = (
                error_code in _PERMANENT_OUTBOX_ERROR_CODES
                or event.attempt_count >= event.max_attempts
            )
            try:
                if should_dead_letter:
                    await self._repository.mark_dead_letter(
                        event_id=event.id,
                        lease_token=event.lease_owner,
                        error_code=error_code,
                        event_type=event.event_type,
                        correlation_id=event.correlation_id,
                    )
                else:
                    await self._repository.release_for_retry(
                        event_id=event.id,
                        lease_token=event.lease_owner,
                        attempt_count=event.attempt_count,
                        error_code=error_code,
                        event_type=event.event_type,
                        correlation_id=event.correlation_id,
                    )
            except LostLeaseError:
                return False
            except DispatcherError:
                return True
            if remaining_ids is not None:
                remaining_ids.discard(event.id)
            return True

    async def run_forever(self) -> None:
        """Poll continuously until ``request_stop()`` is called; survive transient errors."""
        poll_seconds = self._settings.outbox_poll_interval_ms / 1000.0
        while not self._stop_event.is_set():
            try:
                processed = await self.process_one_batch()
            except DispatcherError:
                processed = 0
            except Exception as exc:
                logger.warning(
                    "Unexpected error in dispatcher poll cycle",
                    extra={"event": "outbox_poll_error", "error_type": type(exc).__name__},
                )
                processed = 0

            if processed == 0 and not self._stop_event.is_set():
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=poll_seconds)
