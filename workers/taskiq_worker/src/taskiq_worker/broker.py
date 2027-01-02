"""Hardened Taskiq Redis Stream Broker factory and CLI entrypoint.

Architecture constraints (ADR-003, TASK 1.7.1):
- Redis is transport infrastructure, NOT the authoritative source of job state.
- Delivery follows at-least-once semantics via Redis Stream consumer groups;
  future business tasks MUST be idempotent and coordinated via PostgreSQL Outbox.
- ``taskiq-redis==1.2.4`` has three concrete defects addressed by
  ``ReliableRedisStreamBroker`` without monkeypatching vendor internals:
    1. ``listen()`` skips ``XAUTOCLAIM`` whenever ``XREADGROUP`` returns empty,
       stranding pending entries forever if no new messages arrive.
    2. ``listen()`` calls ``pipe.lock()`` with ``unacknowledged_lock_timeout=None``
       by default and pipelines ``acquire/xautoclaim/release`` unsafely.
    3. ``consumer_id`` defaults to ``"$"``, silently dropping entries published
       before initial consumer group creation.
- This module MUST NOT import FastAPI or ``autonomous_data_analyst``.
"""

import asyncio
import logging
import re
import time
from collections.abc import AsyncGenerator
from contextlib import suppress
from typing import Any
from uuid import uuid4

from redis.asyncio import Redis
from redis.exceptions import LockError, RedisError
from taskiq import AckableMessage, TaskiqEvents, TaskiqState
from taskiq.serializers.json_serializer import JSONSerializer
from taskiq_redis import RedisAsyncResultBackend, RedisStreamBroker

from taskiq_worker.logging_config import configure_worker_logging
from taskiq_worker.settings import WorkerSettings, get_worker_settings

logger = logging.getLogger("taskiq_worker.broker")

_STREAM_ID_PATTERN = re.compile(r"^\d+-\d+$")
_CURSOR_KEY_TTL_SECONDS = 3600


def _decode_stream_id(raw_id: Any) -> str | None:
    """Decode and validate a canonical Redis stream ID (``<ms>-<seq>``)."""
    if isinstance(raw_id, bytes):
        try:
            text = raw_id.decode("utf-8")
        except UnicodeDecodeError:
            return None
    elif isinstance(raw_id, str):
        text = raw_id
    else:
        return None
    return text if _STREAM_ID_PATTERN.fullmatch(text) else None


class ReliableRedisStreamBroker(RedisStreamBroker):
    """Narrow subclass fixing ``XAUTOCLAIM`` starvation, pagination, and recovery locking."""

    def __init__(
        self,
        *args: Any,
        recovery_interval_seconds: float = 2.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.recovery_interval_seconds = recovery_interval_seconds

    def _cursor_key(self, stream: str) -> str:
        """Redis key storing the shared scan cursor for ``(group, stream)``."""
        return f"autoclaim_cursor:{self.consumer_group_name}:{stream}"

    async def _claim_pending_entries(
        self,
        redis_conn: Redis,
        stream: str,
    ) -> list[tuple[Any, Any]]:
        """Run one paginated, non-blocking ``XAUTOCLAIM`` scan under a finite-TTL lock."""
        lock_name = f"autoclaim:{self.consumer_group_name}:{stream}"
        cursor_key = self._cursor_key(stream)
        lock = redis_conn.lock(
            lock_name,
            timeout=self.unacknowledged_lock_timeout,
            blocking=False,
        )
        attempt_token = uuid4().hex.encode()
        acquired = False
        try:
            acquired = await lock.acquire(blocking=False, token=attempt_token)
        except asyncio.CancelledError:
            # Cancellation may arrive after Redis executed SET NX PX but before acquire()
            # returned; release only our own unique token via Lua compare-and-delete.
            with suppress(LockError, RedisError, TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(asyncio.shield(lock.do_release(attempt_token)), timeout=2.0)
            raise
        except RedisError as exc:
            logger.warning(
                "Pending-message recovery lock error",
                extra={"event": "recovery_lock_error", "error_type": type(exc).__name__},
            )
            return []

        if not acquired:
            return []

        try:
            raw_cursor = await redis_conn.get(cursor_key)
            start_id = _decode_stream_id(raw_cursor) or "0-0"

            result = await redis_conn.xautoclaim(
                name=stream,
                groupname=self.consumer_group_name,
                consumername=self.consumer_name,
                min_idle_time=self.idle_timeout,
                start_id=start_id,
                count=self.unacknowledged_batch_size,
            )
            if not isinstance(result, (list, tuple)) or len(result) < 2:
                logger.warning(
                    "Unexpected XAUTOCLAIM response shape; cursor not advanced",
                    extra={
                        "event": "recovery_unexpected_response",
                        "stream": stream,
                        "response_type": type(result).__name__,
                    },
                )
                return []

            next_cursor = _decode_stream_id(result[0]) or "0-0"
            raw_entries = result[1]
            entries: list[tuple[Any, Any]] = (
                list(raw_entries) if isinstance(raw_entries, (list, tuple)) else []
            )

            # Redis >= 7 returns deleted stream IDs already removed from PEL in result[2].
            # Log them for observability and do NOT send redundant XACK commands.
            if len(result) >= 3 and isinstance(result[2], (list, tuple)) and result[2]:
                deleted_ids = [_decode_stream_id(item) or "<invalid-id>" for item in result[2][:10]]
                logger.warning(
                    "XAUTOCLAIM cleaned deleted stream entries from PEL",
                    extra={
                        "event": "pending_entries_deleted_in_stream",
                        "stream": stream,
                        "deleted_count": len(result[2]),
                        "sample_ids": deleted_ids,
                    },
                )

            # Advance cursor ONLY after a valid XAUTOCLAIM response.
            # Delete cursor key on wrap-around ("0-0") so completed scans leave no residue.
            if next_cursor == "0-0":
                await redis_conn.delete(cursor_key)
            else:
                await redis_conn.set(cursor_key, next_cursor, ex=_CURSOR_KEY_TTL_SECONDS)

            return entries
        except RedisError as exc:
            logger.warning(
                "Pending-message XAUTOCLAIM failed; cursor preserved",
                extra={"event": "recovery_xautoclaim_error", "error_type": type(exc).__name__},
            )
            return []
        finally:
            with suppress(LockError, RedisError, TimeoutError):
                await asyncio.wait_for(asyncio.shield(lock.release()), timeout=2.0)

    async def listen(self) -> AsyncGenerator[AckableMessage, None]:
        """Yield new stream deliveries and periodically recover idle pending entries.

        Unlike upstream ``taskiq-redis==1.2.4``, recovery scans execute even when
        ``XREADGROUP`` returns no new messages. The recovery lock is held strictly
        for the duration of ``XAUTOCLAIM`` and released before yielding messages.
        """
        last_recovery_at = 0.0
        streams = [self.queue_name, *self.additional_streams.keys()]
        async with Redis(connection_pool=self.connection_pool) as redis_conn:
            while True:
                fetched = await redis_conn.xreadgroup(
                    self.consumer_group_name,
                    self.consumer_name,
                    {
                        self.queue_name: ">",
                        **self.additional_streams,  # type: ignore[dict-item]
                    },
                    block=self.block,
                    noack=False,
                    count=self.count,
                )
                if fetched:
                    for raw_stream, msg_list in fetched:  # type: ignore[str-unpack]
                        stream_name = (
                            raw_stream.decode("utf-8")
                            if isinstance(raw_stream, bytes)
                            else str(raw_stream)
                        )
                        for msg_id, msg in msg_list:  # type: ignore[str-unpack,union-attr]
                            if not isinstance(msg, dict) or b"data" not in msg:
                                logger.warning(
                                    "Skipping malformed or deleted stream entry",
                                    extra={"event": "stream_entry_malformed"},
                                )
                                with suppress(RedisError):
                                    await redis_conn.xack(
                                        stream_name,
                                        self.consumer_group_name,
                                        msg_id,
                                    )
                                continue
                            yield AckableMessage(
                                data=msg[b"data"],
                                ack=self._ack_generator(id=msg_id, queue_name=stream_name),
                            )

                now = time.monotonic()
                if now - last_recovery_at < self.recovery_interval_seconds:
                    continue
                last_recovery_at = now

                for stream in streams:
                    pending_entries = await self._claim_pending_entries(redis_conn, stream)
                    if not pending_entries:
                        continue
                    logger.info(
                        "Reclaimed idle pending stream entries",
                        extra={
                            "event": "pending_entries_reclaimed",
                            "count": len(pending_entries),
                            "stream": stream,
                        },
                    )
                    for msg_id, msg in pending_entries:
                        if not isinstance(msg, dict) or b"data" not in msg:
                            # Entry was deleted/trimmed (XDEL/MAXLEN) while pending; ACK cleanly.
                            with suppress(RedisError):
                                await redis_conn.xack(
                                    stream,
                                    self.consumer_group_name,
                                    msg_id,
                                )
                            continue
                        yield AckableMessage(
                            data=msg[b"data"],
                            ack=self._ack_generator(id=msg_id, queue_name=stream),
                        )


def create_broker(settings: WorkerSettings) -> ReliableRedisStreamBroker:
    """Build an isolated ``ReliableRedisStreamBroker`` with explicit recovery settings."""
    redis_url = settings.redis_url.get_secret_value()
    broker = ReliableRedisStreamBroker(
        url=redis_url,
        queue_name=settings.redis_queue_name,
        consumer_group_name=settings.redis_consumer_group,
        consumer_id=settings.redis_consumer_group_start_id,
        mkstream=True,
        xread_block=settings.redis_xread_block_ms,
        idle_timeout=settings.redis_pending_idle_timeout_ms,
        unacknowledged_batch_size=settings.redis_unacked_batch_size,
        unacknowledged_lock_timeout=settings.redis_recovery_lock_timeout_seconds,
        recovery_interval_seconds=settings.redis_recovery_interval_seconds,
        socket_connect_timeout=settings.redis_connect_timeout_seconds,
        socket_timeout=settings.effective_socket_timeout_seconds,
        health_check_interval=30,
        retry_on_timeout=False,
    )

    if settings.redis_result_backend_enabled:
        result_backend: RedisAsyncResultBackend[object] = RedisAsyncResultBackend(
            redis_url=redis_url,
            keep_results=True,
            result_ex_time=settings.redis_result_ex_time_seconds,
            prefix_str=settings.redis_result_prefix,
            serializer=JSONSerializer(),
            socket_connect_timeout=settings.redis_connect_timeout_seconds,
            socket_timeout=settings.redis_socket_timeout_seconds,
            health_check_interval=30,
            retry_on_timeout=False,
        )
        broker = broker.with_result_backend(result_backend)

    return broker


_settings = get_worker_settings()
configure_worker_logging(_settings)
broker = create_broker(_settings)


@broker.on_event(TaskiqEvents.WORKER_STARTUP)
async def _on_worker_startup(state: TaskiqState) -> None:
    """Record worker readiness and clean abandoned temp files without logging secrets."""
    if _settings.ingestion_enabled:
        from taskiq_worker.ingestion.temp_store import WorkerTempStore

        WorkerTempStore(
            base_dir=_settings.ingestion_temp_dir,
            max_total_bytes=_settings.ingestion_max_temp_bytes,
        ).cleanup_abandoned()
    logging.getLogger("taskiq_worker.lifecycle").info(
        "Taskiq worker started",
        extra={
            "event": "worker_startup",
            "queue_name": _settings.redis_queue_name,
            "consumer_group": _settings.redis_consumer_group,
            "consumer_group_start_id": _settings.redis_consumer_group_start_id,
            "pending_idle_timeout_ms": _settings.redis_pending_idle_timeout_ms,
            "recovery_lock_timeout_seconds": _settings.redis_recovery_lock_timeout_seconds,
        },
    )


@broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
async def _on_worker_shutdown(state: TaskiqState) -> None:
    """Record clean worker shutdown."""
    logging.getLogger("taskiq_worker.lifecycle").info(
        "Taskiq worker stopped",
        extra={"event": "worker_shutdown"},
    )
