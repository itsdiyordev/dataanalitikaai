"""Streaming upload orchestration, durable attempts, fenced leases, and recovery (TASK 2.2).

Guarantees:
- Streams uploaded bytes via a bounded ``queue.Queue(maxsize=4)`` directly into
  ``StorageBackend.put_object()`` running in a worker thread (``asyncio.to_thread``).
- Content validation runs inline BEFORE EOF returns, so invalid, empty, truncated,
  or oversized files NEVER trigger ``os.link()`` atomic publication.
- Durable internal attempt tracking for EVERY upload (keyed AND unkeyed):
  - Keyed uploads (``Idempotency-Key`` present): ``is_client_idempotent=True`` with
    client replay/conflict semantics + crash recovery.
  - Unkeyed uploads (no header): ``is_client_idempotent=False``, ``idempotency_key=None``
    with isolated internal crash-recovery semantics (never collides with client keys).
- Stage-1 short TX commits ``in_progress`` + ``pre_stream_fingerprint`` + fencing
  ``reservation_token``; pre-publication short TX commits ``pending_object_key``
  BEFORE ``StorageBackend.put_object()`` runs.
- Active uploads renew their lease periodically using strict ``reservation_token``
  fencing. If a lease is lost or cannot be renewed before deadline, streaming is
  aborted cleanly and the worker never modifies a newer owner's reservation.
- Ambiguous commit verification:
  - Uses a fresh independent session with bounded ``SET LOCAL lock_timeout``.
  - Acquires ``SELECT ... FOR UPDATE`` on the durable reservation row FIRST so it
    waits for TX3 to resolve before deciding whether ``DatasetVersion`` exists.
  - Lock timeout, DB unavailability, or fencing mismatch -> ALWAYS preserve object
    and raise ``UploadCommitUncertainError`` (HTTP 503).
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import queue
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text as sa_text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.infrastructure.outbox.envelope import OutboxEventEnvelope
from autonomous_data_analyst.infrastructure.outbox.producer import OutboxProducer
from autonomous_data_analyst.modules.audit.schemas import AuditAction, AuditEventInput, AuditStatus
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat
from autonomous_data_analyst.modules.datasets.errors import (
    DatasetError,
    DatasetNotFoundError,
    EmptyUploadFileError,
    IdempotencyConflictError,
    InvalidDatasetStateTransitionError,
    UploadCommitUncertainError,
    UploadConcurrencyLimitError,
    UploadInProgressError,
    UploadInterruptedError,
    UploadRateLimitedError,
    UploadStorageError,
    UploadTooLargeError,
)
from autonomous_data_analyst.modules.datasets.idempotency import (
    UploadIdempotencyKey,
    UploadIdempotencyRepository,
)
from autonomous_data_analyst.modules.datasets.models import DatasetVersion
from autonomous_data_analyst.modules.datasets.repository import DatasetRepository
from autonomous_data_analyst.modules.datasets.schemas import (
    DatasetCreateInput,
    DatasetVersionCreateInput,
)
from autonomous_data_analyst.modules.datasets.service import DatasetRegistryService
from autonomous_data_analyst.modules.datasets.upload_schemas import UploadResponse
from autonomous_data_analyst.modules.datasets.upload_validation import (
    CSV_PREFIX_INSPECT_BYTES,
    compute_pre_stream_fingerprint,
    compute_upload_request_fingerprint,
    safe_filename_for_log,
    sanitize_and_classify_filename,
    validate_csv_prefix,
    validate_declared_mime,
    validate_idempotency_key,
    validate_parquet_eof,
    validate_parquet_prefix,
)
from autonomous_data_analyst.modules.identity.rate_limit import RedisRateLimiter
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext
from autonomous_data_analyst.ports.storage import (
    StorageBackend,
    StorageError,
    StorageObjectKey,
    StorageObjectMetadata,
    StorageObjectTooLargeError,
)

logger = logging.getLogger("autonomous_data_analyst.uploads")

_QUEUE_DEPTH = 4
_SENTINEL = object()


class _StreamAbortError(Exception):
    """Internal marker wrapping an upload validation/disconnect error across threads."""

    def __init__(self, cause: BaseException) -> None:
        super().__init__(type(cause).__name__)
        self.cause = cause


@dataclass(frozen=True, slots=True)
class UploadOutcome:
    """Result returned by ``DatasetUploadService`` to the thin router."""

    response: UploadResponse
    replayed: bool = False


class WorkspaceUploadConcurrencyGuard:
    """Lightweight per-workspace active-upload limiter (defense against upload DoS)."""

    def __init__(self, max_concurrent: int) -> None:
        self._max_concurrent = max_concurrent
        self._counts: dict[UUID, int] = {}
        self._lock = asyncio.Lock()

    async def acquire(self, workspace_id: UUID) -> None:
        async with self._lock:
            current = self._counts.get(workspace_id, 0)
            if current >= self._max_concurrent:
                raise UploadConcurrencyLimitError()
            self._counts[workspace_id] = current + 1

    async def release(self, workspace_id: UUID) -> None:
        async with self._lock:
            current = self._counts.get(workspace_id, 0)
            if current <= 1:
                self._counts.pop(workspace_id, None)
            else:
                self._counts[workspace_id] = current - 1


def _put_queue_blocking(q: queue.Queue[object], item: object) -> None:
    q.put(item)


async def _stream_and_store_file(
    *,
    chunks: AsyncIterator[bytes],
    storage: StorageBackend,
    object_key: StorageObjectKey,
    expected_format: DatasetFileFormat,
    declared_mime: str,
    max_bytes: int,
    chunk_size: int,
) -> StorageObjectMetadata:
    """Stream chunks through bounded validation directly into ``StorageBackend.put_object``."""
    q: queue.Queue[object] = queue.Queue(maxsize=_QUEUE_DEPTH)
    total_bytes = 0
    prefix_buf = bytearray()
    tail_buf = bytearray()
    prefix_checked = False
    abort_holder: list[BaseException] = []

    def _chunk_iterator() -> Iterator[bytes]:
        nonlocal prefix_checked
        while True:
            item = q.get()
            if item is _SENTINEL:
                break
            if isinstance(item, _StreamAbortError):
                raise item
            assert isinstance(item, bytes)
            yield item

        # Validate complete bounded content invariants BEFORE returning from the
        # iterator so StorageBackend never atomically links an invalid/empty object.
        if total_bytes == 0:
            raise _StreamAbortError(EmptyUploadFileError())
        if expected_format is DatasetFileFormat.PARQUET:
            try:
                validate_parquet_eof(
                    prefix=bytes(prefix_buf),
                    tail=bytes(tail_buf),
                    total_bytes=total_bytes,
                )
            except DatasetError as exc:
                raise _StreamAbortError(exc) from None
        elif not prefix_checked:
            try:
                validate_csv_prefix(bytes(prefix_buf))
            except DatasetError as exc:
                raise _StreamAbortError(exc) from None
            prefix_checked = True

    def _run_storage() -> StorageObjectMetadata:
        return storage.put_object(
            _chunk_iterator(),
            key=object_key,
            content_type=declared_mime,
            max_bytes=max_bytes,
        )

    storage_task = asyncio.create_task(asyncio.to_thread(_run_storage))

    async def _abort_and_drain(err: BaseException) -> None:
        abort_holder.append(err)
        while True:
            try:
                q.get_nowait()
            except queue.Empty:
                break
        await asyncio.to_thread(_put_queue_blocking, q, _StreamAbortError(err))
        with contextlib.suppress(BaseException):
            await storage_task

    try:
        async for chunk in chunks:
            if not chunk:
                continue
            offset = 0
            while offset < len(chunk):
                piece = chunk[offset : offset + chunk_size]
                offset += len(piece)
                total_bytes += len(piece)
                if total_bytes > max_bytes:
                    raise UploadTooLargeError()

                if len(prefix_buf) < CSV_PREFIX_INSPECT_BYTES:
                    need = CSV_PREFIX_INSPECT_BYTES - len(prefix_buf)
                    prefix_buf.extend(piece[:need])
                if expected_format is DatasetFileFormat.PARQUET:
                    if not prefix_checked and len(prefix_buf) >= 4:
                        validate_parquet_prefix(bytes(prefix_buf))
                        prefix_checked = True
                    tail_buf.extend(piece)
                    if len(tail_buf) > 8:
                        del tail_buf[:-8]
                elif not prefix_checked and len(prefix_buf) >= CSV_PREFIX_INSPECT_BYTES:
                    validate_csv_prefix(bytes(prefix_buf))
                    prefix_checked = True

                if storage_task.done():
                    break
                await asyncio.to_thread(_put_queue_blocking, q, piece)

        if not storage_task.done():
            await asyncio.to_thread(_put_queue_blocking, q, _SENTINEL)
        return await storage_task
    except _StreamAbortError as exc:
        if isinstance(exc.cause, DatasetError):
            raise exc.cause from None
        raise UploadInterruptedError() from None
    except DatasetError as exc:
        if not abort_holder:
            await _abort_and_drain(exc)
        raise
    except StorageObjectTooLargeError:
        if not abort_holder:
            await _abort_and_drain(UploadTooLargeError())
        raise UploadTooLargeError() from None
    except StorageError as exc:
        if isinstance(exc.__cause__, _StreamAbortError):
            if isinstance(exc.__cause__.cause, DatasetError):
                raise exc.__cause__.cause from None
            raise UploadInterruptedError() from None
        logger.error(
            "Storage backend failed during upload write",
            extra={
                "event": "upload_storage_failed",
                "error_code": exc.error_code,
                "trace_id": get_trace_id(),
            },
        )
        raise UploadStorageError() from None
    except asyncio.CancelledError:
        if not abort_holder:
            await _abort_and_drain(UploadInterruptedError())
        raise
    except Exception as exc:
        if not abort_holder:
            await _abort_and_drain(UploadInterruptedError())
        logger.warning(
            "Upload stream interrupted unexpectedly",
            extra={
                "event": "upload_stream_interrupted",
                "error_type": type(exc).__name__,
                "trace_id": get_trace_id(),
            },
        )
        raise UploadInterruptedError() from None


async def _stream_and_hash_for_replay(
    *,
    chunks: AsyncIterator[bytes],
    expected_format: DatasetFileFormat,
    max_bytes: int,
    chunk_size: int,
) -> tuple[int, str]:
    """Validate and SHA-256 hash uploaded bytes WITHOUT writing a duplicate object."""
    hasher = hashlib.sha256()
    total_bytes = 0
    prefix_buf = bytearray()
    tail_buf = bytearray()
    prefix_checked = False

    async for chunk in chunks:
        if not chunk:
            continue
        offset = 0
        while offset < len(chunk):
            piece = chunk[offset : offset + chunk_size]
            offset += len(piece)
            total_bytes += len(piece)
            if total_bytes > max_bytes:
                raise UploadTooLargeError()
            hasher.update(piece)
            if len(prefix_buf) < CSV_PREFIX_INSPECT_BYTES:
                need = CSV_PREFIX_INSPECT_BYTES - len(prefix_buf)
                prefix_buf.extend(piece[:need])
            if expected_format is DatasetFileFormat.PARQUET:
                if not prefix_checked and len(prefix_buf) >= 4:
                    validate_parquet_prefix(bytes(prefix_buf))
                    prefix_checked = True
                tail_buf.extend(piece)
                if len(tail_buf) > 8:
                    del tail_buf[:-8]
            elif not prefix_checked and len(prefix_buf) >= CSV_PREFIX_INSPECT_BYTES:
                validate_csv_prefix(bytes(prefix_buf))
                prefix_checked = True

    if total_bytes == 0:
        raise EmptyUploadFileError()
    if expected_format is DatasetFileFormat.PARQUET:
        validate_parquet_eof(
            prefix=bytes(prefix_buf),
            tail=bytes(tail_buf),
            total_bytes=total_bytes,
        )
    elif not prefix_checked:
        validate_csv_prefix(bytes(prefix_buf))
    return total_bytes, hasher.hexdigest()


class DatasetUploadService:
    """Coordinates secure streaming upload, durable attempts, fenced leases, and recovery."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: StorageBackend,
        dataset_service: DatasetRegistryService,
        dataset_repo: DatasetRepository,
        idempotency_repo: UploadIdempotencyRepository,
        session_factory: async_sessionmaker[AsyncSession],
        rate_limiter: RedisRateLimiter,
        concurrency_guard: WorkspaceUploadConcurrencyGuard,
        outbox_producer: OutboxProducer | None = None,
        audit_service: AuditService | None = None,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._datasets = dataset_service
        self._dataset_repo = dataset_repo
        self._idempotency = idempotency_repo
        self._session_factory = session_factory
        self._rate_limiter = rate_limiter
        self._concurrency = concurrency_guard
        self._outbox = outbox_producer if outbox_producer is not None else OutboxProducer()
        self._audit = audit_service

    def _lease_ttl_seconds(self) -> float:
        return float(self._settings.upload_idempotency_stale_seconds)

    def _lease_renew_interval_seconds(self) -> float:
        ttl = self._lease_ttl_seconds()
        safe_max = max(0.05, ttl / 2.0)
        configured = self._settings.upload_lease_renew_interval_seconds
        if configured is not None:
            return min(configured, safe_max)
        return max(0.05, ttl / 3.0)

    async def _check_rate_limit(self, workspace_id: UUID) -> None:
        allowed = await self._rate_limiter.check_and_increment(
            bucket="datasets:upload:ws",
            identifier=str(workspace_id),
            limit=self._settings.upload_rate_limit_per_workspace,
            window_seconds=self._settings.upload_rate_limit_window_seconds,
        )
        if not allowed:
            logger.warning(
                "Upload rate limit exceeded",
                extra={
                    "event": "upload_rate_limited",
                    "workspace_id": str(workspace_id),
                    "trace_id": get_trace_id(),
                },
            )
            raise UploadRateLimitedError()

    async def _compensate_delete(
        self,
        *,
        object_key: StorageObjectKey,
        workspace_id: UUID,
        user_id: UUID,
        reason: str,
    ) -> bool:
        """Best-effort deletion of an uncommitted object; returns True iff absent/deleted."""
        logger.info(
            "Starting compensating storage delete for upload",
            extra={
                "event": "upload_compensation_started",
                "workspace_id": str(workspace_id),
                "user_id": str(user_id),
                "object_key": object_key.value,
                "reason": reason,
                "trace_id": get_trace_id(),
            },
        )
        try:
            await asyncio.to_thread(self._storage.delete_object, object_key)
            return True
        except Exception as exc:
            logger.error(
                "Compensating storage delete failed; reconciliation required",
                extra={
                    "event": "upload_compensation_failed",
                    "workspace_id": str(workspace_id),
                    "user_id": str(user_id),
                    "object_key": object_key.value,
                    "reason": reason,
                    "error_type": type(exc).__name__,
                    "trace_id": get_trace_id(),
                },
            )
            return False

    def _to_response(
        self,
        *,
        dataset_id: UUID,
        version_id: UUID,
        version_number: int,
        original_filename: str,
        file_format: str,
        file_size_bytes: int,
        sha256: str,
        status: str,
        created_at: datetime,
    ) -> UploadResponse:
        return UploadResponse(
            dataset_id=dataset_id,
            dataset_version_id=version_id,
            version_number=version_number,
            original_filename=original_filename,
            file_format=file_format,
            file_size_bytes=file_size_bytes,
            sha256=sha256,
            status=status,
            created_at=created_at,
        )

    def _version_to_response(self, version: DatasetVersion) -> UploadResponse:
        return self._to_response(
            dataset_id=version.dataset_id,
            version_id=version.id,
            version_number=version.version_number,
            original_filename=version.original_filename,
            file_format=version.file_format,
            file_size_bytes=int(version.file_size_bytes or 0),
            sha256=version.sha256 or "",
            status=version.status,
            created_at=version.created_at,
        )

    async def _find_committed_version_by_key(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        object_key: str,
    ) -> DatasetVersion | None:
        version = await self._dataset_repo.get_version_by_raw_storage_key(
            session,
            workspace_id=workspace_id,
            raw_storage_key=object_key,
        )
        if version is None:
            return None
        dataset = await self._dataset_repo.get_dataset(
            session,
            workspace_id=workspace_id,
            dataset_id=version.dataset_id,
        )
        if dataset is None:
            return None
        return version

    async def _apply_lock_timeout(self, session: AsyncSession) -> None:
        timeout_ms = int(self._settings.upload_verify_lock_timeout_ms)
        await session.execute(sa_text(f"SET LOCAL lock_timeout = '{timeout_ms}ms'"))

    async def _mark_reservation_outcome_fenced(
        self,
        *,
        reservation_id: UUID,
        reservation_token: UUID,
        workspace_id: UUID,
        status: str,
        error_code: str,
        clear_pending_object_key: bool,
    ) -> None:
        """Persist failure/reconciliation state only if this attempt still owns the fence."""
        now = datetime.now(UTC)
        try:
            async with self._session_factory() as session:
                rec = await self._idempotency.get_by_id_for_update(
                    session,
                    reservation_id=reservation_id,
                    workspace_id=workspace_id,
                )
                if rec is None or rec.reservation_token != reservation_token:
                    await session.rollback()
                    return
                if rec.status == "completed":
                    await session.rollback()
                    return
                if status == "reconciliation_required":
                    await self._idempotency.mark_reconciliation_required(
                        session,
                        rec,
                        error_code=error_code,
                        now=now,
                    )
                else:
                    await self._idempotency.mark_failed(
                        session,
                        rec,
                        error_code=error_code,
                        clear_pending_object_key=clear_pending_object_key,
                        now=now,
                    )
                await session.commit()
        except Exception as exc:
            logger.error(
                "Failed to update upload attempt outcome",
                extra={
                    "event": "upload_idempotency_update_failed",
                    "reservation_id": str(reservation_id),
                    "workspace_id": str(workspace_id),
                    "error_type": type(exc).__name__,
                    "trace_id": get_trace_id(),
                },
            )

    async def _lease_heartbeat_loop(
        self,
        *,
        reservation_id: UUID,
        reservation_token: UUID,
        workspace_id: UUID,
        lease_lost: asyncio.Event,
        stop_event: asyncio.Event,
    ) -> None:
        """Periodically renew the reservation lease while streaming, fenced by token."""
        ttl = self._lease_ttl_seconds()
        interval = self._lease_renew_interval_seconds()
        last_confirmed_deadline = time.monotonic() + ttl
        safety_margin = min(0.25, ttl * 0.1)

        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
                return
            except TimeoutError:
                pass

            now = datetime.now(UTC)
            new_expires = now + timedelta(seconds=ttl)
            try:
                async with self._session_factory() as session:
                    renewed = await self._idempotency.renew_lease(
                        session,
                        reservation_id=reservation_id,
                        workspace_id=workspace_id,
                        reservation_token=reservation_token,
                        now=now,
                        expires_at=new_expires,
                    )
                    if not renewed:
                        await session.rollback()
                        logger.warning(
                            "Upload lease renewal rejected (fencing token lost or status changed)",
                            extra={
                                "event": "upload_lease_lost",
                                "reservation_id": str(reservation_id),
                                "workspace_id": str(workspace_id),
                                "trace_id": get_trace_id(),
                            },
                        )
                        lease_lost.set()
                        return
                    await session.commit()
                    last_confirmed_deadline = time.monotonic() + ttl
            except Exception as exc:
                logger.warning(
                    "Upload lease renewal attempt failed",
                    extra={
                        "event": "upload_lease_renew_error",
                        "reservation_id": str(reservation_id),
                        "workspace_id": str(workspace_id),
                        "error_type": type(exc).__name__,
                        "trace_id": get_trace_id(),
                    },
                )
                if time.monotonic() >= last_confirmed_deadline - safety_margin:
                    lease_lost.set()
                    return

    async def _reconcile_locked_record(
        self,
        session: AsyncSession,
        rec: UploadIdempotencyKey,
        *,
        workspace_id: UUID,
        user_id: UUID,
        expected_reservation_token: UUID | None = None,
    ) -> tuple[str, UploadResponse | None]:
        """Reconcile a locked attempt record according to explicit state eligibility.

        States:
        - ``completed``: returns stored response without mutating or deleting anything.
        - Active ``in_progress`` (``expires_at > now``): if a committed ``DatasetVersion``
          already references ``pending_object_key``, preserves it and finalizes
          ``completed``; otherwise returns ``("active", None)`` WITHOUT deleting the
          object or clearing ``pending_object_key``.
        - Expired ``in_progress`` (``expires_at <= now``) / ``reconciliation_required`` /
          ``failed``: checks ``DatasetVersion`` first (preserving committed objects),
          then safely removes confirmed orphan blobs.
        """
        if (
            expected_reservation_token is not None
            and rec.reservation_token != expected_reservation_token
        ):
            await session.rollback()
            return "fencing_mismatch", None

        if rec.status == "completed" and rec.response_payload is not None:
            resp = UploadResponse.model_validate(rec.response_payload)
            await session.commit()
            return "committed", resp

        pending_key = rec.pending_object_key
        now = datetime.now(UTC)

        # Always check for a committed DatasetVersion FIRST so committed objects
        # can never be deleted by reconciliation.
        if pending_key:
            committed = await self._find_committed_version_by_key(
                session,
                workspace_id=workspace_id,
                object_key=pending_key,
            )
            if committed is not None:
                sha_mismatch = (
                    rec.expected_sha256 is not None and committed.sha256 != rec.expected_sha256
                )
                size_mismatch = (
                    rec.expected_size_bytes is not None
                    and committed.file_size_bytes != rec.expected_size_bytes
                )
                if sha_mismatch or size_mismatch:
                    logger.error(
                        "Reconciliation detected committed version integrity mismatch; "
                        "preserving storage object",
                        extra={
                            "event": "upload_reconcile_integrity_mismatch",
                            "workspace_id": str(workspace_id),
                            "reservation_id": str(rec.id),
                            "dataset_version_id": str(committed.id),
                            "trace_id": get_trace_id(),
                        },
                    )
                    await session.rollback()
                    return "integrity_mismatch", None
                resp = self._version_to_response(committed)
                await self._idempotency.mark_completed(
                    session,
                    rec,
                    dataset_id=committed.dataset_id,
                    version_id=committed.id,
                    response_payload=resp.model_dump(mode="json"),
                    now=now,
                )
                await session.commit()
                return "committed", resp

        # Active in-progress lease: NEVER delete object or clear pending_object_key!
        if rec.status == "in_progress" and rec.expires_at > now:
            await session.rollback()
            return "active", None

        # Eligible states only: expired in_progress, reconciliation_required, or failed.
        if not pending_key:
            if rec.status in {"in_progress", "reconciliation_required"}:
                err_code = (
                    "RECOVERED_EXPIRED_NO_OBJECT"
                    if rec.status == "in_progress"
                    else "RECOVERED_NO_OBJECT"
                )
                await self._idempotency.mark_failed(
                    session,
                    rec,
                    error_code=err_code,
                    clear_pending_object_key=True,
                    now=now,
                )
            await session.commit()
            return "clean", None

        deleted = await self._compensate_delete(
            object_key=StorageObjectKey.parse(pending_key),
            workspace_id=workspace_id,
            user_id=user_id,
            reason="idempotency_recovery_orphan",
        )
        if deleted:
            await self._idempotency.mark_failed(
                session,
                rec,
                error_code="RECOVERED_ORPHAN_DELETED",
                clear_pending_object_key=True,
                now=now,
            )
            await session.commit()
            return "deleted", None

        await self._idempotency.mark_reconciliation_required(
            session,
            rec,
            error_code="COMPENSATION_DELETE_FAILED",
            now=now,
        )
        await session.commit()
        return "delete_failed", None

    async def reconcile_reservation(
        self,
        *,
        workspace_id: UUID,
        user_id: UUID,
        idempotency_key: str,
        expected_reservation_token: UUID | None = None,
    ) -> tuple[str, UploadResponse | None]:
        """Reconcile a keyed idempotency reservation safely with ``FOR UPDATE``."""
        async with self._session_factory() as session:
            await self._apply_lock_timeout(session)
            rec = await self._idempotency.get_for_update(
                session,
                workspace_id=workspace_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
            )
            if rec is None:
                await session.rollback()
                return "missing", None
            return await self._reconcile_locked_record(
                session,
                rec,
                workspace_id=workspace_id,
                user_id=user_id,
                expected_reservation_token=expected_reservation_token,
            )

    async def reconcile_attempt(
        self,
        *,
        workspace_id: UUID,
        attempt_id: UUID,
        expected_reservation_token: UUID | None = None,
    ) -> tuple[str, UploadResponse | None]:
        """Reconcile ANY durable upload attempt (keyed or unkeyed) by internal attempt ID."""
        async with self._session_factory() as session:
            await self._apply_lock_timeout(session)
            rec = await self._idempotency.get_by_id_for_update(
                session,
                reservation_id=attempt_id,
                workspace_id=workspace_id,
            )
            if rec is None:
                await session.rollback()
                return "missing", None
            return await self._reconcile_locked_record(
                session,
                rec,
                workspace_id=workspace_id,
                user_id=rec.user_id,
                expected_reservation_token=expected_reservation_token,
            )

    async def _create_unkeyed_attempt(
        self,
        *,
        workspace_id: UUID,
        user_id: UUID,
        operation_type: str,
        target_dataset_id: UUID | None,
        pre_stream_fingerprint: str,
    ) -> tuple[UUID, UUID]:
        """Persist an internal durable recovery row for an unkeyed upload."""
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=self._lease_ttl_seconds())
        token = uuid4()
        async with self._session_factory() as session:
            rec = await self._idempotency.create_unkeyed_attempt(
                session,
                workspace_id=workspace_id,
                user_id=user_id,
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                pre_stream_fingerprint=pre_stream_fingerprint,
                reservation_token=token,
                now=now,
                expires_at=expires_at,
            )
            rec_id = rec.id
            await session.commit()
            return rec_id, token

    async def _acquire_stage1_reservation(
        self,
        *,
        workspace_id: UUID,
        user_id: UUID,
        idempotency_key: str,
        operation_type: str,
        target_dataset_id: UUID | None,
        pre_stream_fingerprint: str,
    ) -> tuple[UUID | None, UUID | None, UploadResponse | None, str | None, bool]:
        """Execute Stage-1 durable reservation in its own committed short transaction."""
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=self._lease_ttl_seconds())
        token = uuid4()

        async with self._session_factory() as session:
            await self._apply_lock_timeout(session)
            inserted = await self._idempotency.try_reserve_stage1(
                session,
                workspace_id=workspace_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                pre_stream_fingerprint=pre_stream_fingerprint,
                reservation_token=token,
                now=now,
                expires_at=expires_at,
            )
            if inserted is not None:
                res_id = inserted.id
                await session.commit()
                return res_id, token, None, None, False

            existing = await self._idempotency.get_for_update(
                session,
                workspace_id=workspace_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
            )
            if existing is None:
                await session.rollback()
                raise UploadInProgressError()

            if existing.status == "completed":
                if (
                    existing.pre_stream_fingerprint is not None
                    and existing.pre_stream_fingerprint != pre_stream_fingerprint
                ):
                    await session.rollback()
                    raise IdempotencyConflictError()
                assert existing.response_payload is not None
                replay = UploadResponse.model_validate(existing.response_payload)
                final_fp = existing.request_fingerprint
                is_legacy = existing.pre_stream_fingerprint is None
                await session.commit()
                return None, None, replay, final_fp, is_legacy

            if existing.status == "in_progress" and existing.expires_at > now:
                if (
                    existing.pre_stream_fingerprint is not None
                    and existing.pre_stream_fingerprint != pre_stream_fingerprint
                ):
                    await session.rollback()
                    raise IdempotencyConflictError()
                await session.rollback()
                raise UploadInProgressError()

            pending_key = existing.pending_object_key
            if pending_key:
                committed = await self._find_committed_version_by_key(
                    session,
                    workspace_id=workspace_id,
                    object_key=pending_key,
                )
                if committed is not None:
                    resp = self._version_to_response(committed)
                    await self._idempotency.mark_completed(
                        session,
                        existing,
                        dataset_id=committed.dataset_id,
                        version_id=committed.id,
                        response_payload=resp.model_dump(mode="json"),
                        now=now,
                    )
                    if (
                        existing.pre_stream_fingerprint is not None
                        and existing.pre_stream_fingerprint != pre_stream_fingerprint
                    ):
                        await session.commit()
                        raise IdempotencyConflictError()
                    final_fp = existing.request_fingerprint
                    await session.commit()
                    return None, None, resp, final_fp, existing.pre_stream_fingerprint is None

                deleted = await self._compensate_delete(
                    object_key=StorageObjectKey.parse(pending_key),
                    workspace_id=workspace_id,
                    user_id=user_id,
                    reason="stale_reservation_orphan_cleanup",
                )
                if not deleted:
                    await self._idempotency.mark_reconciliation_required(
                        session,
                        existing,
                        error_code="COMPENSATION_DELETE_FAILED",
                        now=now,
                    )
                    await session.commit()
                    raise UploadCommitUncertainError()

            reclaimed = await self._idempotency.reset_for_retry(
                session,
                existing,
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                pre_stream_fingerprint=pre_stream_fingerprint,
                reservation_token=token,
                now=now,
                expires_at=expires_at,
            )
            res_id = reclaimed.id
            await session.commit()
            return res_id, token, None, None, False

    async def _persist_pending_object_key(
        self,
        *,
        reservation_id: UUID,
        reservation_token: UUID,
        workspace_id: UUID,
        object_key: StorageObjectKey,
    ) -> None:
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=self._lease_ttl_seconds())
        async with self._session_factory() as session:
            rec = await self._idempotency.get_by_id_for_update(
                session,
                reservation_id=reservation_id,
                workspace_id=workspace_id,
            )
            if (
                rec is None
                or rec.reservation_token != reservation_token
                or rec.status != "in_progress"
            ):
                await session.rollback()
                raise UploadInProgressError()
            await self._idempotency.record_pending_object_key(
                session,
                rec,
                pending_object_key=object_key.value,
                now=now,
                expires_at=expires_at,
            )
            await session.commit()

    async def _persist_stage2_metadata(
        self,
        *,
        reservation_id: UUID,
        reservation_token: UUID,
        workspace_id: UUID,
        final_fingerprint: str,
        stored_meta: StorageObjectMetadata,
    ) -> None:
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=self._lease_ttl_seconds())
        async with self._session_factory() as session:
            rec = await self._idempotency.get_by_id_for_update(
                session,
                reservation_id=reservation_id,
                workspace_id=workspace_id,
            )
            if (
                rec is None
                or rec.reservation_token != reservation_token
                or rec.status != "in_progress"
            ):
                await session.rollback()
                raise UploadInProgressError()
            await self._idempotency.record_stage2_metadata(
                session,
                rec,
                request_fingerprint=final_fingerprint,
                expected_sha256=stored_meta.sha256,
                expected_size_bytes=stored_meta.size_bytes,
                now=now,
                expires_at=expires_at,
            )
            await session.commit()

    async def _verify_commit_outcome_after_exception(
        self,
        *,
        workspace_id: UUID,
        user_id: UUID,
        stored_meta: StorageObjectMetadata,
        reservation_id: UUID,
        reservation_token: UUID,
        final_fingerprint: str,
        original_exc: BaseException,
    ) -> UploadOutcome:
        """Verify uncertain DB commit safely by locking the reservation row FIRST.

        Acquires ``SET LOCAL lock_timeout`` and ``SELECT ... FOR UPDATE`` on the
        durable reservation row BEFORE querying ``dataset_versions`` so this verifier
        waits for TX3 to resolve instead of racing an in-flight commit.
        """
        trace_id = get_trace_id()
        try:
            async with self._session_factory() as verify_session:
                await self._apply_lock_timeout(verify_session)
                rec = await self._idempotency.get_by_id_for_update(
                    verify_session,
                    reservation_id=reservation_id,
                    workspace_id=workspace_id,
                )
                # Only AFTER holding FOR UPDATE on the reservation row (TX3 resolved!)
                # may we inspect whether DatasetVersion was committed.
                committed = await self._find_committed_version_by_key(
                    verify_session,
                    workspace_id=workspace_id,
                    object_key=stored_meta.key.value,
                )
                if committed is not None:
                    if (
                        committed.sha256 != stored_meta.sha256
                        or committed.file_size_bytes != stored_meta.size_bytes
                    ):
                        logger.error(
                            "Committed version integrity differs from uploaded object metadata",
                            extra={
                                "event": "upload_commit_integrity_mismatch",
                                "workspace_id": str(workspace_id),
                                "object_key": stored_meta.key.value,
                                "dataset_version_id": str(committed.id),
                                "trace_id": trace_id,
                            },
                        )
                        raise UploadCommitUncertainError()

                    response = self._version_to_response(committed)
                    # Only finalize the reservation if we still own its fencing token.
                    if (
                        rec is not None
                        and rec.reservation_token == reservation_token
                        and rec.status != "completed"
                    ):
                        await self._idempotency.mark_completed(
                            verify_session,
                            rec,
                            dataset_id=committed.dataset_id,
                            version_id=committed.id,
                            response_payload=response.model_dump(mode="json"),
                            request_fingerprint=final_fingerprint,
                            now=datetime.now(UTC),
                        )
                    await verify_session.commit()
                    logger.warning(
                        "Upload DB commit succeeded despite client-side commit exception; "
                        "preserving storage object",
                        extra={
                            "event": "upload_commit_verified_after_exception",
                            "workspace_id": str(workspace_id),
                            "user_id": str(user_id),
                            "object_key": stored_meta.key.value,
                            "reservation_id": str(reservation_id),
                            "dataset_id": str(response.dataset_id),
                            "dataset_version_id": str(response.dataset_version_id),
                            "error_type": type(original_exc).__name__,
                            "trace_id": trace_id,
                        },
                    )
                    return UploadOutcome(response=response, replayed=False)

                # If fencing token changed or reservation vanished, do NOT delete or overwrite!
                if rec is None or rec.reservation_token != reservation_token:
                    await verify_session.rollback()
                    logger.error(
                        "Upload commit verification lost fencing token; preserving storage object",
                        extra={
                            "event": "upload_commit_outcome_unknown",
                            "workspace_id": str(workspace_id),
                            "user_id": str(user_id),
                            "object_key": stored_meta.key.value,
                            "reservation_id": str(reservation_id),
                            "reason": "fencing_token_mismatch",
                            "trace_id": trace_id,
                        },
                    )
                    raise UploadCommitUncertainError()

                # We hold FOR UPDATE on our fenced reservation row and no DatasetVersion exists:
                # TX3 is positively proven NOT committed.
                logger.warning(
                    "Upload DB commit verified NOT committed; performing compensating delete",
                    extra={
                        "event": "upload_commit_verified_rolled_back",
                        "workspace_id": str(workspace_id),
                        "user_id": str(user_id),
                        "object_key": stored_meta.key.value,
                        "reservation_id": str(reservation_id),
                        "error_type": type(original_exc).__name__,
                        "trace_id": trace_id,
                    },
                )
                deleted = await self._compensate_delete(
                    object_key=stored_meta.key,
                    workspace_id=workspace_id,
                    user_id=user_id,
                    reason=f"db_commit_failed:{type(original_exc).__name__}",
                )
                now = datetime.now(UTC)
                if deleted:
                    await self._idempotency.mark_failed(
                        verify_session,
                        rec,
                        error_code="DB_COMMIT_FAILED",
                        clear_pending_object_key=True,
                        now=now,
                    )
                else:
                    await self._idempotency.mark_reconciliation_required(
                        verify_session,
                        rec,
                        error_code="COMPENSATION_DELETE_FAILED",
                        now=now,
                    )
                await verify_session.commit()
        except UploadCommitUncertainError:
            raise
        except Exception as verify_exc:
            logger.error(
                "Upload commit outcome UNKNOWN (lock timeout or verification query failed); "
                "preserving storage object for reconciliation",
                extra={
                    "event": "upload_commit_outcome_unknown",
                    "workspace_id": str(workspace_id),
                    "user_id": str(user_id),
                    "object_key": stored_meta.key.value,
                    "expected_sha256": stored_meta.sha256,
                    "expected_size_bytes": stored_meta.size_bytes,
                    "reservation_id": str(reservation_id),
                    "commit_error_type": type(original_exc).__name__,
                    "verify_error_type": type(verify_exc).__name__,
                    "trace_id": trace_id,
                },
            )
            raise UploadCommitUncertainError() from None

        raise original_exc

    async def upload_new_dataset(
        self,
        *,
        workspace_context: WorkspaceContext,
        dataset_input: DatasetCreateInput,
        raw_filename: str | None,
        raw_content_type: str | None,
        raw_idempotency_key: str | None,
        chunks: AsyncIterator[bytes],
    ) -> UploadOutcome:
        """Stream, validate, store, and register a new dataset and v1."""
        return await self._handle_upload(
            workspace_context=workspace_context,
            operation_type="create_dataset",
            dataset_input=dataset_input,
            target_dataset_id=None,
            raw_filename=raw_filename,
            raw_content_type=raw_content_type,
            raw_idempotency_key=raw_idempotency_key,
            chunks=chunks,
        )

    async def upload_new_version(
        self,
        *,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        raw_filename: str | None,
        raw_content_type: str | None,
        raw_idempotency_key: str | None,
        chunks: AsyncIterator[bytes],
    ) -> UploadOutcome:
        """Stream, validate, store, and register the next immutable version of a dataset."""
        async with self._session_factory() as check_session:
            await self._datasets.get_dataset(check_session, workspace_context, dataset_id)
            await check_session.rollback()
        return await self._handle_upload(
            workspace_context=workspace_context,
            operation_type="create_version",
            dataset_input=None,
            target_dataset_id=dataset_id,
            raw_filename=raw_filename,
            raw_content_type=raw_content_type,
            raw_idempotency_key=raw_idempotency_key,
            chunks=chunks,
        )

    async def _handle_upload(
        self,
        *,
        workspace_context: WorkspaceContext,
        operation_type: str,
        dataset_input: DatasetCreateInput | None,
        target_dataset_id: UUID | None,
        raw_filename: str | None,
        raw_content_type: str | None,
        raw_idempotency_key: str | None,
        chunks: AsyncIterator[bytes],
    ) -> UploadOutcome:
        ws_id = workspace_context.workspace_id
        user_id = workspace_context.user_id
        trace_id = get_trace_id()

        safe_name, expected_format = sanitize_and_classify_filename(raw_filename)
        declared_mime = validate_declared_mime(raw_content_type, expected_format)
        idempotency_key = validate_idempotency_key(raw_idempotency_key)

        await self._check_rate_limit(ws_id)
        await self._concurrency.acquire(ws_id)

        reservation_id: UUID | None = None
        reservation_token: UUID | None = None
        stored_meta: StorageObjectMetadata | None = None
        try:
            logger.info(
                "Dataset upload started",
                extra={
                    "event": "upload_started",
                    "workspace_id": str(ws_id),
                    "user_id": str(user_id),
                    "operation_type": operation_type,
                    "file_format": expected_format.value,
                    "is_client_idempotent": idempotency_key is not None,
                    "filename_info": safe_filename_for_log(raw_filename),
                    "trace_id": trace_id,
                },
            )

            pre_stream_fp = compute_pre_stream_fingerprint(
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                name=dataset_input.name if dataset_input is not None else None,
                description=dataset_input.description if dataset_input is not None else None,
                tags=dataset_input.tags if dataset_input is not None else None,
                original_filename=safe_name,
                file_format=expected_format,
                declared_mime=declared_mime,
            )

            # Stage 1 (short committed TX): EVERY upload gets a durable attempt record.
            if idempotency_key is not None:
                (
                    reservation_id,
                    reservation_token,
                    replay,
                    stored_final_fp,
                    _is_legacy,
                ) = await self._acquire_stage1_reservation(
                    workspace_id=ws_id,
                    user_id=user_id,
                    idempotency_key=idempotency_key,
                    operation_type=operation_type,
                    target_dataset_id=target_dataset_id,
                    pre_stream_fingerprint=pre_stream_fp,
                )
                if replay is not None:
                    total_bytes, digest = await _stream_and_hash_for_replay(
                        chunks=chunks,
                        expected_format=expected_format,
                        max_bytes=self._settings.storage_max_object_size_bytes,
                        chunk_size=self._settings.storage_chunk_size_bytes,
                    )
                    incoming_fp = compute_upload_request_fingerprint(
                        operation_type=operation_type,
                        target_dataset_id=target_dataset_id,
                        name=dataset_input.name if dataset_input is not None else None,
                        description=(
                            dataset_input.description if dataset_input is not None else None
                        ),
                        tags=dataset_input.tags if dataset_input is not None else None,
                        original_filename=safe_name,
                        file_format=expected_format,
                        file_size_bytes=total_bytes,
                        file_sha256=digest,
                    )
                    if stored_final_fp is not None and stored_final_fp != incoming_fp:
                        logger.warning(
                            "Idempotency key reused with conflicting file bytes",
                            extra={
                                "event": "upload_idempotency_conflict",
                                "workspace_id": str(ws_id),
                                "user_id": str(user_id),
                                "trace_id": trace_id,
                            },
                        )
                        raise IdempotencyConflictError()
                    logger.info(
                        "Returning replayed upload result for completed idempotency key",
                        extra={
                            "event": "upload_idempotency_replayed",
                            "workspace_id": str(ws_id),
                            "user_id": str(user_id),
                            "trace_id": trace_id,
                        },
                    )
                    return UploadOutcome(response=replay, replayed=True)
            else:
                reservation_id, reservation_token = await self._create_unkeyed_attempt(
                    workspace_id=ws_id,
                    user_id=user_id,
                    operation_type=operation_type,
                    target_dataset_id=target_dataset_id,
                    pre_stream_fingerprint=pre_stream_fp,
                )

            assert reservation_id is not None and reservation_token is not None

            # Persist pending_object_key in a short committed TX BEFORE calling put_object().
            object_key = StorageObjectKey.generate()
            await self._persist_pending_object_key(
                reservation_id=reservation_id,
                reservation_token=reservation_token,
                workspace_id=ws_id,
                object_key=object_key,
            )

            # Start fenced lease-renewal heartbeat during streaming (NO open DB TX!).
            lease_lost = asyncio.Event()
            stop_heartbeat = asyncio.Event()
            heartbeat_task = asyncio.create_task(
                self._lease_heartbeat_loop(
                    reservation_id=reservation_id,
                    reservation_token=reservation_token,
                    workspace_id=ws_id,
                    lease_lost=lease_lost,
                    stop_event=stop_heartbeat,
                )
            )
            stream_task = asyncio.create_task(
                _stream_and_store_file(
                    chunks=chunks,
                    storage=self._storage,
                    object_key=object_key,
                    expected_format=expected_format,
                    declared_mime=declared_mime,
                    max_bytes=self._settings.storage_max_object_size_bytes,
                    chunk_size=self._settings.storage_chunk_size_bytes,
                )
            )
            lease_waiter = asyncio.create_task(lease_lost.wait())
            try:
                done, _pending = await asyncio.wait(
                    {stream_task, lease_waiter},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if lease_lost.is_set() and stream_task not in done:
                    stream_task.cancel()
                    with contextlib.suppress(BaseException):
                        await stream_task
                    try:
                        obj_exists = await asyncio.to_thread(self._storage.exists, object_key)
                    except Exception:
                        obj_exists = True
                    if not obj_exists:
                        await self._mark_reservation_outcome_fenced(
                            reservation_id=reservation_id,
                            reservation_token=reservation_token,
                            workspace_id=ws_id,
                            status="failed",
                            error_code="LEASE_LOST",
                            clear_pending_object_key=True,
                        )
                    raise UploadInProgressError()

                stored_meta = await stream_task
            except BaseException as stream_exc:
                if not isinstance(stream_exc, UploadInProgressError):
                    err_code = (
                        stream_exc.code if isinstance(stream_exc, DatasetError) else "STREAM_FAILED"
                    )
                    try:
                        obj_exists = await asyncio.to_thread(self._storage.exists, object_key)
                    except Exception:
                        obj_exists = True
                    if obj_exists:
                        await self._mark_reservation_outcome_fenced(
                            reservation_id=reservation_id,
                            reservation_token=reservation_token,
                            workspace_id=ws_id,
                            status="reconciliation_required",
                            error_code="STORAGE_STATE_UNCERTAIN",
                            clear_pending_object_key=False,
                        )
                    else:
                        await self._mark_reservation_outcome_fenced(
                            reservation_id=reservation_id,
                            reservation_token=reservation_token,
                            workspace_id=ws_id,
                            status="failed",
                            error_code=err_code,
                            clear_pending_object_key=True,
                        )
                raise
            finally:
                lease_waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await lease_waiter
                stop_heartbeat.set()
                with contextlib.suppress(asyncio.CancelledError):
                    await heartbeat_task

            logger.info(
                "Upload validation and storage publication succeeded",
                extra={
                    "event": "upload_storage_published",
                    "workspace_id": str(ws_id),
                    "user_id": str(user_id),
                    "reservation_id": str(reservation_id),
                    "object_key": stored_meta.key.value,
                    "size_bytes": stored_meta.size_bytes,
                    "file_format": expected_format.value,
                    "trace_id": trace_id,
                },
            )

            now = datetime.now(UTC)
            final_fingerprint = compute_upload_request_fingerprint(
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                name=dataset_input.name if dataset_input is not None else None,
                description=dataset_input.description if dataset_input is not None else None,
                tags=dataset_input.tags if dataset_input is not None else None,
                original_filename=safe_name,
                file_format=expected_format,
                file_size_bytes=stored_meta.size_bytes,
                file_sha256=stored_meta.sha256,
            )

            # Stage 2 (short committed TX): record checksum, size, and final fingerprint.
            try:
                await self._persist_stage2_metadata(
                    reservation_id=reservation_id,
                    reservation_token=reservation_token,
                    workspace_id=ws_id,
                    final_fingerprint=final_fingerprint,
                    stored_meta=stored_meta,
                )
            except Exception as exc:
                deleted = await self._compensate_delete(
                    object_key=stored_meta.key,
                    workspace_id=ws_id,
                    user_id=user_id,
                    reason=f"stage2_metadata_failed:{type(exc).__name__}",
                )
                if not deleted:
                    await self._mark_reservation_outcome_fenced(
                        reservation_id=reservation_id,
                        reservation_token=reservation_token,
                        workspace_id=ws_id,
                        status="reconciliation_required",
                        error_code="COMPENSATION_DELETE_FAILED",
                        clear_pending_object_key=False,
                    )
                else:
                    await self._mark_reservation_outcome_fenced(
                        reservation_id=reservation_id,
                        reservation_token=reservation_token,
                        workspace_id=ws_id,
                        status="failed",
                        error_code="STAGE2_METADATA_FAILED",
                        clear_pending_object_key=True,
                    )
                raise

            # Stage 3 (short registration TX with explicit pre-commit vs ambiguous commit split).
            response: UploadResponse | None = None
            tx_session = self._session_factory()
            commit_attempted = False
            try:
                async with tx_session as session:
                    idem_record = await self._idempotency.get_by_id_for_update(
                        session,
                        reservation_id=reservation_id,
                        workspace_id=ws_id,
                    )
                    if (
                        idem_record is None
                        or idem_record.reservation_token != reservation_token
                        or idem_record.status != "in_progress"
                    ):
                        raise UploadInProgressError()

                    if operation_type == "create_dataset":
                        assert dataset_input is not None
                        dataset = await self._datasets.create_dataset(
                            session, workspace_context, dataset_input, now=now
                        )
                        target_ds_id = dataset.id
                    else:
                        assert target_dataset_id is not None
                        target_ds_id = target_dataset_id

                    version = await self._datasets.create_version(
                        session,
                        workspace_context,
                        target_ds_id,
                        DatasetVersionCreateInput(
                            original_filename=safe_name,
                            file_format=expected_format,
                            raw_storage_key=stored_meta.key.value,
                            parquet_storage_key=None,
                            file_size_bytes=stored_meta.size_bytes,
                            sha256=stored_meta.sha256,
                        ),
                        now=now,
                    )
                    response = self._to_response(
                        dataset_id=target_ds_id,
                        version_id=version.id,
                        version_number=version.version_number,
                        original_filename=version.original_filename,
                        file_format=version.file_format,
                        file_size_bytes=stored_meta.size_bytes,
                        sha256=stored_meta.sha256,
                        status=version.status,
                        created_at=version.created_at,
                    )
                    await self._idempotency.mark_completed(
                        session,
                        idem_record,
                        dataset_id=target_ds_id,
                        version_id=version.id,
                        response_payload=response.model_dump(mode="json"),
                        request_fingerprint=final_fingerprint,
                        now=now,
                    )

                    if self._settings.ingestion_dispatch_enabled:
                        await self._outbox.append_event(
                            session,
                            OutboxEventEnvelope(
                                event_type="dataset.ingestion.requested",
                                schema_version="1.0",
                                aggregate_type="dataset_version",
                                aggregate_id=version.id,
                                correlation_id=trace_id,
                                idempotency_key=f"dataset_ingestion_requested:v1:{version.id}:1",
                                created_at=now,
                                available_at=None,
                                payload={
                                    "workspace_id": str(ws_id),
                                    "dataset_id": str(target_ds_id),
                                    "dataset_version_id": str(version.id),
                                    "file_format": version.file_format,
                                    "raw_sha256": stored_meta.sha256,
                                    "raw_file_size_bytes": stored_meta.size_bytes,
                                    "generation": 1,
                                    "attempt_reason": "initial_upload",
                                    "processing_options_version": 1,
                                },
                            ),
                        )
                        if self._audit is not None:
                            await self._audit.record_event(
                                session,
                                AuditEventInput(
                                    action_type=AuditAction.DATASET_INGESTION_REQUESTED.value,
                                    resource_type="dataset_version",
                                    resource_id=str(version.id),
                                    status=AuditStatus.ALLOWED,
                                    actor_user_id=user_id,
                                    workspace_id=ws_id,
                                    trace_id=trace_id,
                                    metadata={
                                        "file_format": version.file_format,
                                        "generation": 1,
                                        "attempt_reason": "initial_upload",
                                    },
                                ),
                                now=now,
                            )

                    commit_attempted = True
                    await session.commit()
            except (
                IdempotencyConflictError,
                UploadInProgressError,
                DatasetNotFoundError,
                InvalidDatasetStateTransitionError,
            ) as exc:
                if commit_attempted:
                    return await self._verify_commit_outcome_after_exception(
                        workspace_id=ws_id,
                        user_id=user_id,
                        stored_meta=stored_meta,
                        reservation_id=reservation_id,
                        reservation_token=reservation_token,
                        final_fingerprint=final_fingerprint,
                        original_exc=exc,
                    )
                deleted = await self._compensate_delete(
                    object_key=stored_meta.key,
                    workspace_id=ws_id,
                    user_id=user_id,
                    reason=exc.code,
                )
                await self._mark_reservation_outcome_fenced(
                    reservation_id=reservation_id,
                    reservation_token=reservation_token,
                    workspace_id=ws_id,
                    status="failed" if deleted else "reconciliation_required",
                    error_code=exc.code if deleted else "COMPENSATION_DELETE_FAILED",
                    clear_pending_object_key=deleted,
                )
                raise
            except Exception as exc:
                if commit_attempted:
                    return await self._verify_commit_outcome_after_exception(
                        workspace_id=ws_id,
                        user_id=user_id,
                        stored_meta=stored_meta,
                        reservation_id=reservation_id,
                        reservation_token=reservation_token,
                        final_fingerprint=final_fingerprint,
                        original_exc=exc,
                    )
                deleted = await self._compensate_delete(
                    object_key=stored_meta.key,
                    workspace_id=ws_id,
                    user_id=user_id,
                    reason=f"db_registration_failed:{type(exc).__name__}",
                )
                await self._mark_reservation_outcome_fenced(
                    reservation_id=reservation_id,
                    reservation_token=reservation_token,
                    workspace_id=ws_id,
                    status="failed" if deleted else "reconciliation_required",
                    error_code=(
                        "DB_REGISTRATION_FAILED" if deleted else "COMPENSATION_DELETE_FAILED"
                    ),
                    clear_pending_object_key=deleted,
                )
                raise

            assert response is not None
            logger.info(
                "Dataset version registered after upload",
                extra={
                    "event": "upload_registered",
                    "workspace_id": str(ws_id),
                    "user_id": str(user_id),
                    "reservation_id": str(reservation_id),
                    "dataset_id": str(response.dataset_id),
                    "dataset_version_id": str(response.dataset_version_id),
                    "version_number": response.version_number,
                    "trace_id": trace_id,
                },
            )
            return UploadOutcome(response=response, replayed=False)
        except DatasetError as exc:
            logger.info(
                "Upload rejected",
                extra={
                    "event": "upload_rejected",
                    "workspace_id": str(ws_id),
                    "user_id": str(user_id),
                    "error_code": exc.code,
                    "trace_id": trace_id,
                },
            )
            raise
        finally:
            await self._concurrency.release(ws_id)
