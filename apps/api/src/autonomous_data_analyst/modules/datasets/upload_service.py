"""Streaming upload orchestration, idempotency, and compensating cleanup (TASK 2.2).

Concurrency & memory guarantees:
- Streams uploaded bytes via a bounded ``queue.Queue(maxsize=4)`` directly into
  ``StorageBackend.put_object()`` running in a worker thread (``asyncio.to_thread``).
  Peak in-process upload buffer stays bounded at ~4 × ``storage_chunk_size_bytes``
  regardless of total file size.
- Content validation runs inline inside the producer/iterator BEFORE EOF returns,
  so invalid, empty, truncated, or oversized files NEVER trigger ``os.link()``
  atomic publication in ``LocalFilesystemStorageBackend``.
- No PostgreSQL transaction is held open while streaming the uploaded file body.
- Compensating deletion removes published objects whenever DB registration fails
  or an idempotent replay/conflict is detected, logging safe structured events.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import queue
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat
from autonomous_data_analyst.modules.datasets.errors import (
    DatasetError,
    DatasetNotFoundError,
    EmptyUploadFileError,
    IdempotencyConflictError,
    InvalidDatasetStateTransitionError,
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
from autonomous_data_analyst.modules.datasets.schemas import (
    DatasetCreateInput,
    DatasetVersionCreateInput,
)
from autonomous_data_analyst.modules.datasets.service import DatasetRegistryService
from autonomous_data_analyst.modules.datasets.upload_schemas import UploadResponse
from autonomous_data_analyst.modules.datasets.upload_validation import (
    CSV_PREFIX_INSPECT_BYTES,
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
    expected_format: DatasetFileFormat,
    declared_mime: str,
    max_bytes: int,
    chunk_size: int,
) -> StorageObjectMetadata:
    """Stream chunks through bounded validation directly into ``StorageBackend.put_object``."""
    object_key = StorageObjectKey.generate()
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
        # Clear any queued bytes so the producer can push the abort marker without deadlock.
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
            # Split oversized upstream chunks to respect our bounded memory guarantee.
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
        metadata = await storage_task
        return metadata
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


class DatasetUploadService:
    """Coordinates secure streaming upload, storage publication, idempotency, and DB commit."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: StorageBackend,
        dataset_service: DatasetRegistryService,
        idempotency_repo: UploadIdempotencyRepository,
        rate_limiter: RedisRateLimiter,
        concurrency_guard: WorkspaceUploadConcurrencyGuard,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._datasets = dataset_service
        self._idempotency = idempotency_repo
        self._rate_limiter = rate_limiter
        self._concurrency = concurrency_guard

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
    ) -> None:
        """Best-effort deletion of a newly published object after DB/idempotency rejection."""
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
        except Exception as exc:
            logger.error(
                "Compensating storage delete failed; manual reconciliation required",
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

    async def _acquire_idempotency_or_replay(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
        idempotency_key: str,
        operation_type: str,
        target_dataset_id: UUID | None,
        fingerprint: str,
        now: datetime,
    ) -> tuple[UploadIdempotencyKey | None, UploadResponse | None]:
        expires_at = now + timedelta(seconds=self._settings.upload_idempotency_stale_seconds)
        reserved = await self._idempotency.try_reserve(
            session,
            workspace_id=workspace_id,
            user_id=user_id,
            idempotency_key=idempotency_key,
            operation_type=operation_type,
            target_dataset_id=target_dataset_id,
            request_fingerprint=fingerprint,
            now=now,
            expires_at=expires_at,
        )
        if reserved is not None:
            return reserved, None

        existing = await self._idempotency.get_for_update(
            session,
            workspace_id=workspace_id,
            user_id=user_id,
            idempotency_key=idempotency_key,
        )
        if existing is None:
            raise UploadInProgressError()

        if existing.status == "completed":
            if existing.request_fingerprint != fingerprint:
                logger.warning(
                    "Idempotency key reused with conflicting payload",
                    extra={
                        "event": "upload_idempotency_conflict",
                        "workspace_id": str(workspace_id),
                        "user_id": str(user_id),
                        "trace_id": get_trace_id(),
                    },
                )
                raise IdempotencyConflictError()
            assert existing.response_payload is not None
            logger.info(
                "Returning replayed upload result for completed idempotency key",
                extra={
                    "event": "upload_idempotency_replayed",
                    "workspace_id": str(workspace_id),
                    "user_id": str(user_id),
                    "trace_id": get_trace_id(),
                },
            )
            return None, UploadResponse.model_validate(existing.response_payload)

        if existing.status == "in_progress" and existing.expires_at > now:
            if existing.request_fingerprint != fingerprint:
                raise IdempotencyConflictError()
            raise UploadInProgressError()

        # Either stale crashed reservation (expires_at <= now) or previously failed attempt:
        # safely reclaim for retry within this transaction.
        reclaimed = await self._idempotency.reset_for_retry(
            session,
            existing,
            operation_type=operation_type,
            target_dataset_id=target_dataset_id,
            request_fingerprint=fingerprint,
            now=now,
            expires_at=expires_at,
        )
        return reclaimed, None

    async def upload_new_dataset(
        self,
        session: AsyncSession,
        *,
        workspace_context: WorkspaceContext,
        dataset_input: DatasetCreateInput,
        raw_filename: str | None,
        raw_content_type: str | None,
        raw_idempotency_key: str | None,
        chunks: AsyncIterator[bytes],
    ) -> UploadOutcome:
        """Stream, validate, store, and atomically register a new dataset and v1."""
        return await self._handle_upload(
            session,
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
        session: AsyncSession,
        *,
        workspace_context: WorkspaceContext,
        dataset_id: UUID,
        raw_filename: str | None,
        raw_content_type: str | None,
        raw_idempotency_key: str | None,
        chunks: AsyncIterator[bytes],
    ) -> UploadOutcome:
        """Stream, validate, store, and register the next immutable version of a dataset."""
        # Fast existence/ownership pre-check before streaming potentially large bytes.
        await self._datasets.get_dataset(session, workspace_context, dataset_id)
        return await self._handle_upload(
            session,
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
        session: AsyncSession,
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
                    "filename_info": safe_filename_for_log(raw_filename),
                    "trace_id": trace_id,
                },
            )
            # Release any read-only snapshot transaction before streaming bytes.
            if session.in_transaction():
                await session.rollback()

            stored_meta = await _stream_and_store_file(
                chunks=chunks,
                storage=self._storage,
                expected_format=expected_format,
                declared_mime=declared_mime,
                max_bytes=self._settings.storage_max_object_size_bytes,
                chunk_size=self._settings.storage_chunk_size_bytes,
            )
            logger.info(
                "Upload validation and storage publication succeeded",
                extra={
                    "event": "upload_storage_published",
                    "workspace_id": str(ws_id),
                    "user_id": str(user_id),
                    "object_key": stored_meta.key.value,
                    "size_bytes": stored_meta.size_bytes,
                    "file_format": expected_format.value,
                    "trace_id": trace_id,
                },
            )

            now = datetime.now(UTC)
            fingerprint = compute_upload_request_fingerprint(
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

            idem_record: UploadIdempotencyKey | None = None
            try:
                if idempotency_key is not None:
                    idem_record, replay = await self._acquire_idempotency_or_replay(
                        session,
                        workspace_id=ws_id,
                        user_id=user_id,
                        idempotency_key=idempotency_key,
                        operation_type=operation_type,
                        target_dataset_id=target_dataset_id,
                        fingerprint=fingerprint,
                        now=now,
                    )
                    if replay is not None:
                        await session.commit()
                        await self._compensate_delete(
                            object_key=stored_meta.key,
                            workspace_id=ws_id,
                            user_id=user_id,
                            reason="idempotency_replay",
                        )
                        return UploadOutcome(response=replay, replayed=True)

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
                if idem_record is not None:
                    payload_dict: dict[str, Any] = response.model_dump(mode="json")
                    await self._idempotency.mark_completed(
                        session,
                        idem_record,
                        dataset_id=target_ds_id,
                        version_id=version.id,
                        response_payload=payload_dict,
                        now=now,
                    )
                await session.commit()
            except (
                IdempotencyConflictError,
                UploadInProgressError,
                DatasetNotFoundError,
                InvalidDatasetStateTransitionError,
            ) as exc:
                await session.rollback()
                await self._compensate_delete(
                    object_key=stored_meta.key,
                    workspace_id=ws_id,
                    user_id=user_id,
                    reason=exc.code,
                )
                raise
            except Exception as exc:
                await session.rollback()
                await self._compensate_delete(
                    object_key=stored_meta.key,
                    workspace_id=ws_id,
                    user_id=user_id,
                    reason=f"db_registration_failed:{type(exc).__name__}",
                )
                raise

            logger.info(
                "Dataset version registered after upload",
                extra={
                    "event": "upload_registered",
                    "workspace_id": str(ws_id),
                    "user_id": str(user_id),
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
