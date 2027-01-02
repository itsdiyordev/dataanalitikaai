"""Dataset ingestion runner orchestrating Internal API + tabular_processing (TASK 2.4).

Guarantees:
- Never connects to PostgreSQL or mounts ``StorageBackend``.
- Enforces strict ``XACK`` decision matrix from ``docs/49`` §2.1 via
  ``IngestionRunOutcome.should_ack``.
- Runs ``heartbeat_loop`` concurrently with self-fencing on ``409 LEASE_LOST``
  or prolonged loss of heartbeat connectivity.
- Executes CSV->Parquet conversion and Parquet validation inside
  ``asyncio.to_thread`` bounded by ``processing_timeout_seconds``.
- Retries uncertain ``POST /complete`` up to 3x using the still-valid
  capability token (durable idempotent replay on the API).
- Cleans all temp files deterministically in ``finally``.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar
from uuid import UUID, uuid4

import httpx
from tabular_processing import (
    CsvProcessingOptions,
    ProcessingError,
    ProcessingLimits,
    ProcessingResult,
    inspect_and_validate_parquet,
    process_csv_to_parquet,
)

from taskiq_worker.ingestion.client import ApiResponseError, InternalIngestionClient
from taskiq_worker.ingestion.contracts import IngestionTransportEnvelopeV1
from taskiq_worker.ingestion.temp_store import (
    ManagedTempFile,
    TempQuotaExceededError,
    WorkerTempStore,
)

logger = logging.getLogger("taskiq_worker.ingestion.runner")

_COMPLETE_RETRY_ATTEMPTS = 3
_COMPLETE_RETRY_DELAY_SECONDS = 0.5
_BG_IO_ESCALATION_SECONDS = 2.0

_T = TypeVar("_T")


@dataclass(slots=True)
class BackgroundFileOperation:
    """Explicit lifecycle handle tracking a thread-backed managed-file operation."""

    operation_id: str
    label: str
    task: asyncio.Task[Any]
    cancel_requested: bool = False
    timed_out: bool = False
    cleanup_pending: bool = False
    completed: bool = False
    failed_with: BaseException | None = None


@dataclass(frozen=True, slots=True)
class IngestionRunOutcome:
    """Safe, metadata-only outcome returned to Taskiq task & Result Backend."""

    status: str
    outbox_event_id: str
    dataset_version_id: str
    attempt_id: str | None
    error_code: str | None
    should_ack: bool

    def to_summary(self) -> dict[str, str | None]:
        return {
            "status": self.status,
            "outbox_event_id": self.outbox_event_id,
            "dataset_version_id": self.dataset_version_id,
            "attempt_id": self.attempt_id,
            "error_code": self.error_code,
            "worker": "taskiq_worker",
        }


def _hash_file_sha256(path: Path) -> tuple[str, int]:
    hasher = hashlib.sha256()
    size = 0
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1_048_576)
            if not chunk:
                break
            size += len(chunk)
            hasher.update(chunk)
    return hasher.hexdigest(), size


def _build_limits(raw: dict[str, Any]) -> ProcessingLimits:
    allowed_fields = {
        "max_input_bytes",
        "max_rows",
        "max_columns",
        "batch_size",
        "csv_inference_block_bytes",
        "max_csv_field_bytes",
        "max_parquet_row_groups",
        "max_parquet_total_uncompressed_bytes",
        "max_parquet_row_group_uncompressed_bytes",
        "max_parquet_metadata_bytes",
        "max_schema_depth",
        "max_parquet_output_bytes",
        "max_column_name_length",
        "thrift_string_size_limit",
        "thrift_container_size_limit",
        "read_chunk_bytes",
    }
    filtered = {k: int(v) for k, v in raw.items() if k in allowed_fields}
    return ProcessingLimits(**filtered)


def _build_csv_options(raw: dict[str, Any]) -> CsvProcessingOptions:
    null_values_raw = raw.get("null_values", [])
    null_values = (
        tuple(str(x) for x in null_values_raw) if isinstance(null_values_raw, list) else ()
    )
    return CsvProcessingOptions(
        delimiter=str(raw.get("delimiter", ",")),
        quote_char=raw.get("quote_char", '"'),
        escape_char=raw.get("escape_char"),
        double_quote=bool(raw.get("double_quote", True)),
        newlines_in_values=bool(raw.get("newlines_in_values", False)),
        ignore_empty_lines=bool(raw.get("ignore_empty_lines", False)),
        allow_utf8_bom=bool(raw.get("allow_utf8_bom", True)),
        null_values=null_values,
        strings_can_be_null=bool(raw.get("strings_can_be_null", False)),
        parquet_compression=str(raw.get("parquet_compression", "zstd")),
        parquet_version=str(raw.get("parquet_version", "2.6")),
    )


def _run_csv_sync(
    raw_path: Path,
    parquet_file: ManagedTempFile,
    limits: ProcessingLimits,
    options: CsvProcessingOptions,
) -> ProcessingResult:
    with raw_path.open("rb") as src, parquet_file.open_writer() as dst:
        try:
            return process_csv_to_parquet(src, dst, limits=limits, options=options)
        except Exception as exc:
            if dst.quota_error is not None:
                raise dst.quota_error from None
            if isinstance(exc.__cause__, TempQuotaExceededError):
                raise exc.__cause__ from None
            raise


def _run_parquet_sync(raw_path: Path, limits: ProcessingLimits) -> ProcessingResult:
    with raw_path.open("rb") as src:
        return inspect_and_validate_parquet(src, limits=limits)


class DatasetIngestionRunner:
    """Executes one ``dataset.ingestion.requested`` envelope end-to-end."""

    def __init__(
        self,
        *,
        client: InternalIngestionClient,
        temp_store: WorkerTempStore,
        worker_id: str,
        processing_timeout_seconds: float = 180.0,
        heartbeat_interval_seconds: float = 15.0,
        bg_io_escalation_seconds: float = _BG_IO_ESCALATION_SECONDS,
    ) -> None:
        self._client = client
        self._temp_store = temp_store
        self._worker_id = worker_id
        self._processing_timeout_s = processing_timeout_seconds
        self._heartbeat_interval_s = heartbeat_interval_seconds
        self._bg_io_escalation_s = bg_io_escalation_seconds
        self._active_bg_ops: dict[str, BackgroundFileOperation] = {}

    @property
    def active_background_operations(self) -> tuple[BackgroundFileOperation, ...]:
        """Snapshot of currently running or draining background file operations."""
        return tuple(self._active_bg_ops.values())

    async def _drain_background_op(self, op: BackgroundFileOperation) -> None:
        """Wait unconditionally until the underlying OS thread has definitively exited.

        ``bg_io_escalation_seconds`` triggers logging/escalation ONLY; it NEVER
        authorizes closing temp files, unlinking them, or releasing reservations
        while the background thread can still access them. Repeated
        ``CancelledError`` signals are absorbed only while draining and re-raised
        by the caller after resource cleanup completes.
        """
        warned = False
        while not op.task.done():
            try:
                if not warned:
                    await asyncio.wait_for(
                        asyncio.shield(op.task),
                        timeout=self._bg_io_escalation_s,
                    )
                else:
                    await asyncio.shield(op.task)
            except TimeoutError:
                warned = True
                op.cleanup_pending = True
                logger.warning(
                    "Background file operation still running; retaining temp file and reservation",
                    extra={
                        "event": "worker_bg_io_cleanup_pending",
                        "operation_id": op.operation_id,
                        "label": op.label,
                    },
                )
            except asyncio.CancelledError:
                op.cancel_requested = True
                op.cleanup_pending = True
                continue
            except BaseException as exc:
                op.failed_with = exc
                break
        if op.task.done() and not op.task.cancelled():
            with suppress(BaseException):
                task_exc = op.task.exception()
                if task_exc is not None:
                    op.failed_with = task_exc

    async def _run_tracked_thread_op(
        self,
        *,
        label: str,
        fn: Callable[[], _T],
        timeout_seconds: float,
    ) -> _T:
        """Execute blocking file I/O in a worker thread with strict lifetime ownership."""
        task: asyncio.Task[_T] = asyncio.create_task(asyncio.to_thread(fn))
        op = BackgroundFileOperation(
            operation_id=uuid4().hex,
            label=label,
            task=task,
        )
        self._active_bg_ops[op.operation_id] = op
        try:
            try:
                result = await asyncio.wait_for(asyncio.shield(task), timeout=timeout_seconds)
            except TimeoutError:
                op.timed_out = True
                op.cancel_requested = True
                op.cleanup_pending = not task.done()
                await self._drain_background_op(op)
                raise
            except asyncio.CancelledError:
                op.cancel_requested = True
                op.cleanup_pending = not task.done()
                await self._drain_background_op(op)
                raise
            except BaseException as exc:
                op.failed_with = exc
                raise
            return result
        finally:
            op.completed = True
            op.cleanup_pending = False
            self._active_bg_ops.pop(op.operation_id, None)

    async def run(self, envelope: IngestionTransportEnvelopeV1) -> IngestionRunOutcome:
        p = envelope.payload
        event_id_str = str(envelope.outbox_event_id)
        ver_id_str = str(p.dataset_version_id)
        corr = envelope.correlation_id

        # ------------------------------------------------------------------
        # Step 1: Claim attempt (service HMAC + fail-closed Redis nonce)
        # ------------------------------------------------------------------
        try:
            claim = await self._client.claim_attempt(
                payload={
                    "outbox_event_id": event_id_str,
                    "workspace_id": str(p.workspace_id),
                    "dataset_id": str(p.dataset_id),
                    "dataset_version_id": ver_id_str,
                    "worker_id": self._worker_id,
                    "expected_raw_sha256": p.raw_sha256,
                    "expected_raw_file_size_bytes": p.raw_file_size_bytes,
                    "generation": p.generation,
                },
                correlation_id=corr,
            )
        except ApiResponseError as exc:
            if exc.status_code == 409 and exc.code == "LEASE_BUSY":
                return IngestionRunOutcome(
                    "skipped_busy", event_id_str, ver_id_str, None, None, True
                )
            if exc.status_code == 409 and exc.code == "BACKOFF_ACTIVE":
                return IngestionRunOutcome(
                    "skipped_backoff", event_id_str, ver_id_str, None, None, True
                )
            if exc.status_code == 409 and exc.code in (
                "ATTEMPT_LIMIT_EXCEEDED",
                "GENERATION_LIMIT_EXCEEDED",
            ):
                return IngestionRunOutcome("failed", event_id_str, ver_id_str, None, exc.code, True)
            if exc.status_code in (404, 409):
                return IngestionRunOutcome(
                    "skipped_terminal", event_id_str, ver_id_str, None, exc.code, True
                )
            # 503 REPLAY_PROTECTION_UNAVAILABLE, DB_UNAVAILABLE, 401/403 -> DO NOT XACK!
            return IngestionRunOutcome(
                "claim_failed", event_id_str, ver_id_str, None, exc.code, False
            )
        except (httpx.HTTPError, OSError, TimeoutError):
            # Transient transport error on claim -> DO NOT XACK!
            return IngestionRunOutcome(
                "claim_failed", event_id_str, ver_id_str, None, "API_UNAVAILABLE", False
            )

        decision = claim.get("decision")
        if decision == "already_terminal":
            return IngestionRunOutcome(
                "skipped_terminal", event_id_str, ver_id_str, None, None, True
            )
        if decision == "skipped_stale_generation":
            return IngestionRunOutcome(
                "skipped_stale_generation", event_id_str, ver_id_str, None, None, True
            )

        attempt_id = UUID(str(claim["attempt_id"]))
        attempt_id_str = str(attempt_id)
        token_holder: dict[str, str] = {"token": str(claim["capability_token"])}
        stage_holder: dict[str, str] = {"stage": "validating"}
        file_format = str(claim["file_format"])
        raw_sha256 = str(claim["raw_sha256"])
        limits = _build_limits(dict(claim.get("processing_limits", {})))
        csv_options = _build_csv_options(dict(claim.get("csv_options", {})))

        lease_lost = asyncio.Event()
        stop_hb = asyncio.Event()
        consecutive_hb_errors = 0

        async def _heartbeat_loop() -> None:
            nonlocal consecutive_hb_errors
            while not stop_hb.is_set():
                try:
                    await asyncio.wait_for(stop_hb.wait(), timeout=self._heartbeat_interval_s)
                    return
                except TimeoutError:
                    pass
                if stop_hb.is_set():
                    return
                try:
                    hb = await self._client.heartbeat(
                        attempt_id=attempt_id,
                        capability_token=token_holder["token"],
                        current_stage=stage_holder["stage"],
                    )
                    token_holder["token"] = str(hb["capability_token"])
                    consecutive_hb_errors = 0
                except ApiResponseError as exc:
                    if exc.status_code in (401, 403, 409):
                        lease_lost.set()
                        return
                    consecutive_hb_errors += 1
                    if consecutive_hb_errors >= 2:
                        lease_lost.set()
                        return
                except (httpx.HTTPError, OSError, TimeoutError):
                    consecutive_hb_errors += 1
                    if consecutive_hb_errors >= 2:
                        lease_lost.set()
                        return

        hb_task = asyncio.create_task(_heartbeat_loop())
        current_error_stage = "download"

        try:
            raw_size = max(int(claim["raw_file_size_bytes"]), 1)
            owner_id = f"attempt-{attempt_id_str}"

            # Reserve raw input bytes atomically before creating temp files.
            # Actual bytes written to both .raw and .parquet are strictly enforced
            # and dynamically grown via QuotaEnforcedBinaryWriter against
            # INGESTION_MAX_TEMP_BYTES and OS free disk space.
            with (
                self._temp_store.reserve(raw_size, owner=owner_id) as reservation,
                self._temp_store.allocate_managed_file(
                    reservation, suffix=".raw", owner=owner_id
                ) as raw_file,
            ):
                # Step 2: Stream raw input through quota-enforced writer
                with raw_file.open_writer() as raw_writer:
                    await self._client.download_raw_to_file(
                        attempt_id=attempt_id,
                        capability_token=token_holder["token"],
                        sink=raw_writer,
                        expected_sha256=raw_sha256,
                        max_bytes=limits.max_input_bytes,
                    )
                if lease_lost.is_set():
                    return IngestionRunOutcome(
                        "lease_lost", event_id_str, ver_id_str, attempt_id_str, "LEASE_LOST", True
                    )

                current_error_stage = "validate"
                # Step 3: Process CSV->Parquet OR validate Parquet zero-copy
                if file_format == "csv":
                    with self._temp_store.allocate_managed_file(
                        reservation, suffix=".parquet", owner=owner_id
                    ) as pq_file:
                        stage_holder["stage"] = "converting"
                        await self._client.update_status(
                            attempt_id=attempt_id,
                            capability_token=token_holder["token"],
                            target_status="converting",
                            correlation_id=corr,
                        )
                        current_error_stage = "convert"
                        result = await self._run_tracked_thread_op(
                            label="csv_to_parquet",
                            fn=lambda: _run_csv_sync(raw_file.path, pq_file, limits, csv_options),
                            timeout_seconds=self._processing_timeout_s,
                        )
                        if lease_lost.is_set():
                            return IngestionRunOutcome(
                                "lease_lost",
                                event_id_str,
                                ver_id_str,
                                attempt_id_str,
                                "LEASE_LOST",
                                True,
                            )

                        current_error_stage = "upload_parquet"
                        pq_sha, pq_size = await self._run_tracked_thread_op(
                            label="hash_parquet",
                            fn=lambda: _hash_file_sha256(pq_file.path),
                            timeout_seconds=self._processing_timeout_s,
                        )
                        if pq_size > limits.max_parquet_output_bytes:
                            raise ApiResponseError(
                                status_code=413,
                                code="PROCESSING_OUTPUT_TOO_LARGE",
                                retryable=False,
                            )
                        pq_resp = await self._client.upload_parquet_file(
                            attempt_id=attempt_id,
                            capability_token=token_holder["token"],
                            source_path=pq_file.path,
                            sha256=pq_sha,
                            size_bytes=pq_size,
                            correlation_id=corr,
                        )
                        artifact_id: str | None = str(pq_resp["artifact_id"])
                        converted_flag = True
                else:
                    result = await self._run_tracked_thread_op(
                        label="validate_parquet",
                        fn=lambda: _run_parquet_sync(raw_file.path, limits),
                        timeout_seconds=self._processing_timeout_s,
                    )
                    if lease_lost.is_set():
                        return IngestionRunOutcome(
                            "lease_lost",
                            event_id_str,
                            ver_id_str,
                            attempt_id_str,
                            "LEASE_LOST",
                            True,
                        )
                    stage_holder["stage"] = "converting"
                    await self._client.update_status(
                        attempt_id=attempt_id,
                        capability_token=token_holder["token"],
                        target_status="converting",
                        correlation_id=corr,
                    )
                    pq_sha = raw_sha256
                    pq_size = int(claim["raw_file_size_bytes"])
                    artifact_id = None
                    converted_flag = False

            # Step 4: Durable completion with bounded idempotent retry
            complete_payload: dict[str, Any] = {
                "row_count": result.row_count,
                "column_count": result.column_count,
                "schema_json": result.schema_json,
                "parser_name": result.parser_name,
                "parser_version": result.parser_version,
                "schema_contract_version": result.schema_contract_version,
                "converted_to_parquet": converted_flag,
                "artifact_id": artifact_id,
                "parquet_sha256": pq_sha,
                "parquet_file_size_bytes": pq_size,
                "stats": {
                    "input_bytes": result.stats.input_bytes,
                    "batches_processed": result.stats.batches_processed,
                    "row_groups_processed": result.stats.row_groups_processed,
                    "uncompressed_bytes": result.stats.uncompressed_bytes,
                    "metadata_row_count": result.stats.metadata_row_count,
                },
            }
            return await self._submit_complete_with_retry(
                attempt_id=attempt_id,
                token_holder=token_holder,
                payload=complete_payload,
                event_id_str=event_id_str,
                ver_id_str=ver_id_str,
                correlation_id=corr,
            )

        except asyncio.CancelledError:
            await self._best_effort_fail(
                attempt_id=attempt_id,
                capability_token=token_holder["token"],
                error_code="WORKER_SHUTDOWN",
                retryable=True,
                stage=current_error_stage,
                correlation_id=corr,
            )
            raise
        except TimeoutError:
            return await self._handle_failure(
                attempt_id=attempt_id,
                capability_token=token_holder["token"],
                error_code="PROCESSING_TIMEOUT",
                retryable=True,
                stage=current_error_stage,
                event_id_str=event_id_str,
                ver_id_str=ver_id_str,
                correlation_id=corr,
            )
        except TempQuotaExceededError:
            return await self._handle_failure(
                attempt_id=attempt_id,
                capability_token=token_holder["token"],
                error_code="STORAGE_WRITE_FAILED",
                retryable=True,
                stage=current_error_stage,
                event_id_str=event_id_str,
                ver_id_str=ver_id_str,
                correlation_id=corr,
            )
        except ProcessingError as exc:
            return await self._handle_failure(
                attempt_id=attempt_id,
                capability_token=token_holder["token"],
                error_code=exc.code.value,
                retryable=not exc.is_user_error,
                stage=current_error_stage,
                event_id_str=event_id_str,
                ver_id_str=ver_id_str,
                correlation_id=corr,
            )
        except ApiResponseError as exc:
            if exc.status_code == 409 and exc.code == "LEASE_LOST":
                return IngestionRunOutcome(
                    "lease_lost", event_id_str, ver_id_str, attempt_id_str, "LEASE_LOST", True
                )
            return await self._handle_failure(
                attempt_id=attempt_id,
                capability_token=token_holder["token"],
                error_code=exc.code if exc.code != "HTTP_503" else "STORAGE_READ_FAILED",
                retryable=exc.retryable,
                stage=current_error_stage,
                event_id_str=event_id_str,
                ver_id_str=ver_id_str,
                correlation_id=corr,
            )
        except (httpx.HTTPError, OSError):
            return await self._handle_failure(
                attempt_id=attempt_id,
                capability_token=token_holder["token"],
                error_code="API_UNAVAILABLE",
                retryable=True,
                stage=current_error_stage,
                event_id_str=event_id_str,
                ver_id_str=ver_id_str,
                correlation_id=corr,
            )
        finally:
            stop_hb.set()
            hb_task.cancel()
            with suppress(asyncio.CancelledError):
                await hb_task

    async def _submit_complete_with_retry(
        self,
        *,
        attempt_id: UUID,
        token_holder: dict[str, str],
        payload: dict[str, Any],
        event_id_str: str,
        ver_id_str: str,
        correlation_id: str | None,
    ) -> IngestionRunOutcome:
        attempt_id_str = str(attempt_id)
        for idx in range(_COMPLETE_RETRY_ATTEMPTS):
            try:
                resp = await self._client.complete_attempt(
                    attempt_id=attempt_id,
                    capability_token=token_holder["token"],
                    payload=payload,
                    correlation_id=correlation_id,
                )
                return IngestionRunOutcome(
                    status=str(resp.get("status", "processed")),
                    outbox_event_id=event_id_str,
                    dataset_version_id=ver_id_str,
                    attempt_id=attempt_id_str,
                    error_code=None,
                    should_ack=True,
                )
            except ApiResponseError as exc:
                if exc.status_code == 409:
                    return IngestionRunOutcome(
                        status="lease_lost",
                        outbox_event_id=event_id_str,
                        dataset_version_id=ver_id_str,
                        attempt_id=attempt_id_str,
                        error_code=exc.code,
                        should_ack=True,
                    )
                if not exc.retryable or idx == _COMPLETE_RETRY_ATTEMPTS - 1:
                    return IngestionRunOutcome(
                        status="complete_uncertain",
                        outbox_event_id=event_id_str,
                        dataset_version_id=ver_id_str,
                        attempt_id=attempt_id_str,
                        error_code=exc.code,
                        should_ack=False,
                    )
            except (httpx.HTTPError, OSError, TimeoutError):
                if idx == _COMPLETE_RETRY_ATTEMPTS - 1:
                    return IngestionRunOutcome(
                        status="complete_uncertain",
                        outbox_event_id=event_id_str,
                        dataset_version_id=ver_id_str,
                        attempt_id=attempt_id_str,
                        error_code="API_UNAVAILABLE",
                        should_ack=False,
                    )
            await asyncio.sleep(_COMPLETE_RETRY_DELAY_SECONDS * (idx + 1))

        return IngestionRunOutcome(
            status="complete_uncertain",
            outbox_event_id=event_id_str,
            dataset_version_id=ver_id_str,
            attempt_id=attempt_id_str,
            error_code="API_UNAVAILABLE",
            should_ack=False,
        )

    async def _best_effort_fail(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        error_code: str,
        retryable: bool,
        stage: str,
        correlation_id: str | None,
    ) -> None:
        with suppress(Exception):
            await self._client.fail_attempt(
                attempt_id=attempt_id,
                capability_token=capability_token,
                error_code=error_code,
                retryable=retryable,
                stage=stage,
                correlation_id=correlation_id,
            )

    async def _handle_failure(
        self,
        *,
        attempt_id: UUID,
        capability_token: str,
        error_code: str,
        retryable: bool,
        stage: str,
        event_id_str: str,
        ver_id_str: str,
        correlation_id: str | None,
    ) -> IngestionRunOutcome:
        attempt_id_str = str(attempt_id)
        try:
            resp = await self._client.fail_attempt(
                attempt_id=attempt_id,
                capability_token=capability_token,
                error_code=error_code,
                retryable=retryable,
                stage=stage,
                correlation_id=correlation_id,
            )
            return IngestionRunOutcome(
                status=str(resp.get("status", "failed")),
                outbox_event_id=event_id_str,
                dataset_version_id=ver_id_str,
                attempt_id=attempt_id_str,
                error_code=error_code,
                should_ack=True,
            )
        except ApiResponseError as exc:
            if exc.status_code == 409:
                return IngestionRunOutcome(
                    status="lease_lost",
                    outbox_event_id=event_id_str,
                    dataset_version_id=ver_id_str,
                    attempt_id=attempt_id_str,
                    error_code=exc.code,
                    should_ack=True,
                )
            return IngestionRunOutcome(
                status="fail_uncertain",
                outbox_event_id=event_id_str,
                dataset_version_id=ver_id_str,
                attempt_id=attempt_id_str,
                error_code=error_code,
                should_ack=False,
            )
        except (httpx.HTTPError, OSError, TimeoutError):
            return IngestionRunOutcome(
                status="fail_uncertain",
                outbox_event_id=event_id_str,
                dataset_version_id=ver_id_str,
                attempt_id=attempt_id_str,
                error_code=error_code,
                should_ack=False,
            )
