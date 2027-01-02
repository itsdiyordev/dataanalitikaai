"""Transactional application service for the Internal Ingestion API (TASK 2.4).

Implements all approved architecture invariants:
- Canonical lock order (deadlock-free):
    1. ``datasets`` (only when locking parent status / deletion)
    2. ``dataset_versions`` (``SELECT ... FOR UPDATE``)
    3. ``dataset_ingestion_artifacts`` (``ORDER BY id ASC``)
    4. ``outbox_events`` (``INSERT`` with partial unique ``idempotency_key``)
- PostgreSQL is the durable business retry scheduler (``available_at`` on
  ``OutboxEventEnvelope`` -> ``outbox_events.next_attempt_at``;
  ``dataset_versions.ingestion_next_attempt_at``).
- Durable completion replay on ``POST /complete`` validates
  ``(ingestion_completed_attempt_id, ingestion_completed_lease_token)`` and
  immutable completion payload BEFORE active-lease checks, without storing raw
  capability tokens.
- Raw upload metadata (``raw_storage_key``, ``file_size_bytes``, ``sha256``) is
  never overwritten.
- Storage I/O ALWAYS runs strictly outside PostgreSQL transactions.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import queue
import random
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4

from sqlalchemy import select, text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.infrastructure.outbox.envelope import OutboxEventEnvelope
from autonomous_data_analyst.infrastructure.outbox.producer import OutboxProducer
from autonomous_data_analyst.modules.audit.schemas import AuditAction, AuditEventInput, AuditStatus
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.enums import DatasetStatus, DatasetVersionStatus
from autonomous_data_analyst.modules.datasets.errors import (
    DatasetVersionNotFoundError,
    InvalidVersionStateTransitionError,
)
from autonomous_data_analyst.modules.datasets.ingestion_auth import (
    ALL_CAPABILITY_SCOPES,
    CapabilityClaims,
    IngestionAuthService,
)
from autonomous_data_analyst.modules.datasets.ingestion_errors import (
    AttemptMismatchError,
    CompletionPayloadMismatchError,
    IngestionArtifactInvalidError,
    IngestionAttemptLimitExceededError,
    IngestionBackoffActiveError,
    IngestionDbUnavailableError,
    IngestionGenerationLimitExceededError,
    IngestionLeaseBusyError,
    IngestionLeaseLostError,
    IntegrityMismatchError,
    ProcessingOutputTooLargeError,
    RawIntegrityMismatchError,
    RawMetadataMismatchError,
    RawObjectMissingError,
    StorageReadFailedError,
    StorageWriteFailedError,
    VersionAlreadyFailedError,
)
from autonomous_data_analyst.modules.datasets.ingestion_metrics import (
    IngestionMetricsRegistry,
    get_default_ingestion_metrics,
)
from autonomous_data_analyst.modules.datasets.ingestion_schemas import (
    NON_RETRYABLE_USER_ERROR_CODES,
    ClaimAttemptAlreadyTerminalResponse,
    ClaimAttemptClaimedResponse,
    ClaimAttemptRequest,
    ClaimAttemptStaleGenerationResponse,
    CompleteAttemptRequest,
    CompleteAttemptResponse,
    FailAttemptRequest,
    FailAttemptResponse,
    HeartbeatResponse,
    ParquetUploadResponse,
    StatusUpdateResponse,
    canonical_json_dumps,
)
from autonomous_data_analyst.modules.datasets.models import (
    Dataset,
    DatasetIngestionArtifact,
    DatasetVersion,
)
from autonomous_data_analyst.ports.storage import (
    StorageBackend,
    StorageError,
    StorageIntegrityMismatchError,
    StorageObjectKey,
    StorageObjectNotFoundError,
    StorageObjectTooLargeError,
)

logger = logging.getLogger("autonomous_data_analyst.ingestion.service")

_DEFAULT_PROCESSING_LIMITS: dict[str, int] = {
    "max_input_bytes": 100 * 1024 * 1024,
    "max_rows": 10_000_000,
    "max_columns": 512,
    "batch_size": 8_192,
    "csv_inference_block_bytes": 1 * 1024 * 1024,
    "max_csv_field_bytes": 1 * 1024 * 1024,
    "max_parquet_row_groups": 10_000,
    "max_parquet_total_uncompressed_bytes": 1024 * 1024 * 1024,
    "max_parquet_row_group_uncompressed_bytes": 256 * 1024 * 1024,
    "max_parquet_metadata_bytes": 16 * 1024 * 1024,
    "max_schema_depth": 8,
    "max_parquet_output_bytes": 512 * 1024 * 1024,
    "max_column_name_length": 256,
    "thrift_string_size_limit": 10 * 1024 * 1024,
    "thrift_container_size_limit": 100_000,
    "read_chunk_bytes": 1 * 1024 * 1024,
}

_DEFAULT_CSV_OPTIONS: dict[str, Any] = {
    "delimiter": ",",
    "quote_char": '"',
    "escape_char": None,
    "double_quote": True,
    "newlines_in_values": False,
    "ignore_empty_lines": False,
    "allow_utf8_bom": True,
    "null_values": [],
    "strings_can_be_null": False,
    "parquet_compression": "zstd",
    "parquet_version": "2.6",
}

_TERMINAL_OR_DONE_STATUSES: frozenset[str] = frozenset(
    {
        DatasetVersionStatus.PROCESSED.value,
        DatasetVersionStatus.PROFILING.value,
        DatasetVersionStatus.READY.value,
        DatasetVersionStatus.FAILED.value,
    }
)
_COMPLETED_STATUSES: frozenset[str] = frozenset(
    {
        DatasetVersionStatus.PROCESSED.value,
        DatasetVersionStatus.PROFILING.value,
        DatasetVersionStatus.READY.value,
    }
)

_MAX_BACKOFF_EXPONENT = 30


def compute_ingestion_backoff_seconds(
    attempt_count: int,
    *,
    base_seconds: float,
    max_seconds: float,
    jitter_ratio: float,
    rng: random.Random | None = None,
) -> float:
    """Overflow-safe exponential backoff with bounded uniform jitter."""
    exp = max(0, attempt_count - 1)
    if exp >= _MAX_BACKOFF_EXPONENT:
        capped = max_seconds
    else:
        mult = 1 << exp
        capped = max_seconds if base_seconds >= max_seconds / mult else base_seconds * mult
    if jitter_ratio > 0.0:
        gen = rng or random.SystemRandom()
        factor = gen.uniform(1.0 - jitter_ratio, 1.0 + jitter_ratio)
        return min(max(capped * factor, 0.0), max_seconds)
    return min(max(capped, 0.0), max_seconds)


def ingestion_event_idempotency_key(version_id: UUID, generation: int) -> str:
    """Canonical idempotency key for ``dataset.ingestion.requested`` v1.0."""
    return f"dataset_ingestion_requested:v1:{version_id}:{generation}"


def build_ingestion_outbox_envelope(
    *,
    workspace_id: UUID,
    dataset_id: UUID,
    dataset_version_id: UUID,
    file_format: str,
    raw_sha256: str,
    raw_file_size_bytes: int,
    generation: int,
    attempt_reason: str,
    correlation_id: str | None,
    created_at: datetime,
    available_at: datetime | None,
) -> OutboxEventEnvelope:
    """Build a strictly validated ``dataset.ingestion.requested`` v1.0 Outbox envelope."""
    return OutboxEventEnvelope(
        event_type="dataset.ingestion.requested",
        schema_version="1.0",
        aggregate_type="dataset_version",
        aggregate_id=dataset_version_id,
        correlation_id=correlation_id,
        idempotency_key=ingestion_event_idempotency_key(dataset_version_id, generation),
        created_at=created_at.astimezone(UTC),
        available_at=available_at.astimezone(UTC) if available_at is not None else None,
        payload={
            "workspace_id": str(workspace_id),
            "dataset_id": str(dataset_id),
            "dataset_version_id": str(dataset_version_id),
            "file_format": file_format,
            "raw_sha256": raw_sha256,
            "raw_file_size_bytes": raw_file_size_bytes,
            "generation": generation,
            "attempt_reason": attempt_reason,
            "processing_options_version": 1,
        },
    )


async def _db_clock_now(session: AsyncSession) -> datetime:
    """Read authoritative PostgreSQL server timestamp via ``clock_timestamp()``."""
    ts: datetime = (await session.execute(text("SELECT clock_timestamp()"))).scalar_one()
    return ts.astimezone(UTC)


async def _has_pending_outbox_event(session: AsyncSession, version_id: UUID) -> bool:
    """Check whether an unpublished, non-dead-lettered event exists for ``version_id``."""
    row = (
        await session.execute(
            text(
                """
                SELECT 1
                FROM public.outbox_events
                WHERE aggregate_type = 'dataset_version'
                  AND aggregate_id = :version_id
                  AND event_type = 'dataset.ingestion.requested'
                  AND published_at IS NULL
                  AND dead_lettered_at IS NULL
                LIMIT 1
                """
            ),
            {"version_id": version_id},
        )
    ).first()
    return row is not None


async def _mark_attempt_staging_pending_delete(
    session: AsyncSession,
    *,
    version_id: UUID,
    lease_token: UUID,
    now: datetime,
) -> None:
    """Mark staging artifacts created by ``lease_token`` for orphan cleanup."""
    await session.execute(
        update(DatasetIngestionArtifact)
        .where(
            DatasetIngestionArtifact.dataset_version_id == version_id,
            DatasetIngestionArtifact.attempt_lease_token == lease_token,
            DatasetIngestionArtifact.status == "staging",
        )
        .values(status="pending_delete", updated_at=now)
    )


async def enqueue_dataset_deletion_artifacts(
    session: AsyncSession,
    *,
    workspace_id: UUID,
    dataset_id: UUID,
    now: datetime | None = None,
) -> int:
    """Enqueue all unique storage keys of a dataset for safe Reaper deletion.

    MUST be called inside the same transaction as soft/hard dataset deletion so
    keys survive ``ON DELETE SET NULL`` cascades and zero-copy shared keys are
    deduplicated cleanly.
    """
    ts = (now or datetime.now(UTC)).astimezone(UTC)
    versions = (
        (
            await session.execute(
                select(DatasetVersion)
                .where(
                    DatasetVersion.workspace_id == workspace_id,
                    DatasetVersion.dataset_id == dataset_id,
                )
                .order_by(DatasetVersion.id.asc())
                .with_for_update()
            )
        )
        .scalars()
        .all()
    )
    version_ids = [v.id for v in versions]
    if version_ids:
        await session.execute(
            update(DatasetIngestionArtifact)
            .where(
                DatasetIngestionArtifact.dataset_version_id.in_(version_ids),
                DatasetIngestionArtifact.status.in_(("staging", "committed")),
            )
            .values(status="pending_delete", updated_at=ts)
        )

    keys: set[str] = set()
    existing_keys: set[str] = set()
    if version_ids:
        rows = await session.execute(
            select(DatasetIngestionArtifact.storage_key).where(
                DatasetIngestionArtifact.dataset_version_id.in_(version_ids)
            )
        )
        existing_keys = {str(k) for k in rows.scalars().all()}

    for version in versions:
        if version.raw_storage_key:
            keys.add(version.raw_storage_key)
        if version.parquet_storage_key:
            keys.add(version.parquet_storage_key)

    enqueued = 0
    dummy_lease = uuid4()
    for key in sorted(keys - existing_keys):
        # Skip if already tracked globally (e.g. shared key).
        exists_global = (
            await session.execute(
                select(DatasetIngestionArtifact.id).where(
                    DatasetIngestionArtifact.storage_key == key
                )
            )
        ).first()
        if exists_global is not None:
            continue
        session.add(
            DatasetIngestionArtifact(
                id=uuid4(),
                dataset_version_id=None,
                workspace_id=workspace_id,
                storage_key=key,
                artifact_kind="parquet_normalized",
                attempt_lease_token=dummy_lease,
                status="pending_delete",
                created_at=ts,
                updated_at=ts,
            )
        )
        enqueued += 1
    await session.flush()
    return enqueued


@dataclass(frozen=True, slots=True)
class RawStreamHandle:
    """Validated metadata returned before opening a raw storage stream outside DB TX."""

    object_key: StorageObjectKey
    expected_sha256: str
    file_size_bytes: int


@dataclass(frozen=True, slots=True)
class _ClaimTxOutcome:
    """Internal result returned from ``claim_attempt()`` AFTER commit."""

    kind: Literal[
        "claimed",
        "already_terminal",
        "stale_generation",
        "not_found",
        "raw_metadata_mismatch",
        "lease_busy",
        "backoff_active",
        "attempt_limit_exceeded",
        "generation_limit_exceeded",
    ]
    current_status: str | None = None
    current_generation: int | None = None
    attempt_id: UUID | None = None
    lease_token: UUID | None = None
    expires_at: datetime | None = None
    now: datetime | None = None
    attempt_number: int | None = None
    file_format: str | None = None
    raw_sha256: str | None = None
    raw_size: int | None = None
    workspace_id: UUID | None = None
    dataset_id: UUID | None = None
    dataset_version_id: UUID | None = None
    created_at: datetime | None = None


class DatasetIngestionService:
    """Core backend orchestration for `/internal/v1/ingestion/*`."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        storage: StorageBackend,
        auth_service: IngestionAuthService,
        outbox_producer: OutboxProducer | None = None,
        audit_service: AuditService | None = None,
        metrics: IngestionMetricsRegistry | None = None,
    ) -> None:
        self._settings = settings
        self._session_factory = session_factory
        self._storage = storage
        self._auth = auth_service
        self._outbox = outbox_producer if outbox_producer is not None else OutboxProducer()
        self._audit = audit_service
        self._metrics = metrics if metrics is not None else get_default_ingestion_metrics()

    def _scopes_for_format(self, file_format: str) -> frozenset[str]:
        if file_format == "parquet":
            # Zero-copy Parquet (ING-DEC-03): worker must NOT receive parquet:write scope.
            return ALL_CAPABILITY_SCOPES - {"parquet:write"}
        return ALL_CAPABILITY_SCOPES

    async def claim_attempt(
        self,
        request: ClaimAttemptRequest,
        *,
        correlation_id: str | None = None,
    ) -> (
        ClaimAttemptClaimedResponse
        | ClaimAttemptAlreadyTerminalResponse
        | ClaimAttemptStaleGenerationResponse
    ):
        """Idempotently claim a dataset version under ``SELECT ... FOR UPDATE``.

        All database mutations (including terminal ``failed`` transitions on
        limit exhaustion and recovery retry Outbox insertion during active
        backoff) commit BEFORE any HTTP-mapped exception is raised.
        """
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion)
                        .where(
                            DatasetVersion.workspace_id == request.workspace_id,
                            DatasetVersion.dataset_id == request.dataset_id,
                            DatasetVersion.id == request.dataset_version_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if version is None:
                    outcome = _ClaimTxOutcome(kind="not_found")
                else:
                    dataset_status = (
                        await session.execute(
                            select(Dataset.status).where(
                                Dataset.id == version.dataset_id,
                                Dataset.workspace_id == version.workspace_id,
                            )
                        )
                    ).scalar_one_or_none()
                    if dataset_status is None or dataset_status == DatasetStatus.DELETED.value:
                        outcome = _ClaimTxOutcome(kind="already_terminal", current_status="deleted")
                    elif version.status in _TERMINAL_OR_DONE_STATUSES:
                        outcome = _ClaimTxOutcome(
                            kind="already_terminal", current_status=version.status
                        )
                    elif version.file_format not in ("csv", "parquet"):
                        outcome = _ClaimTxOutcome(
                            kind="already_terminal", current_status="unsupported_format"
                        )
                    # Reject stale generation BEFORE mutating anything.
                    elif request.generation < version.ingestion_generation_count:
                        outcome = _ClaimTxOutcome(
                            kind="stale_generation",
                            current_generation=version.ingestion_generation_count,
                        )
                    elif (
                        version.sha256 != request.expected_raw_sha256
                        or version.file_size_bytes != request.expected_raw_file_size_bytes
                    ):
                        outcome = _ClaimTxOutcome(kind="raw_metadata_mismatch")
                    # Active lease held by another worker.
                    elif (
                        version.ingestion_lease_owner is not None
                        and version.ingestion_lease_expires_at is not None
                        and version.ingestion_lease_expires_at > now
                    ):
                        outcome = _ClaimTxOutcome(kind="lease_busy")
                    # Retry backoff window active (Protocol D in docs/49 §4.5).
                    elif (
                        version.status == DatasetVersionStatus.UPLOADED.value
                        and version.ingestion_lease_owner is None
                        and version.ingestion_next_attempt_at is not None
                        and version.ingestion_next_attempt_at > now
                    ):
                        has_pending = await _has_pending_outbox_event(session, version.id)
                        if not has_pending:
                            if (
                                version.ingestion_generation_count
                                >= self._settings.ingestion_max_total_generations
                            ):
                                await self._transition_terminal_failed(
                                    session,
                                    version,
                                    error_code="GENERATION_LIMIT_EXCEEDED",
                                    correlation_id=correlation_id,
                                    now=now,
                                )
                                outcome = _ClaimTxOutcome(kind="generation_limit_exceeded")
                            else:
                                next_gen = version.ingestion_generation_count + 1
                                version.ingestion_generation_count = next_gen
                                version.ingestion_updated_at = now
                                await self._outbox.append_event(
                                    session,
                                    build_ingestion_outbox_envelope(
                                        workspace_id=version.workspace_id,
                                        dataset_id=version.dataset_id,
                                        dataset_version_id=version.id,
                                        file_format=version.file_format,
                                        raw_sha256=version.sha256,
                                        raw_file_size_bytes=version.file_size_bytes,
                                        generation=next_gen,
                                        attempt_reason="recovery_requeue",
                                        correlation_id=correlation_id,
                                        created_at=now,
                                        available_at=version.ingestion_next_attempt_at,
                                    ),
                                )
                                await session.flush()
                                outcome = _ClaimTxOutcome(kind="backoff_active")
                        else:
                            outcome = _ClaimTxOutcome(kind="backoff_active")
                    # Enforce durable DB attempt limit before issuing a new lease.
                    elif version.ingestion_attempt_count >= self._settings.ingestion_max_attempts:
                        await self._transition_terminal_failed(
                            session,
                            version,
                            error_code="ATTEMPT_LIMIT_EXCEEDED",
                            correlation_id=correlation_id,
                            now=now,
                        )
                        outcome = _ClaimTxOutcome(kind="attempt_limit_exceeded")
                    else:
                        attempt_id = uuid4()
                        lease_token = uuid4()
                        expires_at = now + timedelta(
                            seconds=self._settings.ingestion_lease_ttl_seconds
                        )
                        version.status = DatasetVersionStatus.VALIDATING.value
                        version.ingestion_attempt_count += 1
                        version.ingestion_lease_owner = lease_token
                        version.ingestion_lease_expires_at = expires_at
                        version.ingestion_next_attempt_at = None
                        if version.ingestion_started_at is None:
                            version.ingestion_started_at = now
                        version.ingestion_updated_at = now
                        outcome = _ClaimTxOutcome(
                            kind="claimed",
                            attempt_id=attempt_id,
                            lease_token=lease_token,
                            expires_at=expires_at,
                            now=now,
                            attempt_number=version.ingestion_attempt_count,
                            file_format=version.file_format,
                            raw_sha256=version.sha256,
                            raw_size=int(version.file_size_bytes),
                            workspace_id=version.workspace_id,
                            dataset_id=version.dataset_id,
                            dataset_version_id=version.id,
                            created_at=version.created_at,
                        )
                        await session.flush()
        except SQLAlchemyError as exc:
            logger.warning(
                "Database error during ingestion claim",
                extra={"event": "ingestion_claim_db_error", "error_type": type(exc).__name__},
            )
            raise IngestionDbUnavailableError() from exc

        # Map committed transaction outcome to HTTP-visible response or exception.
        if outcome.kind == "not_found":
            raise DatasetVersionNotFoundError()
        if outcome.kind == "raw_metadata_mismatch":
            raise RawMetadataMismatchError()
        if outcome.kind == "lease_busy":
            raise IngestionLeaseBusyError()
        if outcome.kind == "backoff_active":
            raise IngestionBackoffActiveError()
        if outcome.kind == "generation_limit_exceeded":
            raise IngestionGenerationLimitExceededError()
        if outcome.kind == "attempt_limit_exceeded":
            raise IngestionAttemptLimitExceededError()
        if outcome.kind == "already_terminal":
            assert outcome.current_status is not None
            return ClaimAttemptAlreadyTerminalResponse(current_status=outcome.current_status)
        if outcome.kind == "stale_generation":
            assert outcome.current_generation is not None
            return ClaimAttemptStaleGenerationResponse(
                current_generation=outcome.current_generation
            )

        assert (
            outcome.attempt_id is not None
            and outcome.lease_token is not None
            and outcome.expires_at is not None
            and outcome.now is not None
            and outcome.attempt_number is not None
            and outcome.file_format is not None
            and outcome.raw_sha256 is not None
            and outcome.raw_size is not None
            and outcome.workspace_id is not None
            and outcome.dataset_id is not None
            and outcome.dataset_version_id is not None
            and outcome.created_at is not None
        )
        attempt_id = outcome.attempt_id
        lease_token = outcome.lease_token
        expires_at = outcome.expires_at
        now = outcome.now
        attempt_number = outcome.attempt_number
        file_format = outcome.file_format
        raw_sha256 = outcome.raw_sha256
        raw_size = outcome.raw_size
        ws_id = outcome.workspace_id
        ds_id = outcome.dataset_id
        ver_id = outcome.dataset_version_id
        created_at = outcome.created_at

        scopes = self._scopes_for_format(file_format)
        capability_token = self._auth.mint_capability_token(
            attempt_id=attempt_id,
            workspace_id=ws_id,
            dataset_id=ds_id,
            dataset_version_id=ver_id,
            lease_token=lease_token,
            scopes=scopes,
            expires_at_epoch=int(expires_at.timestamp()),
            now_epoch=int(now.timestamp()),
        )
        queue_wait_s = max(0.0, (now - created_at.astimezone(UTC)).total_seconds())
        self._metrics.inc("ingestion_started", file_format=file_format)
        self._metrics.observe("queue_wait_duration", queue_wait_s, file_format=file_format)
        logger.info(
            "Ingestion attempt claimed",
            extra={
                "event": "ingestion_started",
                "workspace_id": str(ws_id),
                "dataset_version_id": str(ver_id),
                "outbox_event_id": str(request.outbox_event_id),
                "attempt_id": str(attempt_id),
                "attempt_number": attempt_number,
                "file_format": file_format,
                "correlation_id": correlation_id,
            },
        )
        limits = dict(_DEFAULT_PROCESSING_LIMITS)
        limits["max_input_bytes"] = self._settings.storage_max_object_size_bytes
        limits["max_parquet_output_bytes"] = self._settings.ingestion_max_parquet_output_bytes
        return ClaimAttemptClaimedResponse(
            attempt_id=attempt_id,
            lease_token=lease_token,
            lease_expires_at=expires_at,
            capability_token=capability_token,
            file_format="csv" if file_format == "csv" else "parquet",
            raw_sha256=raw_sha256,
            raw_file_size_bytes=raw_size,
            attempt_number=attempt_number,
            processing_limits=limits,
            csv_options=dict(_DEFAULT_CSV_OPTIONS),
        )

    async def heartbeat(self, claims: CapabilityClaims) -> HeartbeatResponse:
        """Renew active ingestion lease strictly fenced by ``claims.lease_token``."""
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                expires_at = now + timedelta(seconds=self._settings.ingestion_lease_ttl_seconds)
                updated = (
                    await session.execute(
                        update(DatasetVersion)
                        .where(
                            DatasetVersion.id == claims.dataset_version_id,
                            DatasetVersion.workspace_id == claims.workspace_id,
                            DatasetVersion.dataset_id == claims.dataset_id,
                            DatasetVersion.ingestion_lease_owner == claims.lease_token,
                            DatasetVersion.ingestion_lease_expires_at > now,
                            DatasetVersion.status.in_(
                                (
                                    DatasetVersionStatus.VALIDATING.value,
                                    DatasetVersionStatus.CONVERTING.value,
                                )
                            ),
                        )
                        .values(
                            ingestion_lease_expires_at=expires_at,
                            ingestion_updated_at=now,
                        )
                        .returning(DatasetVersion.id)
                    )
                ).scalar_one_or_none()
                if updated is None:
                    raise IngestionLeaseLostError()
        except SQLAlchemyError as exc:
            logger.warning(
                "Database error during ingestion heartbeat",
                extra={"event": "ingestion_heartbeat_db_error", "error_type": type(exc).__name__},
            )
            raise IngestionDbUnavailableError() from exc

        refreshed = self._auth.mint_capability_token(
            attempt_id=claims.attempt_id,
            workspace_id=claims.workspace_id,
            dataset_id=claims.dataset_id,
            dataset_version_id=claims.dataset_version_id,
            lease_token=claims.lease_token,
            scopes=claims.scopes,
            expires_at_epoch=int(expires_at.timestamp()),
            now_epoch=int(now.timestamp()),
        )
        return HeartbeatResponse(lease_expires_at=expires_at, capability_token=refreshed)

    async def resolve_raw_stream(self, claims: CapabilityClaims) -> RawStreamHandle:
        """Verify active lease in a short TX, close TX, and return raw handle."""
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion).where(
                            DatasetVersion.id == claims.dataset_version_id,
                            DatasetVersion.workspace_id == claims.workspace_id,
                            DatasetVersion.dataset_id == claims.dataset_id,
                        )
                    )
                ).scalar_one_or_none()
                if version is None:
                    raise DatasetVersionNotFoundError()
                if (
                    version.ingestion_lease_owner != claims.lease_token
                    or version.ingestion_lease_expires_at is None
                    or version.ingestion_lease_expires_at <= now
                    or version.status
                    not in (
                        DatasetVersionStatus.VALIDATING.value,
                        DatasetVersionStatus.CONVERTING.value,
                    )
                ):
                    raise IngestionLeaseLostError()
                if (
                    not version.raw_storage_key
                    or not version.sha256
                    or version.file_size_bytes is None
                ):
                    raise RawObjectMissingError()
                object_key = StorageObjectKey.parse(version.raw_storage_key)
                expected_sha = version.sha256
                file_size = int(version.file_size_bytes)
        except SQLAlchemyError as exc:
            raise IngestionDbUnavailableError() from exc

        try:
            exists = await asyncio.to_thread(self._storage.exists, object_key)
        except StorageError as exc:
            raise StorageReadFailedError() from exc
        if not exists:
            raise RawObjectMissingError()
        self._metrics.observe("processing_input_bytes", float(file_size))
        return RawStreamHandle(
            object_key=object_key,
            expected_sha256=expected_sha,
            file_size_bytes=file_size,
        )

    async def iter_raw_bytes(self, handle: RawStreamHandle) -> AsyncIterator[bytes]:
        """Stream raw object bytes with pre-read SHA-256 verification outside DB TX."""
        chunk_size = self._settings.storage_chunk_size_bytes
        cm = self._storage.open_read(
            handle.object_key,
            expected_sha256=handle.expected_sha256,
        )
        stream_obj = None
        try:
            stream_obj = await asyncio.to_thread(cm.__enter__)
            while True:
                chunk = await asyncio.to_thread(stream_obj.read, chunk_size)
                if not chunk:
                    break
                yield chunk
        except StorageObjectNotFoundError as exc:
            raise RawObjectMissingError() from exc
        except StorageIntegrityMismatchError as exc:
            logger.error(
                "Raw storage integrity mismatch during ingestion read",
                extra={"event": "raw_integrity_mismatch"},
            )
            raise RawIntegrityMismatchError() from exc
        except StorageError as exc:
            raise StorageReadFailedError() from exc
        finally:
            if stream_obj is not None:
                await asyncio.to_thread(cm.__exit__, None, None, None)

    async def update_status(
        self,
        claims: CapabilityClaims,
        *,
        target_status: str,
        correlation_id: str | None = None,
    ) -> StatusUpdateResponse:
        """Advance fenced intermediate status (``validating -> converting``, idempotent)."""
        if target_status != DatasetVersionStatus.CONVERTING.value:
            raise InvalidVersionStateTransitionError()
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion)
                        .where(
                            DatasetVersion.id == claims.dataset_version_id,
                            DatasetVersion.workspace_id == claims.workspace_id,
                            DatasetVersion.dataset_id == claims.dataset_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if version is None:
                    raise DatasetVersionNotFoundError()
                if (
                    version.ingestion_lease_owner != claims.lease_token
                    or version.ingestion_lease_expires_at is None
                    or version.ingestion_lease_expires_at <= now
                ):
                    raise IngestionLeaseLostError()
                if version.status == DatasetVersionStatus.CONVERTING.value:
                    return StatusUpdateResponse(status=version.status)
                if version.status != DatasetVersionStatus.VALIDATING.value:
                    raise InvalidVersionStateTransitionError()
                version.status = DatasetVersionStatus.CONVERTING.value
                version.ingestion_updated_at = now
                file_format = version.file_format
                await session.flush()
        except SQLAlchemyError as exc:
            raise IngestionDbUnavailableError() from exc

        self._metrics.inc("validation_completed", file_format=file_format)
        logger.info(
            "Ingestion validation completed",
            extra={
                "event": "validation_completed",
                "dataset_version_id": str(claims.dataset_version_id),
                "attempt_id": str(claims.attempt_id),
                "file_format": file_format,
                "correlation_id": correlation_id,
            },
        )
        return StatusUpdateResponse(status=DatasetVersionStatus.CONVERTING.value)

    async def stage_parquet_artifact(
        self,
        claims: CapabilityClaims,
        *,
        expected_sha256: str,
        declared_size: int,
        chunks: AsyncIterator[bytes],
        correlation_id: str | None = None,
    ) -> ParquetUploadResponse:
        """Persist normalized Parquet via TX A -> storage outside TX -> TX B."""
        max_bytes = self._settings.ingestion_max_parquet_output_bytes
        if declared_size < 0 or declared_size > max_bytes:
            raise ProcessingOutputTooLargeError()

        artifact_id = uuid4()
        parquet_key = StorageObjectKey.generate()

        # TX A: durably register staging row BEFORE put_object() runs.
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion)
                        .where(
                            DatasetVersion.id == claims.dataset_version_id,
                            DatasetVersion.workspace_id == claims.workspace_id,
                            DatasetVersion.dataset_id == claims.dataset_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if version is None:
                    raise DatasetVersionNotFoundError()
                if (
                    version.ingestion_lease_owner != claims.lease_token
                    or version.ingestion_lease_expires_at is None
                    or version.ingestion_lease_expires_at <= now
                    or version.status
                    not in (
                        DatasetVersionStatus.VALIDATING.value,
                        DatasetVersionStatus.CONVERTING.value,
                    )
                ):
                    raise IngestionLeaseLostError()
                session.add(
                    DatasetIngestionArtifact(
                        id=artifact_id,
                        dataset_version_id=version.id,
                        workspace_id=version.workspace_id,
                        storage_key=parquet_key.value,
                        artifact_kind="parquet_normalized",
                        attempt_lease_token=claims.lease_token,
                        status="staging",
                        created_at=now,
                        updated_at=now,
                    )
                )
                await session.flush()
        except SQLAlchemyError as exc:
            raise IngestionDbUnavailableError() from exc

        # Constant-memory bounded streaming write STRICTLY outside PostgreSQL TX.
        # SHA-256 and declared_size are verified BEFORE returning EOF so
        # StorageBackend.put_object() never atomically links a corrupted object.
        q: queue.Queue[object] = queue.Queue(maxsize=4)
        sentinel = object()

        class _ParquetAbort(Exception):
            def __init__(self, cause: BaseException) -> None:
                super().__init__(type(cause).__name__)
                self.cause = cause

        def _chunk_iter() -> Iterator[bytes]:
            hasher = hashlib.sha256()
            total = 0
            while True:
                item = q.get()
                if item is sentinel:
                    break
                if isinstance(item, _ParquetAbort):
                    raise item
                assert isinstance(item, bytes)
                total += len(item)
                if total > max_bytes:
                    raise _ParquetAbort(ProcessingOutputTooLargeError())
                hasher.update(item)
                yield item
            if total != declared_size or hasher.hexdigest() != expected_sha256:
                raise _ParquetAbort(IntegrityMismatchError())

        def _run_put() -> Any:
            return self._storage.put_object(
                _chunk_iter(),
                key=parquet_key,
                content_type="application/vnd.apache.parquet",
                max_bytes=max_bytes,
            )

        storage_task = asyncio.create_task(asyncio.to_thread(_run_put))
        total_fed = 0
        try:
            async for piece in chunks:
                if not piece:
                    continue
                total_fed += len(piece)
                if total_fed > max_bytes:
                    raise ProcessingOutputTooLargeError()
                if storage_task.done():
                    break
                await asyncio.to_thread(q.put, piece)
            if not storage_task.done():
                await asyncio.to_thread(q.put, sentinel)
            meta = await storage_task
        except _ParquetAbort as abort_exc:
            await self._mark_artifact_pending_delete_best_effort(
                artifact_id,
                "OUTPUT_TOO_LARGE"
                if isinstance(abort_exc.cause, ProcessingOutputTooLargeError)
                else "INTEGRITY_MISMATCH",
            )
            raise abort_exc.cause from None
        except ProcessingOutputTooLargeError:
            while not q.empty():
                try:
                    q.get_nowait()
                except queue.Empty:
                    break
            await asyncio.to_thread(q.put, _ParquetAbort(ProcessingOutputTooLargeError()))
            with contextlib.suppress(BaseException):
                await storage_task
            await self._mark_artifact_pending_delete_best_effort(artifact_id, "OUTPUT_TOO_LARGE")
            raise
        except StorageObjectTooLargeError as exc:
            await self._mark_artifact_pending_delete_best_effort(artifact_id, "OUTPUT_TOO_LARGE")
            raise ProcessingOutputTooLargeError() from exc
        except StorageIntegrityMismatchError as exc:
            await self._mark_artifact_pending_delete_best_effort(artifact_id, "INTEGRITY_MISMATCH")
            raise IntegrityMismatchError() from exc
        except StorageError as exc:
            await self._mark_artifact_pending_delete_best_effort(
                artifact_id, "STORAGE_WRITE_FAILED"
            )
            raise StorageWriteFailedError() from exc

        # TX B: confirm lease still held; otherwise durably park staged object
        # for Reaper cleanup and COMMIT before raising IngestionLeaseLostError.
        tx_b_outcome: Literal["committed", "artifact_invalid", "lease_lost"]
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion)
                        .where(DatasetVersion.id == claims.dataset_version_id)
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                artifact = (
                    await session.execute(
                        select(DatasetIngestionArtifact)
                        .where(DatasetIngestionArtifact.id == artifact_id)
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if artifact is None:
                    tx_b_outcome = "artifact_invalid"
                else:
                    lease_valid = (
                        version is not None
                        and version.status
                        in (
                            DatasetVersionStatus.VALIDATING.value,
                            DatasetVersionStatus.CONVERTING.value,
                        )
                        and version.ingestion_lease_owner == claims.lease_token
                        and version.ingestion_lease_expires_at is not None
                        and version.ingestion_lease_expires_at > now
                    )
                    artifact.sha256 = meta.sha256
                    artifact.size_bytes = meta.size_bytes
                    artifact.updated_at = now
                    if not lease_valid:
                        artifact.status = "pending_delete"
                        artifact.last_error_code = "LEASE_LOST"
                        tx_b_outcome = "lease_lost"
                    else:
                        tx_b_outcome = "committed"
                    await session.flush()
        except SQLAlchemyError as exc:
            raise IngestionDbUnavailableError() from exc

        if tx_b_outcome == "artifact_invalid":
            raise IngestionArtifactInvalidError()
        if tx_b_outcome == "lease_lost":
            raise IngestionLeaseLostError()

        self._metrics.observe("processing_output_bytes", float(meta.size_bytes), converted="true")
        logger.info(
            "Staged normalized Parquet artifact",
            extra={
                "event": "conversion_completed",
                "dataset_version_id": str(claims.dataset_version_id),
                "attempt_id": str(claims.attempt_id),
                "converted_to_parquet": True,
                "output_bytes": meta.size_bytes,
                "correlation_id": correlation_id,
            },
        )
        return ParquetUploadResponse(
            artifact_id=artifact_id,
            parquet_sha256=meta.sha256,
            parquet_file_size_bytes=meta.size_bytes,
        )

    async def _mark_artifact_pending_delete_best_effort(
        self, artifact_id: UUID, error_code: str
    ) -> None:
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                await session.execute(
                    update(DatasetIngestionArtifact)
                    .where(DatasetIngestionArtifact.id == artifact_id)
                    .values(
                        status="pending_delete",
                        last_error_code=error_code,
                        updated_at=now,
                    )
                )
        except SQLAlchemyError:
            logger.warning(
                "Could not immediately mark staging artifact pending_delete; reaper will recover",
                extra={"event": "artifact_mark_cleanup_deferred", "artifact_id": str(artifact_id)},
            )

    async def complete_attempt(
        self,
        claims: CapabilityClaims,
        request: CompleteAttemptRequest,
        *,
        correlation_id: str | None = None,
    ) -> CompleteAttemptResponse:
        """Complete ingestion with durable idempotent replay BEFORE active-lease check."""
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion)
                        .where(
                            DatasetVersion.id == claims.dataset_version_id,
                            DatasetVersion.workspace_id == claims.workspace_id,
                            DatasetVersion.dataset_id == claims.dataset_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if version is None:
                    raise DatasetVersionNotFoundError()

                # Step 1: Durable completion replay check BEFORE active-lease check!
                if version.status in _COMPLETED_STATUSES:
                    if version.ingestion_completed_attempt_id != claims.attempt_id:
                        raise AttemptMismatchError()
                    if version.ingestion_completed_lease_token != claims.lease_token:
                        raise IngestionLeaseLostError()
                    await self._verify_completion_replay_matches(session, version, request)
                    return CompleteAttemptResponse(
                        status=version.status,
                        completed_at=version.ingestion_completed_at or version.created_at,
                        idempotent_replay=True,
                    )

                # Step 2: Terminal failure check.
                if version.status == DatasetVersionStatus.FAILED.value:
                    raise VersionAlreadyFailedError()

                # Step 3: Active-lease check for first completion.
                if (
                    version.ingestion_lease_owner != claims.lease_token
                    or version.ingestion_lease_expires_at is None
                    or version.ingestion_lease_expires_at <= now
                    or version.status
                    not in (
                        DatasetVersionStatus.VALIDATING.value,
                        DatasetVersionStatus.CONVERTING.value,
                    )
                ):
                    raise IngestionLeaseLostError()

                # Step 4: Verify artifact integrity & zero-copy rules.
                parquet_key: str
                committed_artifact_id: UUID | None = None
                if request.converted_to_parquet:
                    if request.artifact_id is None:
                        raise IngestionArtifactInvalidError()
                    artifact = (
                        await session.execute(
                            select(DatasetIngestionArtifact)
                            .where(
                                DatasetIngestionArtifact.id == request.artifact_id,
                                DatasetIngestionArtifact.dataset_version_id == version.id,
                                DatasetIngestionArtifact.workspace_id == version.workspace_id,
                            )
                            .with_for_update()
                        )
                    ).scalar_one_or_none()
                    if (
                        artifact is None
                        or artifact.attempt_lease_token != claims.lease_token
                        or artifact.status != "staging"
                        or artifact.sha256 != request.parquet_sha256
                        or artifact.size_bytes != request.parquet_file_size_bytes
                    ):
                        raise IngestionArtifactInvalidError()
                    parquet_key = artifact.storage_key
                    committed_artifact_id = artifact.id
                    artifact.status = "committed"
                    artifact.updated_at = now
                else:
                    # Zero-copy Parquet (ING-DEC-03)
                    if request.artifact_id is not None:
                        raise IngestionArtifactInvalidError(
                            "artifact_id must be null for zero-copy Parquet completion."
                        )
                    if (
                        version.file_format != "parquet"
                        or not version.raw_storage_key
                        or request.parquet_sha256 != version.sha256
                        or request.parquet_file_size_bytes != version.file_size_bytes
                    ):
                        raise IntegrityMismatchError(
                            "Zero-copy Parquet metadata must match raw upload metadata."
                        )
                    parquet_key = version.raw_storage_key

                # Park all other staging artifacts for this version into pending_delete.
                cleanup_stmt = (
                    update(DatasetIngestionArtifact)
                    .where(
                        DatasetIngestionArtifact.dataset_version_id == version.id,
                        DatasetIngestionArtifact.status == "staging",
                    )
                    .values(status="pending_delete", updated_at=now)
                )
                if committed_artifact_id is not None:
                    cleanup_stmt = cleanup_stmt.where(
                        DatasetIngestionArtifact.id != committed_artifact_id
                    )
                await session.execute(cleanup_stmt)

                # Step 5: Persist processed state, durable completion identity & clear lease.
                version.parquet_storage_key = parquet_key
                version.parquet_sha256 = request.parquet_sha256
                version.parquet_file_size_bytes = request.parquet_file_size_bytes
                version.row_count = request.row_count
                version.col_count = request.column_count
                version.schema_json = request.table_schema
                version.parser_name = request.parser_name
                version.parser_version = request.parser_version
                version.schema_contract_version = request.schema_contract_version
                version.status = DatasetVersionStatus.PROCESSED.value
                version.error_code = None
                version.ingestion_completed_attempt_id = claims.attempt_id
                version.ingestion_completed_lease_token = claims.lease_token
                version.ingestion_completed_at = now
                version.ingestion_updated_at = now
                version.ingestion_lease_owner = None
                version.ingestion_lease_expires_at = None
                version.ingestion_next_attempt_at = None

                started_at = version.ingestion_started_at or now
                file_format = version.file_format
                if self._audit is not None:
                    await self._audit.record_event(
                        session,
                        AuditEventInput(
                            action_type=AuditAction.DATASET_INGESTION_COMPLETED.value,
                            resource_type="dataset_version",
                            resource_id=str(version.id),
                            status=AuditStatus.ALLOWED,
                            workspace_id=version.workspace_id,
                            trace_id=correlation_id,
                            metadata={
                                "file_format": file_format,
                                "row_count": request.row_count,
                                "column_count": request.column_count,
                                "converted": request.converted_to_parquet,
                                "parser_version": request.parser_version,
                            },
                        ),
                        now=now,
                    )
                await session.flush()
        except SQLAlchemyError as exc:
            raise IngestionDbUnavailableError() from exc

        duration_s = max(0.0, (now - started_at.astimezone(UTC)).total_seconds())
        self._metrics.observe(
            "processing_duration", duration_s, file_format=file_format, outcome="processed"
        )
        self._metrics.inc(
            "conversion_completed",
            file_format=file_format,
            converted="true" if request.converted_to_parquet else "false",
        )
        if not request.converted_to_parquet:
            self._metrics.observe(
                "processing_output_bytes",
                float(request.parquet_file_size_bytes),
                converted="false",
            )
        return CompleteAttemptResponse(
            status=DatasetVersionStatus.PROCESSED.value,
            completed_at=now,
            idempotent_replay=False,
        )

    async def _verify_completion_replay_matches(
        self,
        session: AsyncSession,
        version: DatasetVersion,
        request: CompleteAttemptRequest,
    ) -> None:
        if (
            version.parquet_sha256 != request.parquet_sha256
            or version.parquet_file_size_bytes != request.parquet_file_size_bytes
            or version.row_count != request.row_count
            or version.col_count != request.column_count
            or version.parser_name != request.parser_name
            or version.parser_version != request.parser_version
            or version.schema_contract_version != request.schema_contract_version
            or version.schema_json is None
            or canonical_json_dumps(version.schema_json)
            != canonical_json_dumps(request.table_schema)
        ):
            raise CompletionPayloadMismatchError()

        if request.converted_to_parquet:
            if request.artifact_id is None:
                raise CompletionPayloadMismatchError()
            art = (
                await session.execute(
                    select(DatasetIngestionArtifact).where(
                        DatasetIngestionArtifact.id == request.artifact_id,
                        DatasetIngestionArtifact.dataset_version_id == version.id,
                        DatasetIngestionArtifact.status == "committed",
                    )
                )
            ).scalar_one_or_none()
            if art is None or art.storage_key != version.parquet_storage_key:
                raise CompletionPayloadMismatchError()
        elif request.artifact_id is not None or (
            version.parquet_storage_key != version.raw_storage_key
        ):
            raise CompletionPayloadMismatchError()

    async def fail_attempt(
        self,
        claims: CapabilityClaims,
        request: FailAttemptRequest,
        *,
        correlation_id: str | None = None,
    ) -> FailAttemptResponse:
        """Record terminal or retryable failure; retry creates next Outbox gen atomically."""
        effective_retryable = (
            False if request.error_code in NON_RETRYABLE_USER_ERROR_CODES else request.retryable
        )
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                version = (
                    await session.execute(
                        select(DatasetVersion)
                        .where(
                            DatasetVersion.id == claims.dataset_version_id,
                            DatasetVersion.workspace_id == claims.workspace_id,
                            DatasetVersion.dataset_id == claims.dataset_id,
                        )
                        .with_for_update()
                    )
                ).scalar_one_or_none()
                if version is None:
                    raise DatasetVersionNotFoundError()
                if (
                    version.status in _TERMINAL_OR_DONE_STATUSES
                    or version.ingestion_lease_owner != claims.lease_token
                    or version.ingestion_lease_expires_at is None
                    or version.ingestion_lease_expires_at <= now
                ):
                    raise IngestionLeaseLostError()

                await _mark_attempt_staging_pending_delete(
                    session,
                    version_id=version.id,
                    lease_token=claims.lease_token,
                    now=now,
                )

                file_format = version.file_format
                attempts_exhausted = (
                    version.ingestion_attempt_count >= self._settings.ingestion_max_attempts
                )
                gens_exhausted = (
                    version.ingestion_generation_count
                    >= self._settings.ingestion_max_total_generations
                )

                if not effective_retryable or attempts_exhausted or gens_exhausted:
                    final_code = request.error_code
                    if effective_retryable and attempts_exhausted:
                        final_code = "ATTEMPT_LIMIT_EXCEEDED"
                    elif effective_retryable and gens_exhausted:
                        final_code = "GENERATION_LIMIT_EXCEEDED"
                    await self._transition_terminal_failed(
                        session,
                        version,
                        error_code=final_code,
                        correlation_id=correlation_id,
                        now=now,
                    )
                    outcome = "failed"
                    resp = FailAttemptResponse(
                        status="failed",
                        is_terminal=True,
                        next_attempt_at=None,
                        generation=None,
                    )
                else:
                    delay_s = compute_ingestion_backoff_seconds(
                        version.ingestion_attempt_count,
                        base_seconds=self._settings.ingestion_backoff_base_seconds,
                        max_seconds=self._settings.ingestion_backoff_max_seconds,
                        jitter_ratio=self._settings.ingestion_backoff_jitter_ratio,
                    )
                    retry_at = now + timedelta(seconds=delay_s)
                    next_gen = version.ingestion_generation_count + 1
                    version.status = DatasetVersionStatus.UPLOADED.value
                    version.ingestion_generation_count = next_gen
                    version.ingestion_next_attempt_at = retry_at
                    version.ingestion_last_error_code = request.error_code
                    version.ingestion_lease_owner = None
                    version.ingestion_lease_expires_at = None
                    version.ingestion_updated_at = now
                    await self._outbox.append_event(
                        session,
                        build_ingestion_outbox_envelope(
                            workspace_id=version.workspace_id,
                            dataset_id=version.dataset_id,
                            dataset_version_id=version.id,
                            file_format=version.file_format,
                            raw_sha256=version.sha256 or "",
                            raw_file_size_bytes=int(version.file_size_bytes or 0),
                            generation=next_gen,
                            attempt_reason="transient_retry",
                            correlation_id=correlation_id,
                            created_at=now,
                            available_at=retry_at,
                        ),
                    )
                    await session.flush()
                    outcome = "retry"
                    resp = FailAttemptResponse(
                        status="retry_scheduled",
                        is_terminal=False,
                        next_attempt_at=retry_at,
                        generation=next_gen,
                    )
        except SQLAlchemyError as exc:
            raise IngestionDbUnavailableError() from exc

        self._metrics.inc(
            "ingestion_failed",
            file_format=file_format,
            outcome=outcome,
        )
        if outcome == "retry":
            self._metrics.inc("retry_count", layer="worker", error_code=request.error_code)
        return resp

    async def _transition_terminal_failed(
        self,
        session: AsyncSession,
        version: DatasetVersion,
        *,
        error_code: str,
        correlation_id: str | None,
        now: datetime,
    ) -> None:
        version.status = DatasetVersionStatus.FAILED.value
        version.error_code = error_code
        version.ingestion_last_error_code = error_code
        version.ingestion_completed_at = now
        version.ingestion_updated_at = now
        version.ingestion_lease_owner = None
        version.ingestion_lease_expires_at = None
        version.ingestion_next_attempt_at = None
        if self._audit is not None:
            await self._audit.record_event(
                session,
                AuditEventInput(
                    action_type=AuditAction.DATASET_INGESTION_FAILED.value,
                    resource_type="dataset_version",
                    resource_id=str(version.id),
                    status=AuditStatus.FAILED,
                    workspace_id=version.workspace_id,
                    trace_id=correlation_id,
                    metadata={
                        "file_format": version.file_format,
                        "error_code": error_code,
                        "attempt_count": version.ingestion_attempt_count,
                    },
                ),
                now=now,
            )
        await session.flush()
