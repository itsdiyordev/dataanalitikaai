"""Atomic PostgreSQL Reaper for expired leases, lost events, and orphan artifacts (TASK 2.4).

Guarantees:
- Uses ``FOR UPDATE SKIP LOCKED`` so concurrent Reaper instances and ``POST /fail``
  never double-create recovery Outbox generations.
- Strictly follows canonical lock order:
    ``dataset_versions`` -> ``dataset_ingestion_artifacts`` -> ``outbox_events``.
- Never deletes any object still referenced by ``dataset_versions.raw_storage_key``,
  ``dataset_versions.parquet_storage_key``, or any ``staging``/``committed`` row in
  ``dataset_ingestion_artifacts`` (protects zero-copy shared Parquet keys).
- Never modifies terminal ``processed``/``profiling``/``ready``/``failed`` versions.
- Performs ``StorageBackend.delete_object()`` strictly outside DB transactions.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.infrastructure.outbox.producer import OutboxProducer
from autonomous_data_analyst.modules.audit.schemas import AuditAction, AuditEventInput, AuditStatus
from autonomous_data_analyst.modules.audit.service import AuditService
from autonomous_data_analyst.modules.datasets.enums import DatasetStatus, DatasetVersionStatus
from autonomous_data_analyst.modules.datasets.ingestion_service import (
    _db_clock_now,
    _has_pending_outbox_event,
    build_ingestion_outbox_envelope,
)
from autonomous_data_analyst.modules.datasets.models import (
    Dataset,
    DatasetIngestionArtifact,
    DatasetVersion,
)
from autonomous_data_analyst.ports.storage import StorageBackend, StorageError, StorageObjectKey

logger = logging.getLogger("autonomous_data_analyst.ingestion.reaper")


@dataclass(frozen=True, slots=True)
class ReaperSweepResult:
    """Summary counters produced by one Reaper pass."""

    requeued_versions: int = 0
    failed_versions: int = 0
    deleted_artifacts: int = 0
    deferred_artifacts: int = 0
    skipped_referenced_artifacts: int = 0


class IngestionReaper:
    """Periodic recovery & orphan-artifact cleanup worker inside ``apps/api``."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        storage: StorageBackend,
        outbox_producer: OutboxProducer | None = None,
        audit_service: AuditService | None = None,
    ) -> None:
        self._settings = settings
        self._session_factory = session_factory
        self._storage = storage
        self._outbox = outbox_producer if outbox_producer is not None else OutboxProducer()
        self._audit = audit_service
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    async def run_once(
        self, *, max_versions: int = 20, max_artifacts: int = 50
    ) -> ReaperSweepResult:
        requeued = 0
        failed = 0
        for _ in range(max_versions):
            outcome = await self._recover_one_version()
            if outcome is None:
                break
            if outcome == "requeued":
                requeued += 1
            elif outcome == "failed":
                failed += 1

        deleted = 0
        deferred = 0
        skipped_ref = 0
        for _ in range(max_artifacts):
            art_outcome = await self._cleanup_one_artifact()
            if art_outcome is None:
                break
            if art_outcome == "deleted":
                deleted += 1
            elif art_outcome == "deferred":
                deferred += 1
            elif art_outcome == "skipped_referenced":
                skipped_ref += 1

        return ReaperSweepResult(
            requeued_versions=requeued,
            failed_versions=failed,
            deleted_artifacts=deleted,
            deferred_artifacts=deferred,
            skipped_referenced_artifacts=skipped_ref,
        )

    async def run_forever(self) -> None:
        interval = self._settings.ingestion_reaper_interval_seconds
        while not self._stop_event.is_set():
            try:
                await self.run_once()
            except Exception as exc:
                logger.warning(
                    "Ingestion reaper sweep error",
                    extra={"event": "ingestion_reaper_error", "error_type": type(exc).__name__},
                )
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)

    async def _recover_one_version(self) -> str | None:
        """Atomically inspect and recover at most ONE eligible non-terminal version."""
        grace_s = self._settings.ingestion_reaper_stuck_uploaded_grace_seconds
        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                row_id = (
                    await session.execute(
                        text(
                            """
                            SELECT dv.id
                            FROM public.dataset_versions dv
                            WHERE dv.status IN ('uploaded', 'validating', 'converting')
                              AND (
                                  -- Case 1: expired active lease
                                  (dv.ingestion_lease_owner IS NOT NULL
                                   AND dv.ingestion_lease_expires_at <= clock_timestamp())
                                  OR
                                  -- Case 2: unleased non-terminal version with no pending outbox
                                  (dv.ingestion_lease_owner IS NULL
                                   AND (dv.ingestion_next_attempt_at IS NULL
                                        OR dv.ingestion_next_attempt_at <= clock_timestamp())
                                   AND NOT EXISTS (
                                       SELECT 1
                                       FROM public.outbox_events oe
                                       WHERE oe.aggregate_type = 'dataset_version'
                                         AND oe.aggregate_id = dv.id
                                         AND oe.event_type = 'dataset.ingestion.requested'
                                         AND oe.published_at IS NULL
                                         AND oe.dead_lettered_at IS NULL
                                   )
                                   AND (
                                       EXISTS (
                                           SELECT 1
                                           FROM public.outbox_events oe_dlq
                                           WHERE oe_dlq.aggregate_type = 'dataset_version'
                                             AND oe_dlq.aggregate_id = dv.id
                                             AND oe_dlq.event_type = 'dataset.ingestion.requested'
                                             AND oe_dlq.dead_lettered_at IS NOT NULL
                                       )
                                       OR (
                                           COALESCE(
                                               (SELECT max(oe_pub.published_at)
                                                FROM public.outbox_events oe_pub
                                                WHERE oe_pub.aggregate_type = 'dataset_version'
                                                  AND oe_pub.aggregate_id = dv.id
                                                  AND oe_pub.event_type =
                                                      'dataset.ingestion.requested'
                                                  AND oe_pub.published_at IS NOT NULL),
                                               dv.created_at
                                           ) + make_interval(secs => :grace_seconds)
                                           <= clock_timestamp()
                                       )
                                   ))
                              )
                            ORDER BY dv.id
                            FOR UPDATE OF dv SKIP LOCKED
                            LIMIT 1
                            """
                        ),
                        {"grace_seconds": float(grace_s)},
                    )
                ).scalar_one_or_none()
                if row_id is None:
                    return None

                version = (
                    await session.execute(
                        select(DatasetVersion).where(DatasetVersion.id == row_id).with_for_update()
                    )
                ).scalar_one_or_none()
                if version is None:
                    return None

                # Re-verify invariants under lock.
                if version.status not in (
                    DatasetVersionStatus.UPLOADED.value,
                    DatasetVersionStatus.VALIDATING.value,
                    DatasetVersionStatus.CONVERTING.value,
                ):
                    return None
                if (
                    version.ingestion_lease_owner is not None
                    and version.ingestion_lease_expires_at is not None
                    and version.ingestion_lease_expires_at > now
                ):
                    return None
                if await _has_pending_outbox_event(session, version.id):
                    return None

                ds_status = (
                    await session.execute(
                        select(Dataset.status).where(Dataset.id == version.dataset_id)
                    )
                ).scalar_one_or_none()
                if ds_status is None or ds_status == DatasetStatus.DELETED.value:
                    await session.execute(
                        update(DatasetIngestionArtifact)
                        .where(
                            DatasetIngestionArtifact.dataset_version_id == version.id,
                            DatasetIngestionArtifact.status == "staging",
                        )
                        .values(status="pending_delete", updated_at=now)
                    )
                    return None

                # Park stale staging artifacts for cleanup.
                await session.execute(
                    update(DatasetIngestionArtifact)
                    .where(
                        DatasetIngestionArtifact.dataset_version_id == version.id,
                        DatasetIngestionArtifact.status == "staging",
                    )
                    .values(status="pending_delete", updated_at=now)
                )

                # Enforce durable limits before requeue.
                if (
                    version.ingestion_attempt_count >= self._settings.ingestion_max_attempts
                    or version.ingestion_generation_count
                    >= self._settings.ingestion_max_total_generations
                ):
                    err_code = (
                        "ATTEMPT_LIMIT_EXCEEDED"
                        if version.ingestion_attempt_count >= self._settings.ingestion_max_attempts
                        else "GENERATION_LIMIT_EXCEEDED"
                    )
                    version.status = DatasetVersionStatus.FAILED.value
                    version.error_code = err_code
                    version.ingestion_last_error_code = err_code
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
                                metadata={
                                    "file_format": version.file_format,
                                    "error_code": err_code,
                                    "attempt_count": version.ingestion_attempt_count,
                                },
                            ),
                            now=now,
                        )
                    await session.flush()
                    return "failed"

                next_gen = version.ingestion_generation_count + 1
                version.status = DatasetVersionStatus.UPLOADED.value
                version.ingestion_generation_count = next_gen
                version.ingestion_lease_owner = None
                version.ingestion_lease_expires_at = None
                version.ingestion_next_attempt_at = None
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
                        attempt_reason="recovery_requeue",
                        correlation_id=None,
                        created_at=now,
                        available_at=now,
                    ),
                )
                await session.flush()
                logger.info(
                    "Reaper requeued dataset version for recovery",
                    extra={
                        "event": "ingestion_reaper_requeued",
                        "dataset_version_id": str(version.id),
                        "generation": next_gen,
                    },
                )
                return "requeued"
        except SQLAlchemyError as exc:
            logger.warning(
                "Reaper version recovery failed; transaction rolled back",
                extra={"event": "ingestion_reaper_db_error", "error_type": type(exc).__name__},
            )
            return None

    async def _cleanup_one_artifact(self) -> str | None:
        """Delete at most ONE ``pending_delete`` artifact strictly outside DB TX."""
        artifact_id: UUID | None = None
        storage_key_str: str | None = None
        now_ts: datetime | None = None

        try:
            async with self._session_factory() as session, session.begin():
                now_ts = await _db_clock_now(session)
                artifact = (
                    await session.execute(
                        select(DatasetIngestionArtifact)
                        .where(DatasetIngestionArtifact.status == "pending_delete")
                        .order_by(
                            DatasetIngestionArtifact.updated_at.asc(),
                            DatasetIngestionArtifact.id.asc(),
                        )
                        .with_for_update(skip_locked=True)
                        .limit(1)
                    )
                ).scalar_one_or_none()
                if artifact is None:
                    return None

                # Reference check protecting zero-copy shared Parquet keys & live versions!
                referenced = (
                    await session.execute(
                        text(
                            """
                            SELECT 1
                            FROM public.dataset_versions
                            WHERE raw_storage_key = :storage_key
                               OR parquet_storage_key = :storage_key
                            UNION ALL
                            SELECT 1
                            FROM public.dataset_ingestion_artifacts
                            WHERE storage_key = :storage_key
                              AND status IN ('staging', 'committed')
                              AND id <> :artifact_id
                            LIMIT 1
                            """
                        ),
                        {"storage_key": artifact.storage_key, "artifact_id": artifact.id},
                    )
                ).first()
                if referenced is not None:
                    artifact.status = "deleted"
                    artifact.last_error_code = "SKIPPED_REFERENCED"
                    artifact.updated_at = now_ts
                    await session.flush()
                    return "skipped_referenced"

                artifact_id = artifact.id
                storage_key_str = artifact.storage_key
        except SQLAlchemyError as exc:
            logger.warning(
                "Reaper artifact lookup failed",
                extra={"event": "artifact_cleanup_db_error", "error_type": type(exc).__name__},
            )
            return None

        assert artifact_id is not None and storage_key_str is not None
        try:
            await asyncio.to_thread(
                self._storage.delete_object,
                StorageObjectKey.parse(storage_key_str),
            )
        except StorageError as exc:
            with suppress(SQLAlchemyError):
                async with self._session_factory() as session, session.begin():
                    now = await _db_clock_now(session)
                    await session.execute(
                        update(DatasetIngestionArtifact)
                        .where(DatasetIngestionArtifact.id == artifact_id)
                        .values(
                            delete_attempt_count=DatasetIngestionArtifact.delete_attempt_count + 1,
                            last_error_code="STORAGE_DELETE_FAILED",
                            updated_at=now,
                        )
                    )
            logger.warning(
                "Orphan artifact delete deferred after storage error",
                extra={
                    "event": "artifact_delete_deferred",
                    "artifact_id": str(artifact_id),
                    "error_type": type(exc).__name__,
                },
            )
            return "deferred"

        try:
            async with self._session_factory() as session, session.begin():
                now = await _db_clock_now(session)
                await session.execute(
                    update(DatasetIngestionArtifact)
                    .where(DatasetIngestionArtifact.id == artifact_id)
                    .values(
                        status="deleted",
                        last_error_code=None,
                        updated_at=now,
                    )
                )
        except SQLAlchemyError:
            return "deferred"
        return "deleted"
