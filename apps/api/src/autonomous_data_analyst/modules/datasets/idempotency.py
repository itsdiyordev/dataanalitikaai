"""Durable PostgreSQL two-stage idempotency model and repository (TASK 2.2 remediation)."""

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    select,
    update,
)
from sqlalchemy import text as sa_text
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from autonomous_data_analyst.infrastructure.database.base import Base, CreatedAtUTC, UpdatedAtUTC


class UploadIdempotencyKey(Base):
    """Tracks durable two-stage idempotent upload reservations scoped by workspace and user.

    Lifecycle:
    - Stage 1 (pre-stream short TX): inserts ``status='in_progress'`` with
      ``pre_stream_fingerprint``, ``reservation_token`` (fencing UUID), and
      ``request_fingerprint=None``.
    - Pre-publication (short TX before ``StorageBackend.put_object``): persists
      ``pending_object_key`` so even a hard kill right after ``os.link()`` leaves
      a durable recovery reference in PostgreSQL.
    - Stage 2 (post-stream short TX): records ``expected_sha256``,
      ``expected_size_bytes``, and final ``request_fingerprint``.
    - Completion (final registration TX): sets ``status='completed'`` and
      ``response_*`` atomically with ``DatasetVersion``.
    - Ambiguous commit outcome: sets or preserves ``status='reconciliation_required'``
      and ``pending_object_key`` without deleting the published object.
    """

    __tablename__ = "upload_idempotency_keys"
    __table_args__ = (
        UniqueConstraint(
            "workspace_id",
            "user_id",
            "idempotency_key",
            name="uq_upload_idempotency_scope_key",
        ),
        CheckConstraint(
            "idempotency_key IS NULL OR length(btrim(idempotency_key)) >= 8",
            name="key_min_len",
        ),
        CheckConstraint(
            "is_client_idempotent = (idempotency_key IS NOT NULL)",
            name="client_key_consistency",
        ),
        CheckConstraint(
            "operation_type IN ('create_dataset', 'create_version')",
            name="operation_allowlist",
        ),
        CheckConstraint(
            "request_fingerprint IS NULL OR "
            "(length(request_fingerprint) = 64 AND request_fingerprint ~ '^[0-9a-f]{64}$')",
            name="fingerprint_hex64",
        ),
        CheckConstraint(
            "pre_stream_fingerprint IS NULL OR "
            "(length(pre_stream_fingerprint) = 64 AND pre_stream_fingerprint ~ '^[0-9a-f]{64}$')",
            name="pre_fp_hex64",
        ),
        CheckConstraint(
            "expected_sha256 IS NULL OR "
            "(length(expected_sha256) = 64 AND expected_sha256 ~ '^[0-9a-f]{64}$')",
            name="expected_sha256_hex64",
        ),
        CheckConstraint(
            "expected_size_bytes IS NULL OR expected_size_bytes >= 0",
            name="expected_size_nonneg",
        ),
        CheckConstraint(
            "status IN ('in_progress', 'completed', 'failed', 'reconciliation_required')",
            name="status_allowlist",
        ),
        CheckConstraint(
            "response_payload IS NULL OR jsonb_typeof(response_payload) = 'object'",
            name="response_payload_object",
        ),
        Index("ix_upload_idempotency_status_expires", "status", "expires_at"),
        Index(
            "ix_upload_idempotency_pending_object_key",
            "pending_object_key",
            postgresql_where=sa_text("pending_object_key IS NOT NULL"),
        ),
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    workspace_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
    )
    user_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    is_client_idempotent: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        server_default=sa_text("true"),
    )
    operation_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_dataset_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    pre_stream_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    request_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reservation_token: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    pending_object_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    expected_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    expected_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    last_error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        server_default=sa_text("'in_progress'"),
    )
    response_dataset_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    response_version_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    response_payload: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True),
        nullable=True,
    )
    created_at: Mapped[CreatedAtUTC]
    updated_at: Mapped[UpdatedAtUTC]
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class UploadIdempotencyRepository:
    """Repository managing scoped idempotency rows without committing caller sessions."""

    async def try_reserve_stage1(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
        idempotency_key: str,
        operation_type: str,
        target_dataset_id: UUID | None,
        pre_stream_fingerprint: str,
        reservation_token: UUID,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey | None:
        """Atomically insert a Stage-1 ``in_progress`` reservation; return ``None`` on conflict."""
        stmt = (
            insert(UploadIdempotencyKey)
            .values(
                id=uuid4(),
                workspace_id=workspace_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
                is_client_idempotent=True,
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                pre_stream_fingerprint=pre_stream_fingerprint,
                request_fingerprint=None,
                reservation_token=reservation_token,
                pending_object_key=None,
                expected_sha256=None,
                expected_size_bytes=None,
                last_error_code=None,
                status="in_progress",
                response_dataset_id=None,
                response_version_id=None,
                response_payload=None,
                created_at=now,
                updated_at=now,
                expires_at=expires_at,
            )
            .on_conflict_do_nothing(constraint="uq_upload_idempotency_scope_key")
            .returning(UploadIdempotencyKey)
        )
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

    async def create_unkeyed_attempt(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
        operation_type: str,
        target_dataset_id: UUID | None,
        pre_stream_fingerprint: str,
        reservation_token: UUID,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey:
        """Create a durable internal recovery record for an upload without Idempotency-Key."""
        record = UploadIdempotencyKey(
            id=uuid4(),
            workspace_id=workspace_id,
            user_id=user_id,
            idempotency_key=None,
            is_client_idempotent=False,
            operation_type=operation_type,
            target_dataset_id=target_dataset_id,
            pre_stream_fingerprint=pre_stream_fingerprint,
            request_fingerprint=None,
            reservation_token=reservation_token,
            pending_object_key=None,
            expected_sha256=None,
            expected_size_bytes=None,
            last_error_code=None,
            status="in_progress",
            response_dataset_id=None,
            response_version_id=None,
            response_payload=None,
            created_at=now,
            updated_at=now,
            expires_at=expires_at,
        )
        session.add(record)
        await session.flush()
        return record

    async def renew_lease(
        self,
        session: AsyncSession,
        *,
        reservation_id: UUID,
        workspace_id: UUID,
        reservation_token: UUID,
        now: datetime,
        expires_at: datetime,
    ) -> bool:
        """Extend lease ONLY if ``reservation_token`` matches and status is ``in_progress``."""
        stmt = (
            update(UploadIdempotencyKey)
            .where(
                UploadIdempotencyKey.id == reservation_id,
                UploadIdempotencyKey.workspace_id == workspace_id,
                UploadIdempotencyKey.reservation_token == reservation_token,
                UploadIdempotencyKey.status == "in_progress",
            )
            .values(expires_at=expires_at, updated_at=now)
            .returning(UploadIdempotencyKey.id)
        )
        result = await session.execute(stmt)
        return result.scalar_one_or_none() is not None

    async def get_for_update(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
        idempotency_key: str,
    ) -> UploadIdempotencyKey | None:
        result = await session.execute(
            select(UploadIdempotencyKey)
            .where(
                UploadIdempotencyKey.workspace_id == workspace_id,
                UploadIdempotencyKey.user_id == user_id,
                UploadIdempotencyKey.idempotency_key == idempotency_key,
            )
            .with_for_update()
        )
        return result.scalar_one_or_none()

    async def get_by_id_for_update(
        self,
        session: AsyncSession,
        *,
        reservation_id: UUID,
        workspace_id: UUID,
    ) -> UploadIdempotencyKey | None:
        result = await session.execute(
            select(UploadIdempotencyKey)
            .where(
                UploadIdempotencyKey.id == reservation_id,
                UploadIdempotencyKey.workspace_id == workspace_id,
            )
            .with_for_update()
        )
        return result.scalar_one_or_none()

    async def record_pending_object_key(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        pending_object_key: str,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey:
        record.pending_object_key = pending_object_key
        record.updated_at = now
        record.expires_at = expires_at
        await session.flush()
        return record

    async def record_stage2_metadata(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        request_fingerprint: str,
        expected_sha256: str,
        expected_size_bytes: int,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey:
        record.request_fingerprint = request_fingerprint
        record.expected_sha256 = expected_sha256
        record.expected_size_bytes = expected_size_bytes
        record.updated_at = now
        record.expires_at = expires_at
        await session.flush()
        return record

    async def mark_completed(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        dataset_id: UUID,
        version_id: UUID,
        response_payload: dict[str, Any],
        request_fingerprint: str | None = None,
        now: datetime,
    ) -> UploadIdempotencyKey:
        record.status = "completed"
        record.response_dataset_id = dataset_id
        record.response_version_id = version_id
        record.response_payload = response_payload
        if request_fingerprint is not None:
            record.request_fingerprint = request_fingerprint
        # DatasetVersion.raw_storage_key now permanently owns the object reference.
        # Clearing pending_object_key atomically in the registration/completion TX
        # keeps unresolved recovery rows strictly distinct from completed uploads.
        record.pending_object_key = None
        record.last_error_code = None
        record.updated_at = now
        await session.flush()
        return record

    async def reset_for_retry(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        operation_type: str,
        target_dataset_id: UUID | None,
        pre_stream_fingerprint: str,
        reservation_token: UUID,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey:
        record.operation_type = operation_type
        record.target_dataset_id = target_dataset_id
        record.pre_stream_fingerprint = pre_stream_fingerprint
        record.request_fingerprint = None
        record.reservation_token = reservation_token
        record.pending_object_key = None
        record.expected_sha256 = None
        record.expected_size_bytes = None
        record.last_error_code = None
        record.status = "in_progress"
        record.response_dataset_id = None
        record.response_version_id = None
        record.response_payload = None
        record.updated_at = now
        record.expires_at = expires_at
        await session.flush()
        return record

    async def mark_failed(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        error_code: str,
        clear_pending_object_key: bool,
        now: datetime,
    ) -> UploadIdempotencyKey:
        record.status = "failed"
        record.last_error_code = error_code[:64]
        if clear_pending_object_key:
            record.pending_object_key = None
        record.updated_at = now
        await session.flush()
        return record

    async def mark_reconciliation_required(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        error_code: str,
        now: datetime,
    ) -> UploadIdempotencyKey:
        record.status = "reconciliation_required"
        record.last_error_code = error_code[:64]
        record.updated_at = now
        await session.flush()
        return record
