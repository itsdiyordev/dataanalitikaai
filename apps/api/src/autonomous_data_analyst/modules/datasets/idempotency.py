"""Durable PostgreSQL idempotency model and repository for Dataset Uploads (TASK 2.2)."""

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    select,
)
from sqlalchemy import text as sa_text
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from autonomous_data_analyst.infrastructure.database.base import Base, CreatedAtUTC, UpdatedAtUTC


class UploadIdempotencyKey(Base):
    """Tracks durable idempotent upload reservations scoped by workspace and user."""

    __tablename__ = "upload_idempotency_keys"
    __table_args__ = (
        UniqueConstraint(
            "workspace_id",
            "user_id",
            "idempotency_key",
            name="uq_upload_idempotency_scope_key",
        ),
        CheckConstraint("length(btrim(idempotency_key)) >= 8", name="key_min_len"),
        CheckConstraint(
            "operation_type IN ('create_dataset', 'create_version')",
            name="operation_allowlist",
        ),
        CheckConstraint(
            "length(request_fingerprint) = 64 AND request_fingerprint ~ '^[0-9a-f]{64}$'",
            name="fingerprint_hex64",
        ),
        CheckConstraint(
            "status IN ('in_progress', 'completed', 'failed')",
            name="status_allowlist",
        ),
        CheckConstraint(
            "response_payload IS NULL OR jsonb_typeof(response_payload) = 'object'",
            name="response_payload_object",
        ),
        Index("ix_upload_idempotency_status_expires", "status", "expires_at"),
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
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    operation_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_dataset_id: Mapped[UUID | None] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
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

    async def try_reserve(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
        idempotency_key: str,
        operation_type: str,
        target_dataset_id: UUID | None,
        request_fingerprint: str,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey | None:
        """Atomically insert a new ``in_progress`` reservation; return ``None`` on conflict."""
        stmt = (
            insert(UploadIdempotencyKey)
            .values(
                id=uuid4(),
                workspace_id=workspace_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
                operation_type=operation_type,
                target_dataset_id=target_dataset_id,
                request_fingerprint=request_fingerprint,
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

    async def mark_completed(
        self,
        session: AsyncSession,
        record: UploadIdempotencyKey,
        *,
        dataset_id: UUID,
        version_id: UUID,
        response_payload: dict[str, Any],
        now: datetime,
    ) -> UploadIdempotencyKey:
        record.status = "completed"
        record.response_dataset_id = dataset_id
        record.response_version_id = version_id
        record.response_payload = response_payload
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
        request_fingerprint: str,
        now: datetime,
        expires_at: datetime,
    ) -> UploadIdempotencyKey:
        record.operation_type = operation_type
        record.target_dataset_id = target_dataset_id
        record.request_fingerprint = request_fingerprint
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
        now: datetime,
    ) -> UploadIdempotencyKey:
        record.status = "failed"
        record.updated_at = now
        await session.flush()
        return record
