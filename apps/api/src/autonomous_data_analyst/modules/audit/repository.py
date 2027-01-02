"""Append-only async PostgreSQL repository for AuditEvent (MOD-28).

Transaction rule: repository methods NEVER commit or roll back caller-owned sessions.
"""

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.modules.audit.hashing import derive_advisory_lock_key
from autonomous_data_analyst.modules.audit.models import AuditEvent


class AuditRepository:
    """Data-access layer for transaction-scoped hash-chain locking and append."""

    async def acquire_chain_lock(
        self,
        session: AsyncSession,
        *,
        chain_scope_key: str,
    ) -> None:
        """Serialize chain appends within ``chain_scope_key`` for the current transaction."""
        lock_key = derive_advisory_lock_key(chain_scope_key)
        await session.execute(
            text("SELECT pg_advisory_xact_lock(:lock_key)"),
            {"lock_key": lock_key},
        )

    async def get_latest_chain_head(
        self,
        session: AsyncSession,
        *,
        chain_scope_key: str,
    ) -> tuple[int, str] | None:
        """Return ``(chain_position, entry_hash)`` for the newest event in ``chain_scope_key``."""
        result = await session.execute(
            select(AuditEvent.chain_position, AuditEvent.entry_hash)
            .where(AuditEvent.chain_scope_key == chain_scope_key)
            .order_by(AuditEvent.chain_position.desc())
            .limit(1)
        )
        row = result.one_or_none()
        if row is None:
            return None
        return int(row[0]), str(row[1])

    async def insert_event(
        self,
        session: AsyncSession,
        event: AuditEvent,
    ) -> AuditEvent:
        """Append one immutable audit event and flush without committing."""
        session.add(event)
        await session.flush()
        return event
