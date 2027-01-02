"""Async PostgreSQL repositories for Users and serialized RefreshToken families.

Lock acquisition order invariant (deadlock-free):
    1. Read-only lookup of ``refresh_tokens.family_id`` by ``token_hash`` (no lock).
    2. Lock ``refresh_token_families`` row FIRST (``SELECT ... FOR UPDATE``).
    3. Only AFTER holding the family lock, lock/read ``refresh_tokens`` rows.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.modules.identity.errors import EmailAlreadyExistsError
from autonomous_data_analyst.modules.identity.models import (
    RefreshToken,
    RefreshTokenFamily,
    User,
)


class UserRepository:
    """Data-access layer for ``users``; never commits caller-owned transactions."""

    async def get_by_id(self, session: AsyncSession, user_id: UUID) -> User | None:
        result = await session.execute(select(User).where(User.id == user_id))
        return result.scalar_one_or_none()

    async def get_by_email_normalized(
        self, session: AsyncSession, email_normalized: str
    ) -> User | None:
        result = await session.execute(
            select(User).where(User.email_normalized == email_normalized)
        )
        return result.scalar_one_or_none()

    async def create_local_user(
        self,
        session: AsyncSession,
        *,
        email_normalized: str,
        password_hash: str,
        locale: str,
        now: datetime,
    ) -> User:
        user = User(
            email_normalized=email_normalized,
            password_hash=password_hash,
            auth_provider="local",
            external_subject_id=None,
            is_active=True,
            locale=locale,
            password_changed_at=now,
        )
        session.add(user)
        try:
            await session.flush()
        except IntegrityError as exc:
            raise EmailAlreadyExistsError() from exc
        await session.refresh(user)
        return user

    async def update_password_hash(
        self,
        session: AsyncSession,
        *,
        user: User,
        new_password_hash: str,
    ) -> None:
        user.password_hash = new_password_hash
        await session.flush()


class RefreshTokenRepository:
    """Data-access layer for ``refresh_token_families`` and ``refresh_tokens``."""

    async def create_family(
        self,
        session: AsyncSession,
        *,
        family_id: UUID,
        user_id: UUID,
        created_at: datetime,
        expires_at: datetime,
    ) -> RefreshTokenFamily:
        family = RefreshTokenFamily(
            id=family_id,
            user_id=user_id,
            created_at=created_at,
            expires_at=expires_at,
        )
        session.add(family)
        await session.flush()
        return family

    async def insert_token(
        self,
        session: AsyncSession,
        *,
        user_id: UUID,
        family_id: UUID,
        token_hash: str,
        csrf_token_hash: str | None,
        issued_at: datetime,
        expires_at: datetime,
        family_expires_at: datetime,
    ) -> RefreshToken:
        record = RefreshToken(
            user_id=user_id,
            family_id=family_id,
            token_hash=token_hash,
            csrf_token_hash=csrf_token_hash,
            issued_at=issued_at,
            expires_at=expires_at,
            family_expires_at=family_expires_at,
        )
        session.add(record)
        await session.flush()
        return record

    async def get_family_id_by_hash(self, session: AsyncSession, token_hash: str) -> UUID | None:
        """Unlocked lookup of the immutable ``family_id`` for a token digest."""
        result = await session.execute(
            select(RefreshToken.family_id).where(RefreshToken.token_hash == token_hash)
        )
        return result.scalar_one_or_none()

    async def lock_family_for_update(
        self, session: AsyncSession, family_id: UUID
    ) -> RefreshTokenFamily | None:
        """Serialize ALL mutations for a session family on its stable parent row."""
        result = await session.execute(
            select(RefreshTokenFamily).where(RefreshTokenFamily.id == family_id).with_for_update()
        )
        return result.scalar_one_or_none()

    async def get_by_hash_for_update(
        self, session: AsyncSession, token_hash: str
    ) -> RefreshToken | None:
        """Lock a specific token row (must be called AFTER ``lock_family_for_update``)."""
        result = await session.execute(
            select(RefreshToken).where(RefreshToken.token_hash == token_hash).with_for_update()
        )
        return result.scalar_one_or_none()

    async def revoke_family(
        self,
        session: AsyncSession,
        *,
        family: RefreshTokenFamily,
        revoked_at: datetime,
        reason: str,
    ) -> int:
        """Mark the family row AND every non-revoked token in the family as revoked.

        Caller MUST hold the ``FOR UPDATE`` lock on ``family``.
        """
        if family.revoked_at is None:
            family.revoked_at = revoked_at
            family.revocation_reason = reason
        result = await session.execute(
            update(RefreshToken)
            .where(
                RefreshToken.family_id == family.id,
                RefreshToken.revoked_at.is_(None),
            )
            .values(revoked_at=revoked_at, revocation_reason=reason)
        )
        await session.flush()
        return int(getattr(result, "rowcount", 0) or 0)
