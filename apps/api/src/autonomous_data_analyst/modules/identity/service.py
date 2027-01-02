"""Application service for Identity & Authentication (BCM-01, TASK 1.8).

Transaction semantics:
- AuthService explicitly commits security-critical state changes (registration,
  login session creation, atomic refresh rotation, replay-driven family revocation,
  and logout revocation) so that revocation is NEVER lost when raising an HTTP 401.
- Never logs passwords, hashes, raw tokens, CSRF values, cookies, or signing keys.
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.modules.audit.ports import AuditRecorder
from autonomous_data_analyst.modules.audit.schemas import (
    AuditAction,
    AuditEventInput,
    AuditStatus,
)
from autonomous_data_analyst.modules.identity.csrf import verify_csrf_server_binding
from autonomous_data_analyst.modules.identity.errors import (
    AccountDisabledError,
    AuthRateLimitedError,
    EmailAlreadyExistsError,
    InvalidCredentialsError,
    InvalidTokenError,
    RefreshTokenInvalidError,
    RefreshTokenReplayError,
)
from autonomous_data_analyst.modules.identity.models import User
from autonomous_data_analyst.modules.identity.ports import (
    AccessTokenService,
    AuthenticatedUser,
    PasswordHasher,
    PersonalWorkspaceProvisioner,
    RateLimiter,
)
from autonomous_data_analyst.modules.identity.repository import (
    RefreshTokenRepository,
    UserRepository,
)
from autonomous_data_analyst.modules.identity.tokens import (
    generate_opaque_token,
    hash_token_sha256,
    normalize_email,
)

logger = logging.getLogger("autonomous_data_analyst.auth")


@dataclass(frozen=True, slots=True)
class IssuedSession:
    """Result of login or refresh rotation."""

    user: User
    access_token: str
    access_expires_in: int
    refresh_token: str
    csrf_token: str
    refresh_max_age_seconds: int


class AuthService:
    """Orchestrates registration, login, atomic refresh rotation, replay detection, and logout."""

    def __init__(
        self,
        *,
        settings: Settings,
        user_repo: UserRepository,
        refresh_repo: RefreshTokenRepository,
        password_hasher: PasswordHasher,
        token_service: AccessTokenService,
        rate_limiter: RateLimiter,
        workspace_provisioner: PersonalWorkspaceProvisioner,
        audit_recorder: AuditRecorder,
    ) -> None:
        self._settings = settings
        self._users = user_repo
        self._refresh_tokens = refresh_repo
        self._hasher = password_hasher
        self._tokens = token_service
        self._rate_limiter = rate_limiter
        self._workspace_provisioner = workspace_provisioner
        self._audit = audit_recorder

    async def _enforce_rate_limit(
        self,
        session: AsyncSession,
        *,
        bucket: str,
        identifier: str,
        limit: int,
    ) -> None:
        allowed = await self._rate_limiter.check_and_increment(
            bucket=bucket,
            identifier=identifier,
            limit=limit,
            window_seconds=self._settings.auth_rate_limit_window_seconds,
        )
        if not allowed:
            await self._audit.record_event(
                session,
                AuditEventInput(
                    action_type=AuditAction.AUTH_RATE_LIMIT_EXCEEDED.value,
                    resource_type="rate_limit",
                    resource_id=bucket,
                    status=AuditStatus.BLOCKED,
                    actor_user_id=None,
                    workspace_id=None,
                    metadata={"bucket": bucket},
                ),
            )
            await session.commit()
            logger.warning(
                "Authentication rate limit exceeded",
                extra={"event": "auth_rate_limited", "bucket": bucket},
            )
            raise AuthRateLimitedError()

    async def _record_login_failure(
        self,
        session: AsyncSession,
        *,
        actor_user_id: UUID | None,
        reason: str,
    ) -> None:
        """Persist failed-login audit record before raising an auth exception."""
        await self._audit.record_event(
            session,
            AuditEventInput(
                action_type=AuditAction.AUTH_LOGIN_FAILED.value,
                resource_type="auth_attempt",
                resource_id=None,
                status=AuditStatus.FAILED,
                actor_user_id=actor_user_id,
                workspace_id=None,
                metadata={"reason": reason},
            ),
        )
        await session.commit()

    async def register(
        self,
        session: AsyncSession,
        *,
        raw_email: str,
        raw_password: str,
        locale: str,
        client_ip: str,
    ) -> User:
        """Register a new local user with Argon2id hashing and DB-enforced uniqueness."""
        await self._enforce_rate_limit(
            session,
            bucket="auth:register:ip",
            identifier=client_ip,
            limit=self._settings.auth_register_rate_limit_per_ip,
        )
        email_normalized = normalize_email(raw_email)
        password_hash = await self._hasher.hash_password(raw_password)
        now = datetime.now(UTC)

        try:
            user = await self._users.create_local_user(
                session,
                email_normalized=email_normalized,
                password_hash=password_hash,
                locale=locale,
                now=now,
            )
            # Atomic FR-086 + FR-083 provisioning: User + Personal Workspace +
            # Owner Membership + Audit Event commit together in one transaction.
            await self._workspace_provisioner.provision_personal_workspace(
                session,
                user_id=user.id,
                locale=locale,
                now=now,
            )
            await self._audit.record_event(
                session,
                AuditEventInput(
                    action_type=AuditAction.AUTH_REGISTRATION_SUCCEEDED.value,
                    resource_type="user",
                    resource_id=str(user.id),
                    status=AuditStatus.ALLOWED,
                    actor_user_id=user.id,
                    workspace_id=None,
                    metadata={"auth_provider": "local", "locale": locale},
                ),
                now=now,
            )
            await session.commit()
        except EmailAlreadyExistsError:
            await session.rollback()
            logger.info(
                "Registration rejected due to existing email",
                extra={"event": "auth_register_duplicate"},
            )
            raise
        except Exception:
            await session.rollback()
            logger.error(
                "Registration rolled back due to provisioning failure",
                extra={"event": "auth_register_rolled_back"},
            )
            raise

        logger.info(
            "User registered",
            extra={"event": "auth_register_succeeded", "user_id": str(user.id)},
        )
        return user

    async def login(
        self,
        session: AsyncSession,
        *,
        raw_email: str,
        raw_password: str,
        client_ip: str,
    ) -> IssuedSession:
        """Authenticate local credentials, establish refresh-token family, and issue JWT."""
        await self._enforce_rate_limit(
            session,
            bucket="auth:login:ip",
            identifier=client_ip,
            limit=self._settings.auth_login_rate_limit_per_ip,
        )
        try:
            email_normalized = normalize_email(raw_email)
        except ValueError:
            await self._hasher.verify_dummy(raw_password)
            await self._record_login_failure(
                session, actor_user_id=None, reason="invalid_credentials"
            )
            logger.info(
                "Authentication failed",
                extra={"event": "auth_login_failed", "reason": "invalid_credentials"},
            )
            raise InvalidCredentialsError() from None

        await self._enforce_rate_limit(
            session,
            bucket="auth:login:account",
            identifier=email_normalized,
            limit=self._settings.auth_login_rate_limit_per_account,
        )

        user = await self._users.get_by_email_normalized(session, email_normalized)
        if user is None or user.auth_provider != "local" or user.password_hash is None:
            await self._hasher.verify_dummy(raw_password)
            await self._record_login_failure(
                session, actor_user_id=None, reason="invalid_credentials"
            )
            logger.info(
                "Authentication failed",
                extra={"event": "auth_login_failed", "reason": "invalid_credentials"},
            )
            raise InvalidCredentialsError()

        password_ok = await self._hasher.verify_password(user.password_hash, raw_password)
        if not password_ok:
            await self._record_login_failure(
                session, actor_user_id=user.id, reason="invalid_credentials"
            )
            logger.info(
                "Authentication failed",
                extra={
                    "event": "auth_login_failed",
                    "user_id": str(user.id),
                    "reason": "invalid_credentials",
                },
            )
            raise InvalidCredentialsError()

        if not user.is_active:
            await self._record_login_failure(
                session, actor_user_id=user.id, reason="account_disabled"
            )
            logger.warning(
                "Disabled account login rejected",
                extra={"event": "auth_disabled_account_rejected", "user_id": str(user.id)},
            )
            raise AccountDisabledError()

        now = datetime.now(UTC)
        if self._hasher.needs_rehash(user.password_hash):
            upgraded_hash = await self._hasher.hash_password(raw_password)
            await self._users.update_password_hash(
                session, user=user, new_password_hash=upgraded_hash
            )

        family_id = uuid4()
        family_expires_at = now + timedelta(
            seconds=self._settings.refresh_token_absolute_ttl_seconds
        )
        refresh_expires_at = min(
            now + timedelta(seconds=self._settings.refresh_token_idle_ttl_seconds),
            family_expires_at,
        )
        raw_refresh = generate_opaque_token(32)
        raw_csrf = generate_opaque_token(32)

        await self._refresh_tokens.create_family(
            session,
            family_id=family_id,
            user_id=user.id,
            created_at=now,
            expires_at=family_expires_at,
        )
        await self._refresh_tokens.insert_token(
            session,
            user_id=user.id,
            family_id=family_id,
            token_hash=hash_token_sha256(raw_refresh),
            csrf_token_hash=hash_token_sha256(raw_csrf),
            issued_at=now,
            expires_at=refresh_expires_at,
            family_expires_at=family_expires_at,
        )
        access_token, _ = self._tokens.issue_access_token(
            user_id=user.id, auth_provider=user.auth_provider, now=now
        )
        await self._audit.record_event(
            session,
            AuditEventInput(
                action_type=AuditAction.AUTH_LOGIN_SUCCEEDED.value,
                resource_type="session_family",
                resource_id=str(family_id),
                status=AuditStatus.ALLOWED,
                actor_user_id=user.id,
                workspace_id=None,
                metadata={"auth_provider": user.auth_provider},
            ),
            now=now,
        )
        await session.commit()

        logger.info(
            "User authenticated",
            extra={
                "event": "auth_login_succeeded",
                "user_id": str(user.id),
                "family_id": str(family_id),
            },
        )
        return IssuedSession(
            user=user,
            access_token=access_token,
            access_expires_in=self._settings.jwt_access_ttl_seconds,
            refresh_token=raw_refresh,
            csrf_token=raw_csrf,
            refresh_max_age_seconds=int((refresh_expires_at - now).total_seconds()),
        )

    async def refresh(
        self,
        session: AsyncSession,
        *,
        raw_refresh_token: str | None,
        presented_csrf_token: str,
    ) -> IssuedSession:
        """Atomically rotate a refresh token under strict family-level serialization.

        Lock order (deadlock-free):
            1. Unlocked lookup of ``family_id`` by ``token_hash``.
            2. ``SELECT ... FROM refresh_token_families WHERE id = :fid FOR UPDATE``.
            3. ``SELECT ... FROM refresh_tokens WHERE token_hash = :hash FOR UPDATE``.
        """
        if not raw_refresh_token:
            raise RefreshTokenInvalidError()

        token_digest = hash_token_sha256(raw_refresh_token)
        family_id = await self._refresh_tokens.get_family_id_by_hash(session, token_digest)
        if family_id is None:
            logger.info(
                "Refresh rejected (unknown token)",
                extra={"event": "auth_refresh_failed", "reason": "unknown_token"},
            )
            raise RefreshTokenInvalidError()

        # Acquire family lock FIRST so concurrent replay / rotation / logout strictly serialize.
        family = await self._refresh_tokens.lock_family_for_update(session, family_id)
        if family is None:
            raise RefreshTokenInvalidError()

        now = datetime.now(UTC)
        token_row = await self._refresh_tokens.get_by_hash_for_update(session, token_digest)
        if token_row is None:
            raise RefreshTokenInvalidError()

        # Check authoritative family revocation AND token consumed/revoked state.
        if (
            family.revoked_at is not None
            or token_row.consumed_at is not None
            or token_row.revoked_at is not None
        ):
            revoked_count = await self._refresh_tokens.revoke_family(
                session,
                family=family,
                revoked_at=now,
                reason="replay_detected",
            )
            await self._audit.record_event(
                session,
                AuditEventInput(
                    action_type=AuditAction.AUTH_REFRESH_REPLAY_DETECTED.value,
                    resource_type="session_family",
                    resource_id=str(family.id),
                    status=AuditStatus.BLOCKED,
                    actor_user_id=token_row.user_id,
                    workspace_id=None,
                    metadata={"revoked_count": revoked_count},
                ),
                now=now,
            )
            await session.commit()
            logger.warning(
                "Refresh token replay detected; family revoked",
                extra={
                    "event": "auth_refresh_replay_detected",
                    "user_id": str(token_row.user_id),
                    "family_id": str(family.id),
                    "revoked_count": revoked_count,
                },
            )
            raise RefreshTokenReplayError()

        if (
            family.expires_at <= now
            or token_row.expires_at <= now
            or token_row.family_expires_at <= now
        ):
            await self._refresh_tokens.revoke_family(
                session,
                family=family,
                revoked_at=now,
                reason="expired",
            )
            await session.commit()
            logger.info(
                "Refresh rejected (expired)",
                extra={
                    "event": "auth_refresh_failed",
                    "user_id": str(token_row.user_id),
                    "family_id": str(family.id),
                    "reason": "expired",
                },
            )
            raise RefreshTokenInvalidError()

        verify_csrf_server_binding(
            presented_csrf_token=presented_csrf_token,
            stored_csrf_hash=token_row.csrf_token_hash,
        )

        user = await self._users.get_by_id(session, token_row.user_id)
        if user is None or not user.is_active:
            await self._refresh_tokens.revoke_family(
                session,
                family=family,
                revoked_at=now,
                reason="user_disabled",
            )
            await session.commit()
            logger.warning(
                "Refresh rejected for disabled or missing user",
                extra={
                    "event": "auth_disabled_account_rejected",
                    "user_id": str(token_row.user_id),
                    "family_id": str(family.id),
                },
            )
            raise RefreshTokenInvalidError()

        # Rotate atomically within the locked family transaction, capped by absolute expiry.
        new_refresh = generate_opaque_token(32)
        new_csrf = generate_opaque_token(32)
        new_expires_at = min(
            now + timedelta(seconds=self._settings.refresh_token_idle_ttl_seconds),
            family.expires_at,
        )
        new_row = await self._refresh_tokens.insert_token(
            session,
            user_id=user.id,
            family_id=family.id,
            token_hash=hash_token_sha256(new_refresh),
            csrf_token_hash=hash_token_sha256(new_csrf),
            issued_at=now,
            expires_at=new_expires_at,
            family_expires_at=family.expires_at,
        )
        token_row.consumed_at = now
        token_row.replaced_by_id = new_row.id

        access_token, _ = self._tokens.issue_access_token(
            user_id=user.id, auth_provider=user.auth_provider, now=now
        )
        await self._audit.record_event(
            session,
            AuditEventInput(
                action_type=AuditAction.AUTH_REFRESH_SUCCEEDED.value,
                resource_type="session_family",
                resource_id=str(family.id),
                status=AuditStatus.ALLOWED,
                actor_user_id=user.id,
                workspace_id=None,
                metadata={"auth_provider": user.auth_provider},
            ),
            now=now,
        )
        await session.commit()

        logger.info(
            "Refresh token rotated",
            extra={
                "event": "auth_refresh_succeeded",
                "user_id": str(user.id),
                "family_id": str(family.id),
            },
        )
        return IssuedSession(
            user=user,
            access_token=access_token,
            access_expires_in=self._settings.jwt_access_ttl_seconds,
            refresh_token=new_refresh,
            csrf_token=new_csrf,
            refresh_max_age_seconds=int((new_expires_at - now).total_seconds()),
        )

    async def logout(
        self,
        session: AsyncSession,
        *,
        raw_refresh_token: str | None,
        presented_csrf_token: str | None,
    ) -> bool:
        """Idempotently revoke the refresh-token family under the same family-level lock."""
        if not raw_refresh_token:
            return False

        token_digest = hash_token_sha256(raw_refresh_token)
        family_id = await self._refresh_tokens.get_family_id_by_hash(session, token_digest)
        if family_id is None:
            return False

        family = await self._refresh_tokens.lock_family_for_update(session, family_id)
        if family is None:
            return False

        token_row = await self._refresh_tokens.get_by_hash_for_update(session, token_digest)
        if token_row is None:
            return False

        if presented_csrf_token is not None and token_row.csrf_token_hash is not None:
            verify_csrf_server_binding(
                presented_csrf_token=presented_csrf_token,
                stored_csrf_hash=token_row.csrf_token_hash,
            )

        now = datetime.now(UTC)
        revoked_count = await self._refresh_tokens.revoke_family(
            session,
            family=family,
            revoked_at=now,
            reason="logout",
        )
        if revoked_count > 0:
            await self._audit.record_event(
                session,
                AuditEventInput(
                    action_type=AuditAction.AUTH_LOGOUT_SUCCEEDED.value,
                    resource_type="session_family",
                    resource_id=str(family.id),
                    status=AuditStatus.ALLOWED,
                    actor_user_id=token_row.user_id,
                    workspace_id=None,
                    metadata={"revoked_count": revoked_count},
                ),
                now=now,
            )
        await session.commit()
        logger.info(
            "Session family revoked on logout",
            extra={
                "event": "auth_session_revoked",
                "user_id": str(token_row.user_id),
                "family_id": str(family.id),
                "revoked_count": revoked_count,
            },
        )
        return revoked_count > 0

    async def resolve_current_user(
        self,
        session: AsyncSession,
        *,
        bearer_token: str,
    ) -> AuthenticatedUser:
        """Verify bearer access JWT and resolve an active user context."""
        claims = self._tokens.verify_access_token(bearer_token)
        user = await self._users.get_by_id(session, claims.subject)
        if user is None:
            logger.info(
                "Bearer token rejected (user not found)",
                extra={"event": "auth_token_user_missing", "user_id": str(claims.subject)},
            )
            raise InvalidTokenError()
        if not user.is_active:
            logger.warning(
                "Bearer token rejected (user disabled)",
                extra={"event": "auth_disabled_account_rejected", "user_id": str(user.id)},
            )
            raise InvalidTokenError()
        return AuthenticatedUser(
            id=user.id,
            email=user.email_normalized,
            locale=user.locale,
            auth_provider=user.auth_provider,
            is_active=user.is_active,
            token_jti=claims.jti,
        )

    async def get_public_user(self, session: AsyncSession, *, user_id: UUID) -> User:
        user = await self._users.get_by_id(session, user_id)
        if user is None or not user.is_active:
            raise InvalidTokenError()
        return user
