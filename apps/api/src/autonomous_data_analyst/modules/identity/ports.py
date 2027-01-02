"""Ports (Protocols) enabling future OIDC providers without changing routes (ADR-002)."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID


@dataclass(frozen=True, slots=True)
class AccessTokenClaims:
    """Verified claims extracted from an access token."""

    subject: UUID
    jti: str
    issuer: str
    audience: str
    issued_at: datetime
    expires_at: datetime
    token_type: str
    auth_provider: str = "local"


@dataclass(frozen=True, slots=True)
class AuthenticatedUser:
    """Typed current-user context returned by the reusable auth dependency.

    Strictly separate from future WorkspaceContext / RBAC authorization (TASK 1.9).
    """

    id: UUID
    email: str
    locale: str
    auth_provider: str
    is_active: bool
    token_jti: str


class PasswordHasher(Protocol):
    """Abstract password hashing contract (default: Argon2id)."""

    def validate_password(self, password: str) -> str:
        """Validate policy and normalize password; raise PasswordPolicyError on violation."""
        ...

    async def hash_password(self, password: str) -> str:
        """Hash a validated password asynchronously without blocking the event loop."""
        ...

    async def verify_password(self, password_hash: str, password: str) -> bool:
        """Verify a candidate password against an encoded hash asynchronously."""
        ...

    async def verify_dummy(self, password: str) -> None:
        """Perform equivalent work for unknown accounts to reduce timing side channels."""
        ...

    def needs_rehash(self, password_hash: str) -> bool:
        """Return True if stored hash parameters should be upgraded."""
        ...


class AccessTokenService(Protocol):
    """Abstract access-token issuance and verification contract (OIDC-ready)."""

    def issue_access_token(
        self,
        *,
        user_id: UUID,
        auth_provider: str = "local",
        now: datetime | None = None,
    ) -> tuple[str, AccessTokenClaims]:
        """Issue a signed short-lived access token and return ``(token, claims)``."""
        ...

    def verify_access_token(
        self,
        token: str,
        *,
        now: datetime | None = None,
    ) -> AccessTokenClaims:
        """Strictly verify signature, algorithm, claims, expiry, and token type."""
        ...


class AuthProvider(Protocol):
    """OIDC-ready boundary decoupling route dependencies from local credentials."""

    provider_name: str

    def verify_bearer_token(self, token: str) -> AccessTokenClaims:
        """Verify an incoming bearer access token for this provider."""
        ...


class RateLimiter(Protocol):
    """Abstract rate limiter guarding authentication endpoints."""

    async def check_and_increment(
        self,
        *,
        bucket: str,
        identifier: str,
        limit: int,
        window_seconds: int,
    ) -> bool:
        """Atomically record one hit; return True if allowed, False if limit exceeded."""
        ...


class PersonalWorkspaceProvisioner(Protocol):
    """Narrow port provisioning a personal workspace inside registration's transaction (FR-086).

    Decouples ``modules/identity`` from concrete ``modules/workspaces`` repositories.
    Implementations MUST NOT commit or roll back the caller-owned session.
    """

    async def provision_personal_workspace(
        self,
        session: Any,
        *,
        user_id: UUID,
        locale: str,
        now: datetime,
    ) -> None:
        """Create the personal workspace and owner membership using ``session``."""
        ...
