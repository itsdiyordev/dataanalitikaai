"""JWT access-token service, refresh-token primitives, and email normalization."""

import hashlib
import secrets
import unicodedata
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import jwt
from email_validator import EmailNotValidError, validate_email

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.modules.identity.errors import (
    AuthNotConfiguredError,
    InvalidTokenError,
    TokenExpiredError,
)
from autonomous_data_analyst.modules.identity.ports import AccessTokenClaims

ACCESS_TOKEN_TYPE = "access"
_REQUIRED_CLAIMS: tuple[str, ...] = ("exp", "iat", "iss", "aud", "sub", "jti", "typ")


def normalize_email(raw_email: str) -> str:
    """Validate and normalize email consistently for lookup and DB uniqueness.

    Policy:
    - Reject leading/trailing control characters and invalid syntax via ``email-validator``.
    - Apply NFC Unicode normalization and ASCII-safe lowercasing.
    - Never performs provider-specific dot/plus stripping (preserves user intent).
    """
    stripped = unicodedata.normalize("NFC", raw_email.strip())
    if not stripped or len(stripped) > 320:
        raise ValueError("Invalid email address.")
    try:
        validated = validate_email(stripped, check_deliverability=False)
    except EmailNotValidError as exc:
        raise ValueError("Invalid email address.") from exc
    return unicodedata.normalize("NFC", validated.normalized).lower()


def generate_opaque_token(nbytes: int = 32) -> str:
    """Generate a high-entropy URL-safe CSPRNG token (default: 256 bits)."""
    if nbytes < 32:
        raise ValueError("Opaque tokens must have at least 32 bytes of entropy.")
    return secrets.token_urlsafe(nbytes)


def hash_token_sha256(raw_token: str) -> str:
    """Return lowercase hex SHA-256 digest of a high-entropy opaque token."""
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


class JWTService:
    """Strict HS256/384/512 JWT issuer and verifier with explicit claim validation."""

    def __init__(
        self,
        *,
        signing_key: str,
        algorithm: str,
        issuer: str,
        audience: str,
        access_ttl_seconds: int,
    ) -> None:
        if len(signing_key.encode("utf-8")) < 32:
            raise AuthNotConfiguredError("JWT signing key is too short.")
        if algorithm not in {"HS256", "HS384", "HS512"}:
            raise AuthNotConfiguredError("Unsupported JWT signing algorithm.")
        self._signing_key = signing_key
        self._algorithm = algorithm
        self._allowed_algorithms = [algorithm]
        self._issuer = issuer
        self._audience = audience
        self._access_ttl_seconds = access_ttl_seconds

    @classmethod
    def from_settings(cls, settings: Settings) -> "JWTService":
        """Construct JWTService from validated settings; fail closed when unconfigured."""
        if settings.jwt_signing_key is None:
            raise AuthNotConfiguredError("JWT_SIGNING_KEY is not configured.")
        return cls(
            signing_key=settings.jwt_signing_key.get_secret_value(),
            algorithm=settings.jwt_algorithm,
            issuer=settings.jwt_issuer,
            audience=settings.jwt_audience,
            access_ttl_seconds=settings.jwt_access_ttl_seconds,
        )

    def issue_access_token(
        self,
        *,
        user_id: UUID,
        auth_provider: str = "local",
        now: datetime | None = None,
    ) -> tuple[str, AccessTokenClaims]:
        """Issue a signed short-lived access JWT with explicit purpose and unique JTI."""
        issued_at = (now or datetime.now(UTC)).astimezone(UTC)
        expires_at = issued_at + timedelta(seconds=self._access_ttl_seconds)
        jti = uuid4().hex
        payload: dict[str, Any] = {
            "iss": self._issuer,
            "aud": self._audience,
            "sub": str(user_id),
            "jti": jti,
            "typ": ACCESS_TOKEN_TYPE,
            "prv": auth_provider,
            "iat": int(issued_at.timestamp()),
            "exp": int(expires_at.timestamp()),
        }
        encoded = jwt.encode(payload, self._signing_key, algorithm=self._algorithm)
        claims = AccessTokenClaims(
            subject=user_id,
            jti=jti,
            issuer=self._issuer,
            audience=self._audience,
            issued_at=issued_at,
            expires_at=expires_at,
            token_type=ACCESS_TOKEN_TYPE,
            auth_provider=auth_provider,
        )
        return encoded, claims

    def verify_access_token(
        self,
        token: str,
        *,
        now: datetime | None = None,
    ) -> AccessTokenClaims:
        """Strictly validate algorithm, signature, issuer, audience, expiry, and claims."""
        if not token or not isinstance(token, str):
            raise InvalidTokenError()
        try:
            header = jwt.get_unverified_header(token)
        except jwt.PyJWTError as exc:
            raise InvalidTokenError() from exc
        if header.get("alg") != self._algorithm:
            raise InvalidTokenError()

        try:
            decoded: dict[str, Any] = jwt.decode(
                token,
                self._signing_key,
                algorithms=self._allowed_algorithms,
                issuer=self._issuer,
                audience=self._audience,
                options={"require": list(_REQUIRED_CLAIMS)},
            )
        except jwt.ExpiredSignatureError as exc:
            raise TokenExpiredError() from exc
        except jwt.PyJWTError as exc:
            raise InvalidTokenError() from exc

        if decoded.get("typ") != ACCESS_TOKEN_TYPE:
            raise InvalidTokenError()

        raw_sub = decoded.get("sub")
        raw_jti = decoded.get("jti")
        raw_iat = decoded.get("iat")
        raw_exp = decoded.get("exp")
        if (
            not isinstance(raw_sub, str)
            or not isinstance(raw_jti, str)
            or not raw_jti.strip()
            or not isinstance(raw_iat, (int, float))
            or not isinstance(raw_exp, (int, float))
        ):
            raise InvalidTokenError()

        try:
            subject = UUID(raw_sub)
        except ValueError as exc:
            raise InvalidTokenError() from exc

        issued_at = datetime.fromtimestamp(float(raw_iat), tz=UTC)
        expires_at = datetime.fromtimestamp(float(raw_exp), tz=UTC)
        ref_now = (now or datetime.now(UTC)).astimezone(UTC)
        if expires_at <= ref_now:
            raise TokenExpiredError()
        if issued_at > ref_now + timedelta(seconds=60):
            raise InvalidTokenError()

        raw_prv = decoded.get("prv", "local")
        auth_provider = raw_prv if isinstance(raw_prv, str) and raw_prv else "local"
        return AccessTokenClaims(
            subject=subject,
            jti=raw_jti,
            issuer=self._issuer,
            audience=self._audience,
            issued_at=issued_at,
            expires_at=expires_at,
            token_type=ACCESS_TOKEN_TYPE,
            auth_provider=auth_provider,
        )


class LocalAuthProvider:
    """Default ``AuthProvider`` implementation backed by ``JWTService`` (OIDC-ready)."""

    provider_name = "local"

    def __init__(self, jwt_service: JWTService) -> None:
        self._jwt_service = jwt_service

    def verify_bearer_token(self, token: str) -> AccessTokenClaims:
        return self._jwt_service.verify_access_token(token)
