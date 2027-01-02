"""Three-domain HMAC authentication, capability tokens, and fail-closed replay guard (TASK 2.4).

Security domains (ING-DEC-05):
1. User JWT: ``JWT_SIGNING_KEY`` — never accepted here.
2. Service HMAC (``POST /internal/v1/ingestion/attempts/claim``):
   - API: ``INGESTION_HMAC_ACTIVE_KEY_ID`` + ``INGESTION_HMAC_KEYRING_JSON``
   - Worker: ``INGESTION_HMAC_ACTIVE_KEY_ID`` + ``INGESTION_HMAC_ACTIVE_KEY``
3. Capability tokens (``/internal/v1/ingestion/attempts/{attempt_id}/*``):
   - API-ONLY: ``INGESTION_CAPABILITY_ACTIVE_KEY_ID`` + ``INGESTION_CAPABILITY_KEYRING_JSON``
   - Worker NEVER receives capability signing secrets.

Replay protection on ``claim`` is strictly FAIL-CLOSED via Redis:
``SET ada:internal_nonce:{kid}:{nonce} "1" NX EX 90``.
PostgreSQL idempotency is NEVER used as a fallback for nonce replay protection.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from redis.asyncio import Redis
from redis.exceptions import RedisError

from autonomous_data_analyst.modules.datasets.ingestion_errors import (
    InternalAuthForbiddenError,
    InternalAuthInvalidError,
    InternalAuthReplayError,
    ReplayProtectionUnavailableError,
)

logger = logging.getLogger("autonomous_data_analyst.ingestion.auth")

CAPABILITY_ISSUER = "ada-api-internal"
CAPABILITY_AUDIENCE = "ada-ingestion-worker-api"
CAPABILITY_TOKEN_TYP = "ADA-CAP"
CAPABILITY_TOKEN_ALG = "HS256"
CAPABILITY_CLOCK_SKEW_SECONDS = 5
SERVICE_CLOCK_SKEW_SECONDS = 30
NONCE_TTL_SECONDS = 90
CLAIM_REQUEST_PATH = "/internal/v1/ingestion/attempts/claim"

KEY_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{1,31}$")
_TIMESTAMP_RE = re.compile(r"^\d{10,11}$")
_UUID4_LOWER_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
_SIGNATURE_RE = re.compile(r"^v1=([0-9a-f]{64})$")

ALL_CAPABILITY_SCOPES: frozenset[str] = frozenset(
    {"heartbeat", "raw:read", "status:write", "parquet:write", "complete", "fail"}
)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    padding = "=" * ((4 - len(encoded) % 4) % 4)
    return base64.urlsafe_b64decode((encoded + padding).encode("ascii"))


def _canonical_json_bytes(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def build_claim_canonical_string(
    *,
    timestamp: str,
    nonce: str,
    body_bytes: bytes,
    path: str = CLAIM_REQUEST_PATH,
) -> bytes:
    """Build canonical UTF-8 byte sequence signed by worker for ``POST .../claim``."""
    body_sha256 = hashlib.sha256(body_bytes).hexdigest()
    return f"v1\nPOST\n{path}\n{timestamp}\n{nonce}\n{body_sha256}".encode()


def sign_claim_request(
    *,
    secret: str,
    timestamp: str,
    nonce: str,
    body_bytes: bytes,
    path: str = CLAIM_REQUEST_PATH,
) -> str:
    """Compute ``v1=<hex>`` HMAC-SHA256 signature for ``POST .../claim``."""
    canonical = build_claim_canonical_string(
        timestamp=timestamp,
        nonce=nonce,
        body_bytes=body_bytes,
        path=path,
    )
    digest = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return f"v1={digest}"


def parse_and_validate_keyring(
    raw_json: str,
    active_kid: str,
    *,
    env_label: str,
    forbid_placeholder: bool = False,
) -> dict[str, str]:
    """Parse and strictly validate a flat JSON keyring ``{kid: secret}``."""
    if not KEY_ID_RE.fullmatch(active_kid):
        raise ValueError(f"{env_label} active key ID must match ^[a-z][a-z0-9_-]{{1,31}}$.")
    try:
        parsed = json.loads(raw_json)
    except Exception as exc:
        raise ValueError(f"{env_label} keyring must be valid JSON.") from exc
    if not isinstance(parsed, dict) or not parsed:
        raise ValueError(f"{env_label} keyring must be a non-empty JSON object.")
    if len(parsed) > 4:
        raise ValueError(f"{env_label} keyring must contain at most 4 keys.")

    keyring: dict[str, str] = {}
    seen_secrets: set[str] = set()
    for kid, secret in parsed.items():
        if not isinstance(kid, str) or not KEY_ID_RE.fullmatch(kid):
            raise ValueError(f"{env_label} contains invalid key ID.")
        if not isinstance(secret, str) or len(secret.encode("utf-8")) < 32:
            raise ValueError(f"{env_label} secrets must be strings of at least 32 UTF-8 bytes.")
        if forbid_placeholder:
            lowered = secret.lower()
            if "change_me" in lowered or "placeholder" in lowered:
                raise ValueError(f"{env_label} must not use placeholder values in production.")
        if secret in seen_secrets:
            raise ValueError(f"{env_label} must not reuse identical secret material across kids.")
        seen_secrets.add(secret)
        keyring[kid] = secret

    if active_kid not in keyring:
        raise ValueError(f"{env_label} active_kid '{active_kid}' is missing from keyring.")
    return keyring


@dataclass(frozen=True, slots=True)
class CapabilityClaims:
    """Validated claims carried by a per-attempt API-signed capability token."""

    iss: str
    aud: str
    jti: UUID
    attempt_id: UUID
    workspace_id: UUID
    dataset_id: UUID
    dataset_version_id: UUID
    lease_token: UUID
    scopes: frozenset[str]
    iat: int
    nbf: int
    exp: int


class IngestionAuthService:
    """Handles Service HMAC verification, fail-closed replay guard, and capability tokens."""

    def __init__(
        self,
        *,
        service_active_kid: str,
        service_keyring: dict[str, str],
        capability_active_kid: str,
        capability_keyring: dict[str, str],
    ) -> None:
        self._service_active_kid = service_active_kid
        self._service_keyring = dict(service_keyring)
        self._capability_active_kid = capability_active_kid
        self._capability_keyring = dict(capability_keyring)

    async def verify_claim_request(
        self,
        *,
        kid: str | None,
        timestamp_raw: str | None,
        nonce: str | None,
        signature_header: str | None,
        body_bytes: bytes,
        redis_client: Redis | None,
        path: str = CLAIM_REQUEST_PATH,
        now_epoch: int | None = None,
    ) -> str:
        """Verify Service HMAC signature and enforce fail-closed Redis nonce uniqueness.

        Returns the validated ``kid`` for low-cardinality metrics.
        """
        if not kid or not timestamp_raw or not nonce or not signature_header:
            raise InternalAuthInvalidError()
        if not KEY_ID_RE.fullmatch(kid):
            raise InternalAuthInvalidError()
        if not _TIMESTAMP_RE.fullmatch(timestamp_raw):
            raise InternalAuthInvalidError()
        if not _UUID4_LOWER_RE.fullmatch(nonce):
            raise InternalAuthInvalidError()
        sig_match = _SIGNATURE_RE.fullmatch(signature_header)
        if sig_match is None:
            raise InternalAuthInvalidError()

        secret = self._service_keyring.get(kid)
        if secret is None:
            logger.warning(
                "Unknown service HMAC key ID on claim request",
                extra={"event": "internal_auth_unknown_kid", "kid": kid},
            )
            raise InternalAuthInvalidError()

        current_ts = int(time.time()) if now_epoch is None else now_epoch
        req_ts = int(timestamp_raw)
        if abs(current_ts - req_ts) > SERVICE_CLOCK_SKEW_SECONDS:
            raise InternalAuthInvalidError()

        expected = sign_claim_request(
            secret=secret,
            timestamp=timestamp_raw,
            nonce=nonce,
            body_bytes=body_bytes,
            path=path,
        )
        if not hmac.compare_digest(expected, signature_header):
            logger.warning(
                "Invalid service HMAC signature on claim request",
                extra={"event": "internal_auth_invalid_signature", "kid": kid},
            )
            raise InternalAuthInvalidError()

        # STRICT FAIL-CLOSED replay protection (NO PostgreSQL fallback).
        if redis_client is None:
            logger.warning(
                "Replay protection unavailable (Redis client missing); failing closed",
                extra={"event": "internal_auth_replay_unavailable"},
            )
            raise ReplayProtectionUnavailableError()

        nonce_key = f"ada:internal_nonce:{kid}:{nonce}"
        try:
            stored = await redis_client.set(nonce_key, "1", nx=True, ex=NONCE_TTL_SECONDS)
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Replay protection Redis error; failing closed",
                extra={
                    "event": "internal_auth_replay_unavailable",
                    "error_type": type(exc).__name__,
                },
            )
            raise ReplayProtectionUnavailableError() from exc

        if not stored:
            logger.warning(
                "Replayed claim nonce rejected",
                extra={"event": "internal_auth_replay_detected", "kid": kid},
            )
            raise InternalAuthReplayError()

        return kid

    def mint_capability_token(
        self,
        *,
        attempt_id: UUID,
        workspace_id: UUID,
        dataset_id: UUID,
        dataset_version_id: UUID,
        lease_token: UUID,
        scopes: frozenset[str],
        expires_at_epoch: int,
        now_epoch: int | None = None,
    ) -> str:
        """Issue an HS256 capability token signed with the API-only capability key."""
        unknown_scopes = scopes - ALL_CAPABILITY_SCOPES
        if unknown_scopes:
            raise ValueError("Attempted to mint capability token with unknown scopes.")
        iat = int(time.time()) if now_epoch is None else now_epoch
        header = {
            "alg": CAPABILITY_TOKEN_ALG,
            "typ": CAPABILITY_TOKEN_TYP,
            "kid": self._capability_active_kid,
        }
        claims = {
            "iss": CAPABILITY_ISSUER,
            "aud": CAPABILITY_AUDIENCE,
            "jti": str(uuid4()),
            "attempt_id": str(attempt_id),
            "workspace_id": str(workspace_id),
            "dataset_id": str(dataset_id),
            "dataset_version_id": str(dataset_version_id),
            "lease_token": str(lease_token),
            "scopes": sorted(scopes),
            "iat": iat,
            "nbf": iat - CAPABILITY_CLOCK_SKEW_SECONDS,
            "exp": int(expires_at_epoch),
        }
        b64_hdr = _b64url_encode(_canonical_json_bytes(header))
        b64_claims = _b64url_encode(_canonical_json_bytes(claims))
        signing_input = f"v1.{b64_hdr}.{b64_claims}"
        secret = self._capability_keyring[self._capability_active_kid]
        sig = hmac.new(
            secret.encode("utf-8"),
            signing_input.encode("ascii"),
            hashlib.sha256,
        ).digest()
        return f"{signing_input}.{_b64url_encode(sig)}"

    def verify_capability_token(
        self,
        *,
        authorization_header: str | None,
        expected_attempt_id: UUID,
        required_scope: str,
        now_epoch: int | None = None,
    ) -> CapabilityClaims:
        """Cryptographically verify a Bearer capability token and bind path/scope."""
        if not authorization_header or not authorization_header.startswith("Bearer "):
            raise InternalAuthInvalidError()
        token = authorization_header[len("Bearer ") :].strip()
        parts = token.split(".")
        if len(parts) != 4 or parts[0] != "v1":
            raise InternalAuthInvalidError()
        _ver, b64_hdr, b64_claims, b64_sig = parts
        try:
            header = json.loads(_b64url_decode(b64_hdr).decode("utf-8"))
            raw_claims = json.loads(_b64url_decode(b64_claims).decode("utf-8"))
            presented_sig = _b64url_decode(b64_sig)
        except Exception:
            raise InternalAuthInvalidError() from None

        if not isinstance(header, dict) or not isinstance(raw_claims, dict):
            raise InternalAuthInvalidError()
        if header.get("alg") != CAPABILITY_TOKEN_ALG or header.get("typ") != CAPABILITY_TOKEN_TYP:
            raise InternalAuthInvalidError()
        kid = header.get("kid")
        if not isinstance(kid, str) or not KEY_ID_RE.fullmatch(kid):
            raise InternalAuthInvalidError()
        secret = self._capability_keyring.get(kid)
        if secret is None:
            raise InternalAuthInvalidError()

        signing_input = f"v1.{b64_hdr}.{b64_claims}".encode("ascii")
        expected_sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
        if not hmac.compare_digest(expected_sig, presented_sig):
            raise InternalAuthInvalidError()

        required_keys = {
            "iss",
            "aud",
            "jti",
            "attempt_id",
            "workspace_id",
            "dataset_id",
            "dataset_version_id",
            "lease_token",
            "scopes",
            "iat",
            "nbf",
            "exp",
        }
        if set(raw_claims.keys()) != required_keys:
            raise InternalAuthInvalidError()
        if raw_claims["iss"] != CAPABILITY_ISSUER or raw_claims["aud"] != CAPABILITY_AUDIENCE:
            raise InternalAuthInvalidError()

        current_ts = int(time.time()) if now_epoch is None else now_epoch
        iat = raw_claims["iat"]
        nbf = raw_claims["nbf"]
        exp = raw_claims["exp"]
        if not all(isinstance(v, int) and not isinstance(v, bool) for v in (iat, nbf, exp)):
            raise InternalAuthInvalidError()
        if current_ts + CAPABILITY_CLOCK_SKEW_SECONDS < nbf:
            raise InternalAuthInvalidError()
        if current_ts - CAPABILITY_CLOCK_SKEW_SECONDS > exp:
            raise InternalAuthInvalidError()

        raw_scopes = raw_claims["scopes"]
        if not isinstance(raw_scopes, list) or not all(isinstance(s, str) for s in raw_scopes):
            raise InternalAuthInvalidError()
        scopes = frozenset(raw_scopes)
        if not scopes.issubset(ALL_CAPABILITY_SCOPES):
            raise InternalAuthInvalidError()

        try:
            claims = CapabilityClaims(
                iss=raw_claims["iss"],
                aud=raw_claims["aud"],
                jti=UUID(str(raw_claims["jti"])),
                attempt_id=UUID(str(raw_claims["attempt_id"])),
                workspace_id=UUID(str(raw_claims["workspace_id"])),
                dataset_id=UUID(str(raw_claims["dataset_id"])),
                dataset_version_id=UUID(str(raw_claims["dataset_version_id"])),
                lease_token=UUID(str(raw_claims["lease_token"])),
                scopes=scopes,
                iat=iat,
                nbf=nbf,
                exp=exp,
            )
        except Exception:
            raise InternalAuthInvalidError() from None

        if claims.attempt_id != expected_attempt_id or required_scope not in claims.scopes:
            raise InternalAuthForbiddenError()
        return claims
