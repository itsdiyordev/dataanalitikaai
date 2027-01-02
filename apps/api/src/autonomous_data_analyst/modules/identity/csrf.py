"""Browser cookie transport, Origin enforcement, and session-bound CSRF protection."""

import hmac
from urllib.parse import urlsplit

from fastapi import Request, Response

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.modules.identity.errors import (
    CSRFValidationError,
    InvalidOriginError,
)
from autonomous_data_analyst.modules.identity.tokens import hash_token_sha256


def _normalize_origin(raw_origin: str) -> str | None:
    cleaned = raw_origin.strip().rstrip("/")
    if not cleaned:
        return None
    parsed = urlsplit(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return None
    return f"{parsed.scheme}://{parsed.netloc}"


def validate_browser_origin(request: Request, settings: Settings) -> None:
    """Verify exact ``Origin`` header against configured trusted origins.

    Note: ``SameSite`` alone is NOT treated as a complete CSRF defense.
    """
    raw_origin = request.headers.get("origin")
    if raw_origin is None:
        if settings.auth_require_origin_header:
            raise InvalidOriginError()
        return

    origin = _normalize_origin(raw_origin)
    if origin is None:
        raise InvalidOriginError()
    if origin not in settings.api_cors_origins:
        raise InvalidOriginError()


def extract_and_validate_csrf_double_submit(request: Request, settings: Settings) -> str:
    """Validate that ``X-CSRF-Token`` header matches the CSRF cookie in constant time."""
    cookie_token = request.cookies.get(settings.auth_csrf_cookie_name)
    header_token = request.headers.get(settings.auth_csrf_header_name)
    if not cookie_token or not header_token:
        raise CSRFValidationError()
    if not hmac.compare_digest(cookie_token, header_token):
        raise CSRFValidationError()
    return header_token


def verify_csrf_server_binding(*, presented_csrf_token: str, stored_csrf_hash: str | None) -> None:
    """Verify SHA-256 digest of presented CSRF token against server-stored session binding."""
    if not stored_csrf_hash:
        raise CSRFValidationError()
    computed = hash_token_sha256(presented_csrf_token)
    if not hmac.compare_digest(computed, stored_csrf_hash):
        raise CSRFValidationError()


def set_auth_cookies(
    response: Response,
    *,
    settings: Settings,
    refresh_token: str,
    csrf_token: str,
    refresh_max_age_seconds: int,
) -> None:
    """Attach HttpOnly refresh cookie and JS-readable CSRF double-submit cookie.

    - Domain attribute is intentionally omitted (host-only cookie).
    - Path is restricted to ``settings.auth_cookie_path`` (default ``/api/v1/auth``).
    - ``Secure`` is enforced in production by ``Settings``.
    """
    max_age = max(1, refresh_max_age_seconds)
    response.set_cookie(
        key=settings.auth_refresh_cookie_name,
        value=refresh_token,
        max_age=max_age,
        path=settings.auth_cookie_path,
        secure=settings.auth_cookie_secure,
        httponly=True,
        samesite=settings.auth_cookie_samesite,
    )
    response.set_cookie(
        key=settings.auth_csrf_cookie_name,
        value=csrf_token,
        max_age=max_age,
        path=settings.auth_cookie_path,
        secure=settings.auth_cookie_secure,
        httponly=False,
        samesite=settings.auth_cookie_samesite,
    )


def clear_auth_cookies(response: Response, *, settings: Settings) -> None:
    """Clear both refresh and CSRF cookies using matching scope attributes."""
    response.delete_cookie(
        key=settings.auth_refresh_cookie_name,
        path=settings.auth_cookie_path,
        secure=settings.auth_cookie_secure,
        httponly=True,
        samesite=settings.auth_cookie_samesite,
    )
    response.delete_cookie(
        key=settings.auth_csrf_cookie_name,
        path=settings.auth_cookie_path,
        secure=settings.auth_cookie_secure,
        httponly=False,
        samesite=settings.auth_cookie_samesite,
    )
