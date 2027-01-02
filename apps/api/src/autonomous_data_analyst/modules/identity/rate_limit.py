"""Atomic Redis authentication rate limiter using keyed HMAC-SHA256 identifiers (SEC-004)."""

import hashlib
import hmac
import logging
from typing import Any, cast

from redis.asyncio import Redis
from redis.exceptions import RedisError

from autonomous_data_analyst.bootstrap.config import Settings
from autonomous_data_analyst.modules.identity.errors import (
    AuthNotConfiguredError,
    RateLimiterUnavailableError,
)

logger = logging.getLogger("autonomous_data_analyst.auth.rate_limit")

# Atomic fixed-window counter with guaranteed TTL on first increment.
_FIXED_WINDOW_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return current
"""


def resolve_rate_limit_hmac_key(settings: Settings) -> bytes:
    """Return the HMAC key for Redis rate-limit identifier hashing.

    - In production, ``Settings`` requires an independent ``AUTH_RATE_LIMIT_HMAC_KEY``.
    - In dev/test, if unset, derives a domain-separated subkey from ``JWT_SIGNING_KEY``
      (or raises ``AuthNotConfiguredError`` if neither secret is configured).
    """
    if settings.auth_rate_limit_hmac_key is not None:
        return settings.auth_rate_limit_hmac_key.get_secret_value().encode("utf-8")
    if settings.jwt_signing_key is not None:
        return hmac.new(
            settings.jwt_signing_key.get_secret_value().encode("utf-8"),
            b"ada:auth-rate-limit-hmac:v1",
            hashlib.sha256,
        ).digest()
    raise AuthNotConfiguredError("Rate-limit HMAC key is not configured.")


def hmac_identifier(hmac_key: bytes, identifier: str) -> str:
    """Compute keyed HMAC-SHA256 so leaked Redis keys cannot be trivially enumerated."""
    return hmac.new(hmac_key, identifier.encode("utf-8"), hashlib.sha256).hexdigest()


class RedisRateLimiter:
    """Distributed authentication rate limiter backed by existing shared Redis."""

    def __init__(
        self,
        redis_client: Redis | None,
        *,
        hmac_key: bytes,
        fail_closed: bool,
    ) -> None:
        self._redis = redis_client
        self._hmac_key = hmac_key
        self._fail_closed = fail_closed

    async def check_and_increment(
        self,
        *,
        bucket: str,
        identifier: str,
        limit: int,
        window_seconds: int,
    ) -> bool:
        """Atomically increment counter; return True if allowed, False if rate-limited."""
        if self._redis is None:
            if self._fail_closed:
                logger.warning(
                    "Rate limiter unavailable (Redis not configured); failing closed",
                    extra={"event": "auth_rate_limit_unavailable", "bucket": bucket},
                )
                raise RateLimiterUnavailableError()
            return True

        key = f"ada:rl:{bucket}:{hmac_identifier(self._hmac_key, identifier)}"
        window_ms = max(1, window_seconds) * 1000
        try:
            raw_count = await cast(
                Any,
                self._redis.eval(_FIXED_WINDOW_LUA, 1, key, window_ms),
            )
            current = int(raw_count)
        except (RedisError, OSError, TimeoutError, ValueError) as exc:
            logger.warning(
                "Rate limiter Redis operation failed",
                extra={
                    "event": "auth_rate_limit_error",
                    "bucket": bucket,
                    "error_type": type(exc).__name__,
                    "fail_closed": self._fail_closed,
                },
            )
            if self._fail_closed:
                raise RateLimiterUnavailableError() from exc
            return True

        return current <= limit
