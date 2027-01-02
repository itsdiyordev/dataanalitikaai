"""Atomic Redis authentication rate limiter using SHA-256 hashed identifiers (SEC-004)."""

import hashlib
import logging
from typing import Any, cast

from redis.asyncio import Redis
from redis.exceptions import RedisError

from autonomous_data_analyst.modules.identity.errors import RateLimiterUnavailableError

logger = logging.getLogger("autonomous_data_analyst.auth.rate_limit")

# Atomic fixed-window counter with guaranteed TTL on first increment.
_FIXED_WINDOW_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return current
"""


def _hash_identifier(identifier: str) -> str:
    """Never place raw email addresses or IPs in Redis keys."""
    return hashlib.sha256(identifier.encode("utf-8")).hexdigest()


class RedisRateLimiter:
    """Distributed authentication rate limiter backed by existing shared Redis."""

    def __init__(
        self,
        redis_client: Redis | None,
        *,
        fail_closed: bool,
    ) -> None:
        self._redis = redis_client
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

        key = f"ada:rl:{bucket}:{_hash_identifier(identifier)}"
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
