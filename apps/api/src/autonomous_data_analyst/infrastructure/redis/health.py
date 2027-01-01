"""Redis connectivity probe used by readiness health endpoints."""

import asyncio
import logging
from typing import Literal

from redis.exceptions import RedisError

from autonomous_data_analyst.infrastructure.redis.client import RedisManager

logger = logging.getLogger("autonomous_data_analyst.redis")

RedisHealthStatus = Literal["ok", "unavailable", "not_configured"]


async def check_redis_health(
    manager: RedisManager | None,
    *,
    timeout_seconds: float = 3.0,
) -> RedisHealthStatus:
    """Execute bounded ``PING`` against Redis without leaking connection details."""
    if manager is None:
        return "not_configured"
    try:
        pong = await asyncio.wait_for(manager.client.ping(), timeout=timeout_seconds)
        return "ok" if bool(pong) else "unavailable"
    except (RedisError, OSError, TimeoutError) as exc:
        logger.warning(
            "Redis readiness check failed",
            extra={
                "event": "redis_readiness_failed",
                "error_type": type(exc).__name__,
            },
        )
        return "unavailable"
