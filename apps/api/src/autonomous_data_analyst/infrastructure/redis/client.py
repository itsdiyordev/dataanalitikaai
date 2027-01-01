"""Async Redis client factory and application-scoped lifecycle manager (TASK 1.7)."""

from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

from redis.asyncio import Redis

from autonomous_data_analyst.bootstrap.config import Settings

REQUIRED_REDIS_SCHEMES = frozenset({"redis", "rediss"})


def redact_redis_url(raw_url: str) -> str:
    """Render a Redis URL with username/password masked for safe diagnostics."""
    try:
        parsed = urlsplit(raw_url)
        if parsed.scheme not in REQUIRED_REDIS_SCHEMES or not parsed.hostname:
            return "<invalid-redis-url>"
        host = parsed.hostname
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port_part = f":{parsed.port}" if parsed.port is not None else ""
        if parsed.password is not None or parsed.username is not None:
            netloc = f"***:***@{host}{port_part}"
        else:
            netloc = f"{host}{port_part}"
        return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
    except Exception:
        return "<invalid-redis-url>"


def create_redis_client(settings: Settings) -> Redis:
    """Build one application-scoped async Redis client with bounded timeouts."""
    if settings.redis_url is None:
        raise ValueError("REDIS_URL is not configured.")

    raw_url = settings.redis_url.get_secret_value()
    parsed = urlsplit(raw_url)
    if parsed.scheme not in REQUIRED_REDIS_SCHEMES or not parsed.hostname:
        raise ValueError("REDIS_URL must use 'redis://' or 'rediss://' with a valid host.")

    return Redis.from_url(
        raw_url,
        decode_responses=True,
        socket_connect_timeout=settings.redis_connect_timeout_seconds,
        socket_timeout=settings.redis_socket_timeout_seconds,
        health_check_interval=30,
        retry_on_timeout=False,
    )


@dataclass(slots=True)
class RedisManager:
    """Holds one application-scoped async Redis client (no module-level globals)."""

    client: Redis

    @classmethod
    def from_settings(cls, settings: Settings) -> "RedisManager":
        """Create a RedisManager from validated application settings."""
        return cls(client=create_redis_client(settings))

    async def close(self) -> None:
        """Close underlying Redis connection pool resources cleanly."""
        await self.client.aclose()
