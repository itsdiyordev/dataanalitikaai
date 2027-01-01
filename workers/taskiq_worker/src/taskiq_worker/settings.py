"""Validated settings for the independent Taskiq worker runtime.

SECURITY: This runtime MUST NOT load JWT secrets, LLM API keys, PostgreSQL
credentials, Storage credentials, or Analytics Worker configuration.
"""

from functools import lru_cache
from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ALLOWED_REDIS_SCHEMES = frozenset({"redis", "rediss"})


def redact_redis_url(raw_url: str) -> str:
    """Mask credentials in a Redis URL for safe diagnostic output."""
    try:
        parsed = urlsplit(raw_url)
        if parsed.scheme not in ALLOWED_REDIS_SCHEMES or not parsed.hostname:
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


class WorkerSettings(BaseSettings):
    """Minimal configuration for the diagnostic Redis Stream Taskiq worker."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    worker_env: Literal["development", "test", "staging", "production"] = Field(
        default="development",
        alias="WORKER_ENV",
    )
    worker_log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        alias="WORKER_LOG_LEVEL",
    )

    redis_url: SecretStr = Field(
        default=SecretStr("redis://127.0.0.1:6379/0"),
        alias="REDIS_URL",
    )
    redis_queue_name: str = Field(
        default="ada:taskiq:stream",
        alias="REDIS_QUEUE_NAME",
        min_length=1,
        max_length=128,
    )
    redis_consumer_group: str = Field(
        default="ada_taskiq_workers",
        alias="REDIS_CONSUMER_GROUP",
        min_length=1,
        max_length=128,
    )
    redis_consumer_group_start_id: Literal["0", "0-0", "$"] = Field(
        default="0",
        alias="REDIS_CONSUMER_GROUP_START_ID",
    )
    redis_pending_idle_timeout_ms: int = Field(
        default=300_000,
        alias="REDIS_PENDING_IDLE_TIMEOUT_MS",
        ge=100,
        le=3_600_000,
    )
    redis_recovery_lock_timeout_seconds: float = Field(
        default=30.0,
        alias="REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS",
        gt=0,
        le=300.0,
    )
    redis_unacked_batch_size: int = Field(
        default=100,
        alias="REDIS_UNACKED_BATCH_SIZE",
        ge=1,
        le=1000,
    )
    redis_recovery_interval_seconds: float = Field(
        default=2.0,
        alias="REDIS_RECOVERY_INTERVAL_SECONDS",
        ge=0.05,
        le=60.0,
    )
    redis_result_prefix: str = Field(
        default="ada:taskiq:result",
        alias="REDIS_RESULT_PREFIX",
        min_length=1,
        max_length=128,
    )
    redis_result_backend_enabled: bool = Field(
        default=True,
        alias="REDIS_RESULT_BACKEND_ENABLED",
    )
    redis_result_ex_time_seconds: int = Field(
        default=60,
        alias="REDIS_RESULT_EX_TIME_SECONDS",
        ge=1,
        le=3600,
    )
    redis_xread_block_ms: int = Field(
        default=2000,
        alias="REDIS_XREAD_BLOCK_MS",
        ge=100,
        le=10000,
    )
    redis_connect_timeout_seconds: float = Field(
        default=5.0,
        alias="REDIS_CONNECT_TIMEOUT_SECONDS",
        gt=0,
        le=60,
    )
    redis_socket_timeout_seconds: float = Field(
        default=5.0,
        alias="REDIS_SOCKET_TIMEOUT_SECONDS",
        gt=0,
        le=60,
    )

    @field_validator("redis_url", mode="before")
    @classmethod
    def validate_redis_url(cls, value: object) -> object:
        """Require explicit ``redis://`` or ``rediss://`` URL with a hostname."""
        raw = value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        stripped = raw.strip()
        if not stripped:
            raise ValueError("REDIS_URL must not be empty.")
        try:
            parsed = urlsplit(stripped)
        except Exception as exc:
            raise ValueError("REDIS_URL is not a valid URL.") from exc
        if parsed.scheme not in ALLOWED_REDIS_SCHEMES:
            raise ValueError("REDIS_URL must use the 'redis://' or 'rediss://' scheme.")
        if not parsed.hostname:
            raise ValueError("REDIS_URL must include a hostname.")
        return stripped

    @field_validator("worker_log_level", mode="before")
    @classmethod
    def normalize_log_level(cls, value: object) -> object:
        """Normalize log level to uppercase."""
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @model_validator(mode="after")
    def validate_timeout_relationships(self) -> "WorkerSettings":
        """Ensure recovery lock TTL cannot be shorter than a single Redis socket timeout."""
        if self.redis_recovery_lock_timeout_seconds < self.redis_socket_timeout_seconds:
            raise ValueError(
                "REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS must be >= REDIS_SOCKET_TIMEOUT_SECONDS."
            )
        return self

    @property
    def effective_socket_timeout_seconds(self) -> float:
        """Ensure socket timeout strictly exceeds ``XREADGROUP BLOCK`` duration."""
        min_timeout = (self.redis_xread_block_ms / 1000.0) + 2.0
        return max(self.redis_socket_timeout_seconds, min_timeout)


@lru_cache(maxsize=1)
def get_worker_settings() -> WorkerSettings:
    """Return cached process-level worker settings."""
    return WorkerSettings()
