"""Validated settings for the independent Outbox Dispatcher runtime."""

from functools import lru_cache
from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url

REQUIRED_ASYNC_DIALECT = "postgresql+psycopg"
ALLOWED_REDIS_SCHEMES = frozenset({"redis", "rediss"})


def redact_database_url(raw_url: str) -> str:
    """Render a PostgreSQL URL with password masked for safe diagnostics."""
    try:
        return make_url(raw_url).render_as_string(hide_password=True)
    except Exception:
        return "<invalid-database-url>"


def redact_redis_url(raw_url: str) -> str:
    """Render a Redis URL with username/password masked for safe diagnostics."""
    try:
        parsed = urlsplit(raw_url)
        if parsed.scheme not in ALLOWED_REDIS_SCHEMES or not parsed.hostname:
            return "<invalid-redis-url>"
        host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
        port_part = f":{parsed.port}" if parsed.port is not None else ""
        netloc = (
            f"***:***@{host}{port_part}"
            if parsed.password is not None or parsed.username is not None
            else f"{host}{port_part}"
        )
        return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
    except Exception:
        return "<invalid-redis-url>"


class DispatcherSettings(BaseSettings):
    """Dedicated configuration for PostgreSQL-only outbox claiming and leasing."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    outbox_env: Literal["development", "test", "staging", "production"] = Field(
        default="development",
        alias="OUTBOX_ENV",
    )
    outbox_log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        alias="OUTBOX_LOG_LEVEL",
    )
    outbox_dispatcher_id: str = Field(
        default="outbox-dispatcher-local-1",
        alias="OUTBOX_DISPATCHER_ID",
        min_length=1,
        max_length=64,
    )

    outbox_database_url: SecretStr | None = Field(
        default=None,
        alias="OUTBOX_DATABASE_URL",
    )
    outbox_batch_size: int = Field(default=50, alias="OUTBOX_BATCH_SIZE", ge=1, le=500)
    outbox_poll_interval_ms: int = Field(
        default=1000, alias="OUTBOX_POLL_INTERVAL_MS", ge=50, le=60_000
    )
    outbox_lease_duration_seconds: float = Field(
        default=60.0, alias="OUTBOX_LEASE_DURATION_SECONDS", gt=0, le=3600.0
    )
    outbox_db_pool_size: int = Field(default=2, alias="OUTBOX_DB_POOL_SIZE", ge=1, le=20)
    outbox_db_max_overflow: int = Field(default=2, alias="OUTBOX_DB_MAX_OVERFLOW", ge=0, le=20)
    outbox_db_connect_timeout_seconds: int = Field(
        default=5, alias="OUTBOX_DB_CONNECT_TIMEOUT_SECONDS", ge=1, le=60
    )
    outbox_db_statement_timeout_ms: int = Field(
        default=15_000, alias="OUTBOX_DB_STATEMENT_TIMEOUT_MS", ge=1000, le=300_000
    )
    outbox_retry_base_seconds: float = Field(
        default=5.0, alias="OUTBOX_RETRY_BASE_SECONDS", gt=0, le=3600.0
    )
    outbox_retry_max_seconds: float = Field(
        default=900.0, alias="OUTBOX_RETRY_MAX_SECONDS", gt=0, le=86_400.0
    )
    outbox_retry_jitter_ratio: float = Field(
        default=0.20, alias="OUTBOX_RETRY_JITTER_RATIO", ge=0.0, le=0.50
    )

    # Redis / Taskiq Stream transport settings (TASK 1.7.4)
    outbox_redis_url: SecretStr | None = Field(default=None, alias="OUTBOX_REDIS_URL")
    outbox_redis_queue_name: str = Field(
        default="ada:taskiq:stream",
        alias="OUTBOX_REDIS_QUEUE_NAME",
        min_length=1,
        max_length=128,
    )
    outbox_redis_consumer_group: str = Field(
        default="ada_taskiq_workers",
        alias="OUTBOX_REDIS_CONSUMER_GROUP",
        min_length=1,
        max_length=128,
    )
    outbox_redis_consumer_group_start_id: Literal["0", "0-0", "$"] = Field(
        default="0",
        alias="OUTBOX_REDIS_CONSUMER_GROUP_START_ID",
    )
    outbox_redis_connect_timeout_seconds: float = Field(
        default=5.0, alias="OUTBOX_REDIS_CONNECT_TIMEOUT_SECONDS", gt=0, le=60.0
    )
    outbox_redis_socket_timeout_seconds: float = Field(
        default=5.0, alias="OUTBOX_REDIS_SOCKET_TIMEOUT_SECONDS", gt=0, le=60.0
    )
    outbox_lease_renewal_interval_seconds: float = Field(
        default=15.0, alias="OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS", gt=0, le=1800.0
    )
    outbox_shutdown_grace_seconds: float = Field(
        default=10.0, alias="OUTBOX_SHUTDOWN_GRACE_SECONDS", gt=0, le=120.0
    )

    @field_validator("outbox_redis_url", mode="before")
    @classmethod
    def validate_redis_url(cls, value: object) -> object:
        """Require explicit ``redis://`` or ``rediss://`` URL with a hostname when set."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        stripped = raw.strip()
        if not stripped:
            return None
        try:
            parsed = urlsplit(stripped)
        except Exception as exc:
            raise ValueError("OUTBOX_REDIS_URL is not a valid URL.") from exc
        if parsed.scheme not in ALLOWED_REDIS_SCHEMES:
            raise ValueError("OUTBOX_REDIS_URL must use 'redis://' or 'rediss://' scheme.")
        if not parsed.hostname:
            raise ValueError("OUTBOX_REDIS_URL must include a hostname.")
        return stripped

    @field_validator("outbox_database_url", mode="before")
    @classmethod
    def validate_database_url(cls, value: object) -> object:
        """Require explicit ``postgresql+psycopg://`` dialect when configured."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        stripped = raw.strip()
        if not stripped:
            return None
        try:
            parsed = make_url(stripped)
        except Exception as exc:
            raise ValueError("OUTBOX_DATABASE_URL is not a valid SQLAlchemy URL.") from exc
        if parsed.drivername != REQUIRED_ASYNC_DIALECT:
            raise ValueError("OUTBOX_DATABASE_URL must use the 'postgresql+psycopg://' dialect.")
        if not parsed.host or not parsed.database:
            raise ValueError("OUTBOX_DATABASE_URL must include both host and database name.")
        return stripped

    @field_validator("outbox_log_level", mode="before")
    @classmethod
    def normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @model_validator(mode="after")
    def validate_invariants(self) -> "DispatcherSettings":
        if self.outbox_retry_max_seconds < self.outbox_retry_base_seconds:
            raise ValueError("OUTBOX_RETRY_MAX_SECONDS must be >= OUTBOX_RETRY_BASE_SECONDS.")
        if self.outbox_lease_duration_seconds * 1000.0 <= self.outbox_db_statement_timeout_ms:
            raise ValueError(
                "OUTBOX_LEASE_DURATION_SECONDS must exceed OUTBOX_DB_STATEMENT_TIMEOUT_MS."
            )
        if self.outbox_lease_renewal_interval_seconds >= self.outbox_lease_duration_seconds:
            raise ValueError(
                "OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS must be < OUTBOX_LEASE_DURATION_SECONDS."
            )
        return self


@lru_cache(maxsize=1)
def get_dispatcher_settings() -> DispatcherSettings:
    """Return cached dispatcher settings."""
    return DispatcherSettings()
