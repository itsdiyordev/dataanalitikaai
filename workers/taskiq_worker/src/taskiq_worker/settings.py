"""Validated settings for the independent Taskiq worker runtime.

SECURITY: This runtime MUST NOT load JWT_SIGNING_KEY, INGESTION_CAPABILITY_*
signing secrets, LLM API keys, PostgreSQL credentials, StorageBackend root
paths, or Analytics Worker configuration.
"""

import re
from functools import lru_cache
from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ALLOWED_REDIS_SCHEMES = frozenset({"redis", "rediss"})
ALLOWED_HTTP_SCHEMES = frozenset({"http", "https"})
_KEY_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{1,31}$")
_WORKER_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")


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

    # Scoped Internal Ingestion API settings (TASK 2.4, ING-DEC-02/05/06)
    ingestion_enabled: bool = Field(
        default=False,
        alias="INGESTION_ENABLED",
    )
    ingestion_api_base_url: str | None = Field(
        default=None,
        alias="INGESTION_API_BASE_URL",
    )
    ingestion_hmac_active_key_id: str | None = Field(
        default=None,
        alias="INGESTION_HMAC_ACTIVE_KEY_ID",
    )
    ingestion_hmac_active_key: SecretStr | None = Field(
        default=None,
        alias="INGESTION_HMAC_ACTIVE_KEY",
    )
    ingestion_worker_id: str = Field(
        default="taskiq-worker-local-1",
        alias="INGESTION_WORKER_ID",
        min_length=1,
        max_length=64,
    )
    ingestion_processing_timeout_seconds: float = Field(
        default=180.0,
        alias="INGESTION_PROCESSING_TIMEOUT_SECONDS",
        gt=0,
        le=3600.0,
    )
    ingestion_lease_ttl_seconds: float = Field(
        default=60.0,
        alias="INGESTION_LEASE_TTL_SECONDS",
        ge=15.0,
        le=600.0,
    )
    ingestion_heartbeat_interval_seconds: float = Field(
        default=15.0,
        alias="INGESTION_HEARTBEAT_INTERVAL_SECONDS",
        gt=0,
        le=150.0,
    )
    ingestion_shutdown_grace_seconds: float = Field(
        default=15.0,
        alias="INGESTION_SHUTDOWN_GRACE_SECONDS",
        gt=0,
        le=120.0,
    )
    ingestion_http_timeout_seconds: float = Field(
        default=10.0,
        alias="INGESTION_HTTP_TIMEOUT_SECONDS",
        gt=0,
        le=120.0,
    )
    ingestion_temp_dir: str | None = Field(
        default=None,
        alias="INGESTION_TEMP_DIR",
    )
    ingestion_max_temp_bytes: int = Field(
        default=1_073_741_824,  # 1 GiB quota per worker process
        alias="INGESTION_MAX_TEMP_BYTES",
        ge=1_048_576,
        le=21_474_836_480,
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
        """Ensure recovery lock TTL and ingestion timeouts satisfy safety invariants."""
        if self.redis_recovery_lock_timeout_seconds < self.redis_socket_timeout_seconds:
            raise ValueError(
                "REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS must be >= REDIS_SOCKET_TIMEOUT_SECONDS."
            )
        if not _WORKER_ID_RE.fullmatch(self.ingestion_worker_id):
            raise ValueError("INGESTION_WORKER_ID contains invalid characters.")
        if self.ingestion_enabled:
            if not self.ingestion_api_base_url:
                raise ValueError("INGESTION_API_BASE_URL is required when INGESTION_ENABLED=true.")
            parsed = urlsplit(self.ingestion_api_base_url.strip())
            if parsed.scheme not in ALLOWED_HTTP_SCHEMES or not parsed.hostname:
                raise ValueError(
                    "INGESTION_API_BASE_URL must use http:// or https:// with a hostname."
                )
            if not self.ingestion_hmac_active_key_id or not _KEY_ID_RE.fullmatch(
                self.ingestion_hmac_active_key_id
            ):
                raise ValueError("INGESTION_HMAC_ACTIVE_KEY_ID must match ^[a-z][a-z0-9_-]{1,31}$.")
            if self.ingestion_hmac_active_key is None:
                raise ValueError(
                    "INGESTION_HMAC_ACTIVE_KEY is required when INGESTION_ENABLED=true."
                )
            secret = self.ingestion_hmac_active_key.get_secret_value()
            if len(secret.encode("utf-8")) < 32:
                raise ValueError("INGESTION_HMAC_ACTIVE_KEY must be at least 32 UTF-8 bytes.")
            if self.worker_env == "production":
                lowered = secret.lower()
                if "change_me" in lowered or "placeholder" in lowered:
                    raise ValueError(
                        "INGESTION_HMAC_ACTIVE_KEY must not use placeholder values in production."
                    )
            if self.ingestion_heartbeat_interval_seconds > self.ingestion_lease_ttl_seconds / 4.0:
                raise ValueError(
                    "INGESTION_HEARTBEAT_INTERVAL_SECONDS must be <= "
                    "INGESTION_LEASE_TTL_SECONDS / 4."
                )
            idle_seconds = self.redis_pending_idle_timeout_ms / 1000.0
            worst_case_seconds = (
                self.ingestion_processing_timeout_seconds
                + self.ingestion_shutdown_grace_seconds
                + self.ingestion_http_timeout_seconds
            )
            if worst_case_seconds >= idle_seconds:
                raise ValueError(
                    "INGESTION_PROCESSING_TIMEOUT_SECONDS + INGESTION_SHUTDOWN_GRACE_SECONDS + "
                    "INGESTION_HTTP_TIMEOUT_SECONDS must be strictly less than "
                    "REDIS_PENDING_IDLE_TIMEOUT_MS / 1000."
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
