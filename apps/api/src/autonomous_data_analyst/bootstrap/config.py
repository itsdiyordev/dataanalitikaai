"""Centralized application settings backed by Pydantic Settings."""

from enum import StrEnum
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from sqlalchemy.engine import make_url


class AppEnv(StrEnum):
    """Supported application runtime environments."""

    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class Settings(BaseSettings):
    """Validated foundation configuration loaded from environment variables.

    Future-phase integrations (PostgreSQL, Redis, JWT, Storage, LLM) are
    intentionally excluded from TASK 1.3 and will be added in their own tasks.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    app_name: str = Field(
        default="Autonomous AI Data Analyst Platform",
        alias="APP_NAME",
        min_length=1,
        max_length=120,
    )
    app_env: AppEnv = Field(default=AppEnv.DEVELOPMENT, alias="APP_ENV")
    app_debug: bool = Field(default=False, alias="APP_DEBUG")
    app_default_locale: Literal["en", "ru"] = Field(default="en", alias="APP_DEFAULT_LOCALE")

    api_host: str = Field(default="127.0.0.1", alias="API_HOST", min_length=1)
    api_port: int = Field(default=8000, alias="API_PORT", ge=1, le=65535)
    api_cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["http://localhost:3000"],
        alias="API_CORS_ORIGINS",
    )
    api_cors_allow_credentials: bool = Field(default=True, alias="API_CORS_ALLOW_CREDENTIALS")

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        alias="LOG_LEVEL",
    )
    trace_id_header: str = Field(
        default="X-Request-Id",
        alias="TRACE_ID_HEADER",
        min_length=1,
        max_length=64,
    )
    trace_id_max_length: int = Field(
        default=64,
        alias="TRACE_ID_MAX_LENGTH",
        ge=16,
        le=128,
    )
    openapi_enabled: bool | None = Field(default=None, alias="OPENAPI_ENABLED")

    # PostgreSQL / SQLAlchemy 2.1 async database configuration (TASK 1.5)
    database_url: SecretStr | None = Field(default=None, alias="DATABASE_URL")
    db_pool_size: int = Field(default=5, alias="DB_POOL_SIZE", ge=1, le=100)
    db_max_overflow: int = Field(default=5, alias="DB_MAX_OVERFLOW", ge=0, le=100)
    db_pool_timeout: float = Field(default=30.0, alias="DB_POOL_TIMEOUT", gt=0, le=300)
    db_pool_recycle: int = Field(default=1800, alias="DB_POOL_RECYCLE", ge=60, le=86400)
    db_pool_pre_ping: bool = Field(default=True, alias="DB_POOL_PRE_PING")
    db_connect_timeout_seconds: int = Field(
        default=5, alias="DB_CONNECT_TIMEOUT_SECONDS", ge=1, le=60
    )
    db_statement_timeout_ms: int = Field(
        default=15000, alias="DB_STATEMENT_TIMEOUT_MS", ge=1000, le=300000
    )

    # Redis infrastructure configuration (TASK 1.7, ADR-003)
    redis_url: SecretStr | None = Field(default=None, alias="REDIS_URL")
    redis_connect_timeout_seconds: float = Field(
        default=5.0, alias="REDIS_CONNECT_TIMEOUT_SECONDS", gt=0, le=60
    )
    redis_socket_timeout_seconds: float = Field(
        default=5.0, alias="REDIS_SOCKET_TIMEOUT_SECONDS", gt=0, le=60
    )
    redis_healthcheck_timeout_seconds: float = Field(
        default=3.0, alias="REDIS_HEALTHCHECK_TIMEOUT_SECONDS", gt=0, le=30
    )

    # Authentication foundation configuration (TASK 1.8, OD-002 / ADR-002)
    jwt_signing_key: SecretStr | None = Field(default=None, alias="JWT_SIGNING_KEY")
    jwt_algorithm: Literal["HS256", "HS384", "HS512"] = Field(
        default="HS256", alias="JWT_ALGORITHM"
    )
    jwt_issuer: str = Field(
        default="https://api.autonomous-analyst.local",
        alias="JWT_ISSUER",
        min_length=1,
        max_length=255,
    )
    jwt_audience: str = Field(
        default="autonomous-analyst-api",
        alias="JWT_AUDIENCE",
        min_length=1,
        max_length=255,
    )
    jwt_access_ttl_seconds: int = Field(
        default=600,
        alias="JWT_ACCESS_TTL_SECONDS",
        ge=60,
        le=3600,
    )
    refresh_token_idle_ttl_seconds: int = Field(
        default=604_800,  # 7 days
        alias="REFRESH_TOKEN_IDLE_TTL_SECONDS",
        ge=300,
        le=2_592_000,
    )
    refresh_token_absolute_ttl_seconds: int = Field(
        default=2_592_000,  # 30 days
        alias="REFRESH_TOKEN_ABSOLUTE_TTL_SECONDS",
        ge=300,
        le=7_776_000,
    )
    auth_cookie_secure: bool = Field(default=False, alias="AUTH_COOKIE_SECURE")
    auth_cookie_samesite: Literal["lax", "strict", "none"] = Field(
        default="lax", alias="AUTH_COOKIE_SAMESITE"
    )
    auth_cookie_path: str = Field(
        default="/api/v1/auth",
        alias="AUTH_COOKIE_PATH",
        min_length=1,
        max_length=128,
    )
    auth_refresh_cookie_name: str = Field(
        default="ada_refresh_token",
        alias="AUTH_REFRESH_COOKIE_NAME",
        min_length=1,
        max_length=64,
    )
    auth_csrf_cookie_name: str = Field(
        default="ada_csrf_token",
        alias="AUTH_CSRF_COOKIE_NAME",
        min_length=1,
        max_length=64,
    )
    auth_csrf_header_name: str = Field(
        default="X-CSRF-Token",
        alias="AUTH_CSRF_HEADER_NAME",
        min_length=1,
        max_length=64,
    )
    auth_require_origin_header: bool = Field(default=True, alias="AUTH_REQUIRE_ORIGIN_HEADER")
    auth_argon2_memory_cost_kib: int = Field(
        default=19_456,  # OWASP minimum 19 MiB
        alias="AUTH_ARGON2_MEMORY_COST_KIB",
        ge=19_456,
        le=262_144,
    )
    auth_argon2_time_cost: int = Field(
        default=2,
        alias="AUTH_ARGON2_TIME_COST",
        ge=2,
        le=10,
    )
    auth_argon2_parallelism: int = Field(
        default=1,
        alias="AUTH_ARGON2_PARALLELISM",
        ge=1,
        le=8,
    )
    auth_password_min_length: int = Field(
        default=15,
        alias="AUTH_PASSWORD_MIN_LENGTH",
        ge=15,
        le=128,
    )
    auth_password_max_length: int = Field(
        default=256,
        alias="AUTH_PASSWORD_MAX_LENGTH",
        ge=64,
        le=1024,
    )
    auth_rate_limit_window_seconds: int = Field(
        default=300,
        alias="AUTH_RATE_LIMIT_WINDOW_SECONDS",
        ge=30,
        le=3600,
    )
    auth_login_rate_limit_per_ip: int = Field(
        default=20,
        alias="AUTH_LOGIN_RATE_LIMIT_PER_IP",
        ge=1,
        le=1000,
    )
    auth_login_rate_limit_per_account: int = Field(
        default=10,
        alias="AUTH_LOGIN_RATE_LIMIT_PER_ACCOUNT",
        ge=1,
        le=1000,
    )
    auth_register_rate_limit_per_ip: int = Field(
        default=10,
        alias="AUTH_REGISTER_RATE_LIMIT_PER_IP",
        ge=1,
        le=1000,
    )
    auth_rate_limit_hmac_key: SecretStr | None = Field(
        default=None, alias="AUTH_RATE_LIMIT_HMAC_KEY"
    )
    auth_rate_limit_fail_closed: bool | None = Field(
        default=None, alias="AUTH_RATE_LIMIT_FAIL_CLOSED"
    )

    @field_validator("auth_rate_limit_hmac_key", mode="before")
    @classmethod
    def validate_rate_limit_hmac_key(cls, value: object) -> object:
        """Reject short (<32 byte) HMAC keys when explicitly configured."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        stripped = raw.strip()
        if not stripped:
            return None
        if len(stripped.encode("utf-8")) < 32:
            raise ValueError("AUTH_RATE_LIMIT_HMAC_KEY must be at least 32 bytes.")
        return stripped

    @field_validator("jwt_signing_key", mode="before")
    @classmethod
    def validate_jwt_signing_key(cls, value: object) -> object:
        """Reject empty or weak (<32 byte) signing keys when supplied."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        stripped = raw.strip()
        if not stripped:
            return None
        if len(stripped.encode("utf-8")) < 32:
            raise ValueError("JWT_SIGNING_KEY must be at least 32 bytes.")
        return stripped

    @field_validator("auth_cookie_path")
    @classmethod
    def validate_auth_cookie_path(cls, value: str) -> str:
        """Require cookie path to start with '/' without whitespace."""
        stripped = value.strip()
        if not stripped.startswith("/") or any(ch.isspace() for ch in stripped):
            raise ValueError("AUTH_COOKIE_PATH must start with '/' and contain no whitespace.")
        return stripped

    @field_validator("redis_url", mode="before")
    @classmethod
    def validate_redis_url(cls, value: object) -> object:
        """Require explicit ``redis://`` or ``rediss://`` URL with a host when configured."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        stripped = raw.strip()
        if not stripped:
            return None
        try:
            parsed = urlsplit(stripped)
        except Exception as exc:
            raise ValueError("REDIS_URL is not a valid URL.") from exc
        if parsed.scheme not in {"redis", "rediss"}:
            raise ValueError("REDIS_URL must use the 'redis://' or 'rediss://' scheme.")
        if not parsed.hostname:
            raise ValueError("REDIS_URL must include a hostname.")
        return stripped

    # Local object storage foundation configuration (TASK 1.6, ADR-005)
    storage_backend: Literal["local"] = Field(default="local", alias="STORAGE_BACKEND")
    storage_local_root: str = Field(
        default="app_storage",
        alias="STORAGE_LOCAL_ROOT",
        min_length=1,
        max_length=512,
    )
    storage_max_object_size_bytes: int = Field(
        default=104_857_600,
        alias="STORAGE_MAX_OBJECT_SIZE_BYTES",
        ge=1,
        le=10_737_418_240,
    )
    storage_temp_ttl_seconds: int = Field(
        default=3600,
        alias="STORAGE_TEMP_TTL_SECONDS",
        ge=60,
        le=604_800,
    )
    storage_chunk_size_bytes: int = Field(
        default=1_048_576,
        alias="STORAGE_CHUNK_SIZE_BYTES",
        ge=4096,
        le=16_777_216,
    )

    # Secure Dataset Upload API configuration (TASK 2.2)
    # Note: max file size reuses STORAGE_MAX_OBJECT_SIZE_BYTES (100 MB default, FR-012 / OD-007).
    upload_multipart_overhead_bytes: int = Field(
        default=1_048_576,  # 1 MiB multipart framing overhead above max file size
        alias="UPLOAD_MULTIPART_OVERHEAD_BYTES",
        ge=65_536,
        le=16_777_216,
    )
    upload_max_field_size_bytes: int = Field(
        default=16_384,  # 16 KiB max non-file form field (covers 4000 UTF-8 chars)
        alias="UPLOAD_MAX_FIELD_SIZE_BYTES",
        ge=1024,
        le=1_048_576,
    )
    upload_max_global_concurrent: int = Field(
        default=16,  # Process-wide pre-parse multipart admission limit
        alias="UPLOAD_MAX_GLOBAL_CONCURRENT",
        ge=1,
        le=256,
    )
    upload_rate_limit_window_seconds: int = Field(
        default=300,
        alias="UPLOAD_RATE_LIMIT_WINDOW_SECONDS",
        ge=30,
        le=3600,
    )
    upload_rate_limit_per_workspace: int = Field(
        default=30,
        alias="UPLOAD_RATE_LIMIT_PER_WORKSPACE",
        ge=1,
        le=1000,
    )
    upload_idempotency_stale_seconds: int = Field(
        default=600,
        alias="UPLOAD_IDEMPOTENCY_STALE_SECONDS",
        ge=30,
        le=86_400,
    )
    upload_lease_renew_interval_seconds: float | None = Field(
        default=None,  # Defaults to max(0.05, stale_seconds / 3.0)
        alias="UPLOAD_LEASE_RENEW_INTERVAL_SECONDS",
        ge=0.05,
        le=300.0,
    )
    upload_verify_lock_timeout_ms: int = Field(
        default=5000,  # Bounded lock_timeout when verifying ambiguous COMMIT
        alias="UPLOAD_VERIFY_LOCK_TIMEOUT_MS",
        ge=100,
        le=60_000,
    )
    upload_max_concurrent_per_workspace: int = Field(
        default=4,
        alias="UPLOAD_MAX_CONCURRENT_PER_WORKSPACE",
        ge=1,
        le=64,
    )

    # Asynchronous Dataset Ingestion Pipeline configuration (TASK 2.4, ING-DEC-01..06)
    ingestion_dispatch_enabled: bool = Field(
        default=True,
        alias="INGESTION_DISPATCH_ENABLED",
    )
    ingestion_internal_enabled: bool = Field(
        default=False,
        alias="INGESTION_INTERNAL_ENABLED",
    )
    ingestion_hmac_active_key_id: str | None = Field(
        default=None,
        alias="INGESTION_HMAC_ACTIVE_KEY_ID",
    )
    ingestion_hmac_keyring_json: SecretStr | None = Field(
        default=None,
        alias="INGESTION_HMAC_KEYRING_JSON",
    )
    ingestion_capability_active_key_id: str | None = Field(
        default=None,
        alias="INGESTION_CAPABILITY_ACTIVE_KEY_ID",
    )
    ingestion_capability_keyring_json: SecretStr | None = Field(
        default=None,
        alias="INGESTION_CAPABILITY_KEYRING_JSON",
    )
    ingestion_max_attempts: int = Field(
        default=3,
        alias="INGESTION_MAX_ATTEMPTS",
        ge=1,
        le=20,
    )
    ingestion_max_total_generations: int = Field(
        default=10,
        alias="INGESTION_MAX_TOTAL_GENERATIONS",
        ge=1,
        le=100,
    )
    ingestion_lease_ttl_seconds: int = Field(
        default=60,
        alias="INGESTION_LEASE_TTL_SECONDS",
        ge=15,
        le=600,
    )
    ingestion_backoff_base_seconds: float = Field(
        default=15.0,
        alias="INGESTION_BACKOFF_BASE_SECONDS",
        gt=0,
        le=3600.0,
    )
    ingestion_backoff_max_seconds: float = Field(
        default=240.0,
        alias="INGESTION_BACKOFF_MAX_SECONDS",
        gt=0,
        le=86_400.0,
    )
    ingestion_backoff_jitter_ratio: float = Field(
        default=0.20,
        alias="INGESTION_BACKOFF_JITTER_RATIO",
        ge=0.0,
        le=0.50,
    )
    ingestion_max_parquet_output_bytes: int = Field(
        default=536_870_912,  # 512 MiB (matches tabular_processing limit)
        alias="INGESTION_MAX_PARQUET_OUTPUT_BYTES",
        ge=1024,
        le=10_737_418_240,
    )
    ingestion_reaper_stuck_uploaded_grace_seconds: int = Field(
        default=300,
        alias="INGESTION_REAPER_STUCK_UPLOADED_GRACE_SECONDS",
        ge=1,
        le=86_400,
    )
    ingestion_reaper_enabled: bool = Field(
        default=False,
        alias="INGESTION_REAPER_ENABLED",
    )
    ingestion_reaper_interval_seconds: float = Field(
        default=15.0,
        alias="INGESTION_REAPER_INTERVAL_SECONDS",
        ge=0.1,
        le=3600.0,
    )

    @field_validator("storage_local_root")
    @classmethod
    def validate_storage_local_root(cls, value: str) -> str:
        """Reject unsafe or web-exposed directories for local object storage."""
        stripped = value.strip()
        if not stripped or "\x00" in stripped:
            raise ValueError("STORAGE_LOCAL_ROOT must be a non-empty valid directory path.")
        candidate = Path(stripped)
        if any(part.lower() == ".git" for part in candidate.parts):
            raise ValueError("STORAGE_LOCAL_ROOT must not point inside a .git directory.")
        resolved = candidate.resolve(strict=False)
        lowered_parts = tuple(part.lower() for part in resolved.parts)
        forbidden_sequences: tuple[tuple[str, ...], ...] = (
            ("apps", "web", "public"),
            ("apps", "web", "src"),
            ("apps", "api", "src"),
            ("web", "public"),
        )
        for seq in forbidden_sequences:
            seq_len = len(seq)
            for idx in range(len(lowered_parts) - seq_len + 1):
                if lowered_parts[idx : idx + seq_len] == seq:
                    raise ValueError(
                        "STORAGE_LOCAL_ROOT must not point inside frontend public or source dirs."
                    )
        return stripped

    @field_validator("database_url", mode="before")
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
            raise ValueError("DATABASE_URL is not a valid SQLAlchemy URL.") from exc
        if parsed.drivername != "postgresql+psycopg":
            raise ValueError("DATABASE_URL must use the 'postgresql+psycopg://' dialect.")
        if not parsed.host or not parsed.database:
            raise ValueError("DATABASE_URL must include both host and database name.")
        return stripped

    @field_validator("api_cors_origins", mode="before")
    @classmethod
    def parse_cors_origins(cls, value: object) -> list[str]:
        """Parse comma-separated or list CORS origins into normalized strings."""
        raw_items: list[str]
        if isinstance(value, str):
            raw_items = [item.strip() for item in value.split(",") if item.strip()]
        elif isinstance(value, list):
            raw_items = [str(item).strip() for item in value if str(item).strip()]
        else:
            raise ValueError("API_CORS_ORIGINS must be a comma-separated string or list.")

        normalized: list[str] = []
        for origin in raw_items:
            if origin == "*":
                normalized.append(origin)
                continue
            cleaned = origin.rstrip("/")
            parsed = urlsplit(cleaned)
            if parsed.scheme not in {"http", "https"} or not parsed.netloc:
                raise ValueError(f"Invalid CORS origin URL: {origin!r}")
            normalized.append(f"{parsed.scheme}://{parsed.netloc}")
        return normalized

    @field_validator("log_level", mode="before")
    @classmethod
    def normalize_log_level(cls, value: object) -> object:
        """Normalize log level to uppercase."""
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("trace_id_header")
    @classmethod
    def validate_trace_header(cls, value: str) -> str:
        """Ensure the configured trace header contains valid HTTP header token characters."""
        stripped = value.strip()
        if not stripped or any(ch.isspace() or ch == ":" for ch in stripped):
            raise ValueError("TRACE_ID_HEADER must be a valid HTTP header name.")
        return stripped

    @model_validator(mode="after")
    def validate_security_invariants(self) -> "Settings":
        """Enforce safe defaults across environments."""
        if self.refresh_token_idle_ttl_seconds > self.refresh_token_absolute_ttl_seconds:
            raise ValueError(
                "REFRESH_TOKEN_IDLE_TTL_SECONDS must not exceed REFRESH_TOKEN_ABSOLUTE_TTL_SECONDS."
            )
        if (
            self.upload_lease_renew_interval_seconds is not None
            and self.upload_lease_renew_interval_seconds
            > self.upload_idempotency_stale_seconds / 2.0
        ):
            raise ValueError(
                "UPLOAD_LEASE_RENEW_INTERVAL_SECONDS must be at most half of "
                "UPLOAD_IDEMPOTENCY_STALE_SECONDS so active leases renew safely before expiry."
            )
        if self.auth_password_min_length > self.auth_password_max_length:
            raise ValueError("AUTH_PASSWORD_MIN_LENGTH must not exceed AUTH_PASSWORD_MAX_LENGTH.")
        if self.auth_cookie_samesite == "none" and not self.auth_cookie_secure:
            raise ValueError("AUTH_COOKIE_SECURE must be true when AUTH_COOKIE_SAMESITE='none'.")
        if self.app_env is AppEnv.PRODUCTION:
            if self.app_debug:
                raise ValueError("APP_DEBUG must be false in production.")
            if not self.api_cors_origins:
                raise ValueError("API_CORS_ORIGINS must define explicit origins in production.")
            if any(not origin.startswith("https://") for origin in self.api_cors_origins):
                raise ValueError("API_CORS_ORIGINS must use https:// in production.")
            if self.jwt_signing_key is None:
                raise ValueError("JWT_SIGNING_KEY is required in production.")
            key_lower = self.jwt_signing_key.get_secret_value().lower()
            if "change_me" in key_lower or "placeholder" in key_lower:
                raise ValueError("JWT_SIGNING_KEY must not use a placeholder value in production.")
            if not self.auth_cookie_secure:
                raise ValueError("AUTH_COOKIE_SECURE must be true in production.")
            if self.auth_rate_limit_hmac_key is None:
                raise ValueError("AUTH_RATE_LIMIT_HMAC_KEY is required in production.")
            rl_key_lower = self.auth_rate_limit_hmac_key.get_secret_value().lower()
            if "change_me" in rl_key_lower or "placeholder" in rl_key_lower:
                raise ValueError(
                    "AUTH_RATE_LIMIT_HMAC_KEY must not use a placeholder value in production."
                )
        if self.api_cors_allow_credentials and "*" in self.api_cors_origins:
            raise ValueError(
                "Wildcard CORS origin '*' cannot be used when API_CORS_ALLOW_CREDENTIALS is true."
            )
        if self.ingestion_backoff_max_seconds < self.ingestion_backoff_base_seconds:
            raise ValueError(
                "INGESTION_BACKOFF_MAX_SECONDS must be >= INGESTION_BACKOFF_BASE_SECONDS."
            )
        if self.ingestion_max_total_generations < self.ingestion_max_attempts:
            raise ValueError("INGESTION_MAX_TOTAL_GENERATIONS must be >= INGESTION_MAX_ATTEMPTS.")
        if self.ingestion_lease_ttl_seconds * 1000 <= self.db_statement_timeout_ms:
            raise ValueError("INGESTION_LEASE_TTL_SECONDS must exceed DB_STATEMENT_TIMEOUT_MS.")
        if self.ingestion_internal_enabled:
            from autonomous_data_analyst.modules.datasets.ingestion_auth import (
                parse_and_validate_keyring,
            )

            if (
                not self.ingestion_hmac_active_key_id
                or self.ingestion_hmac_keyring_json is None
                or not self.ingestion_capability_active_key_id
                or self.ingestion_capability_keyring_json is None
            ):
                raise ValueError(
                    "INGESTION_HMAC_* and INGESTION_CAPABILITY_* keyrings and active key IDs "
                    "are required when INGESTION_INTERNAL_ENABLED=true."
                )
            forbid_ph = self.app_env is AppEnv.PRODUCTION
            svc_ring = parse_and_validate_keyring(
                self.ingestion_hmac_keyring_json.get_secret_value(),
                self.ingestion_hmac_active_key_id,
                env_label="INGESTION_HMAC_KEYRING_JSON",
                forbid_placeholder=forbid_ph,
            )
            cap_ring = parse_and_validate_keyring(
                self.ingestion_capability_keyring_json.get_secret_value(),
                self.ingestion_capability_active_key_id,
                env_label="INGESTION_CAPABILITY_KEYRING_JSON",
                forbid_placeholder=forbid_ph,
            )
            all_ingestion_secrets = set(svc_ring.values()) | set(cap_ring.values())
            if set(svc_ring.values()) & set(cap_ring.values()):
                raise ValueError(
                    "INGESTION_HMAC_KEYRING_JSON and INGESTION_CAPABILITY_KEYRING_JSON "
                    "must use strictly distinct secrets."
                )
            if (
                self.jwt_signing_key is not None
                and self.jwt_signing_key.get_secret_value() in all_ingestion_secrets
            ):
                raise ValueError(
                    "Ingestion HMAC/capability secrets must not reuse JWT_SIGNING_KEY."
                )
            if (
                self.auth_rate_limit_hmac_key is not None
                and self.auth_rate_limit_hmac_key.get_secret_value() in all_ingestion_secrets
            ):
                raise ValueError(
                    "Ingestion HMAC/capability secrets must not reuse AUTH_RATE_LIMIT_HMAC_KEY."
                )
        return self

    @property
    def rate_limit_fail_closed(self) -> bool:
        """Fail closed on Redis rate-limit outages in production by default."""
        if self.auth_rate_limit_fail_closed is not None:
            return self.auth_rate_limit_fail_closed
        return self.app_env is AppEnv.PRODUCTION

    @property
    def docs_enabled(self) -> bool:
        """Determine whether OpenAPI/Swagger documentation endpoints are exposed."""
        if self.openapi_enabled is not None:
            return self.openapi_enabled
        return self.app_env is not AppEnv.PRODUCTION


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached process-level settings instance."""
    return Settings()
