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
        if self.app_env is AppEnv.PRODUCTION and self.app_debug:
            raise ValueError("APP_DEBUG must be false in production.")
        if self.api_cors_allow_credentials and "*" in self.api_cors_origins:
            raise ValueError(
                "Wildcard CORS origin '*' cannot be used when API_CORS_ALLOW_CREDENTIALS is true."
            )
        if not self.api_cors_origins and self.app_env is AppEnv.PRODUCTION:
            raise ValueError("API_CORS_ORIGINS must define explicit origins in production.")
        return self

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
