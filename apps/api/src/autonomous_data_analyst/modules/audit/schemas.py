"""Strict Pydantic contracts and action catalog for audit events (FR-083, SEC-019)."""

import math
import re
from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from autonomous_data_analyst.modules.audit.hashing import serialize_metadata_canonical

MetadataValue = str | int | float | bool | None

MAX_METADATA_KEYS = 16
MAX_METADATA_VALUE_LENGTH = 128
MAX_METADATA_BYTES = 4096

_ACTION_TYPE_RE = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+){1,4}$")
_RESOURCE_TYPE_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")
_METADATA_KEY_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_JWT_LIKE_RE = re.compile(r"^[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}$")
_IPV4_RE = re.compile(r"^\d{1,3}(?:\.\d{1,3}){3}$")

_FORBIDDEN_METADATA_KEY_FRAGMENTS = (
    "password",
    "secret",
    "token",
    "cookie",
    "csrf",
    "authorization",
    "api_key",
    "signing_key",
    "private_key",
    "credential",
    "email",
    "raw_ip",
    "client_ip",
    "ip_address",
    "request_body",
    "raw_body",
    "dataset",
    "sql_result",
    "passwd",
)


class AuditStatus(StrEnum):
    """Approved audit event outcome vocabulary (FR-083)."""

    ALLOWED = "allowed"
    BLOCKED = "blocked"
    FAILED = "failed"


class AuditAction(StrEnum):
    """Stable action names currently integrated in TASK 1.10.

    Future modules (File Analyst, SQL execution) are reserved in docs/42 and NOT
    yet integrated.
    """

    AUTH_REGISTRATION_SUCCEEDED = "auth.registration.succeeded"
    AUTH_LOGIN_SUCCEEDED = "auth.login.succeeded"
    AUTH_LOGIN_FAILED = "auth.login.failed"
    AUTH_LOGOUT_SUCCEEDED = "auth.logout.succeeded"
    AUTH_REFRESH_SUCCEEDED = "auth.refresh.succeeded"
    AUTH_REFRESH_REPLAY_DETECTED = "auth.refresh.replay_detected"
    AUTH_RATE_LIMIT_EXCEEDED = "auth.rate_limit.exceeded"
    WORKSPACE_ACCESS_DENIED = "workspace.access.denied"
    DATASET_INGESTION_REQUESTED = "dataset.ingestion.requested"
    DATASET_INGESTION_COMPLETED = "dataset.ingestion.completed"
    DATASET_INGESTION_FAILED = "dataset.ingestion.failed"


class AuditEventInput(BaseModel):
    """Validated, privacy-safe input passed to ``AuditService.record_event()``."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    action_type: str = Field(..., min_length=3, max_length=64)
    resource_type: str = Field(..., min_length=2, max_length=64)
    resource_id: str | None = Field(default=None, max_length=128)
    status: AuditStatus
    actor_user_id: UUID | None = None
    workspace_id: UUID | None = None
    trace_id: str | None = Field(default=None, max_length=128)
    metadata: dict[str, MetadataValue] = Field(default_factory=dict)

    @field_validator("action_type")
    @classmethod
    def validate_action_type(cls, value: str) -> str:
        if not _ACTION_TYPE_RE.fullmatch(value):
            raise ValueError("Invalid audit action_type format.")
        return value

    @field_validator("resource_type")
    @classmethod
    def validate_resource_type(cls, value: str) -> str:
        if not _RESOURCE_TYPE_RE.fullmatch(value):
            raise ValueError("Invalid audit resource_type format.")
        return value

    @field_validator("resource_id")
    @classmethod
    def validate_resource_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("resource_id must not be blank.")
        if "@" in cleaned or _JWT_LIKE_RE.fullmatch(cleaned) or _IPV4_RE.fullmatch(cleaned):
            raise ValueError("resource_id must not contain email, token, or IP values.")
        return cleaned

    @field_validator("trace_id")
    @classmethod
    def validate_trace_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None

    @field_validator("metadata")
    @classmethod
    def validate_metadata(cls, value: dict[str, MetadataValue]) -> dict[str, MetadataValue]:
        if len(value) > MAX_METADATA_KEYS:
            raise ValueError(f"Audit metadata exceeds maximum of {MAX_METADATA_KEYS} keys.")

        sanitized: dict[str, MetadataValue] = {}
        for key, item in value.items():
            if not _METADATA_KEY_RE.fullmatch(key):
                raise ValueError(f"Invalid audit metadata key: {key!r}.")
            lower_key = key.lower()
            if any(frag in lower_key for frag in _FORBIDDEN_METADATA_KEY_FRAGMENTS):
                raise ValueError(f"Forbidden sensitive metadata key: {key!r}.")
            if item is not None and not isinstance(item, (str, int, float, bool)):
                raise ValueError("Audit metadata values must be flat JSON scalars.")
            if isinstance(item, float) and not math.isfinite(item):
                raise ValueError(f"Audit metadata value for {key!r} must be a finite number.")
            if isinstance(item, str):
                if len(item) > MAX_METADATA_VALUE_LENGTH:
                    raise ValueError(f"Audit metadata value for {key!r} exceeds max length.")
                if "@" in item or _JWT_LIKE_RE.fullmatch(item) or _IPV4_RE.fullmatch(item):
                    raise ValueError(
                        f"Audit metadata value for {key!r} must not contain email, token, or IP."
                    )
            sanitized[key] = item

        encoded_size = len(serialize_metadata_canonical(sanitized).encode("utf-8"))
        if encoded_size > MAX_METADATA_BYTES:
            raise ValueError(f"Audit metadata exceeds maximum size of {MAX_METADATA_BYTES} bytes.")
        return sanitized
