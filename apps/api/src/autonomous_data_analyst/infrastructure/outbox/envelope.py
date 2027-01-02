"""Versioned, strictly validated Transactional Outbox event envelope (ADR-003)."""

import json
import re
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_OUTBOX_PAYLOAD_BYTES = 65_536  # 64 KiB: metadata & references only, never datasets/blobs.
MAX_OUTBOX_PAYLOAD_DEPTH = 8

_EVENT_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
_SCHEMA_VERSION_PATTERN = re.compile(r"^\d+\.\d+(\.\d+)?$")
_AGGREGATE_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_CORRELATION_ID_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


def _check_json_depth(value: Any, *, current_depth: int = 0) -> None:
    """Reject excessively nested JSON structures."""
    if current_depth > MAX_OUTBOX_PAYLOAD_DEPTH:
        raise ValueError(f"Outbox payload nesting depth exceeds {MAX_OUTBOX_PAYLOAD_DEPTH}.")
    if isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise ValueError("Outbox payload keys must be strings.")
            _check_json_depth(v, current_depth=current_depth + 1)
    elif isinstance(value, list):
        for item in value:
            _check_json_depth(item, current_depth=current_depth + 1)
    elif value is not None and not isinstance(value, (str, int, float, bool)):
        raise ValueError("Outbox payload must contain only standard JSON-serializable values.")


class OutboxEventEnvelope(BaseModel):
    """Immutable, versioned envelope stored in ``outbox_events``.

    Independent of FastAPI request objects and SQLAlchemy models.
    Payloads MUST contain only lightweight references/metadata — never raw
    datasets, file contents, credentials, tokens, or unnecessary PII.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: UUID = Field(default_factory=uuid4)
    event_type: str = Field(..., min_length=3, max_length=128)
    schema_version: str = Field(default="1.0", min_length=3, max_length=32)
    aggregate_type: str = Field(..., min_length=1, max_length=64)
    aggregate_id: UUID
    payload: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str | None = Field(default=None, max_length=128)
    idempotency_key: str | None = Field(default=None, max_length=255)
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    available_at: datetime | None = Field(default=None)

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, value: str) -> str:
        if not _EVENT_TYPE_PATTERN.fullmatch(value):
            raise ValueError(
                "event_type must be dot-separated lowercase identifiers (e.g. 'dataset.created')."
            )
        return value

    @field_validator("schema_version")
    @classmethod
    def validate_schema_version(cls, value: str) -> str:
        if not _SCHEMA_VERSION_PATTERN.fullmatch(value):
            raise ValueError("schema_version must match 'MAJOR.MINOR' or 'MAJOR.MINOR.PATCH'.")
        return value

    @field_validator("aggregate_type")
    @classmethod
    def validate_aggregate_type(cls, value: str) -> str:
        if not _AGGREGATE_TYPE_PATTERN.fullmatch(value):
            raise ValueError("aggregate_type must be a lowercase identifier (max 64 chars).")
        return value

    @field_validator("correlation_id")
    @classmethod
    def validate_correlation_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            return None
        if not _CORRELATION_ID_PATTERN.fullmatch(cleaned):
            raise ValueError("correlation_id contains invalid characters or exceeds length limit.")
        return cleaned

    @field_validator("idempotency_key")
    @classmethod
    def validate_idempotency_key(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if "\x00" in value or any(ord(ch) < 0x20 for ch in value):
            raise ValueError("idempotency_key must not contain control characters.")
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("idempotency_key must not be blank when supplied.")
        return cleaned

    @field_validator("created_at")
    @classmethod
    def validate_created_at_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("created_at must be timezone-aware (UTC).")
        return value.astimezone(UTC)

    @field_validator("available_at")
    @classmethod
    def validate_available_at_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("available_at must be timezone-aware (UTC).")
        return value.astimezone(UTC)

    @field_validator("payload")
    @classmethod
    def validate_payload_json(cls, value: dict[str, Any]) -> dict[str, Any]:
        _check_json_depth(value, current_depth=0)
        try:
            encoded = json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True)
        except (TypeError, ValueError) as exc:
            raise ValueError("Outbox payload must be strictly JSON-serializable.") from exc
        if len(encoded.encode("utf-8")) > MAX_OUTBOX_PAYLOAD_BYTES:
            raise ValueError(
                f"Outbox payload serialized size exceeds {MAX_OUTBOX_PAYLOAD_BYTES} bytes."
            )
        return value

    def serialized_payload_json(self) -> str:
        """Return deterministic compact JSON representation of ``payload``."""
        return json.dumps(self.payload, allow_nan=False, separators=(",", ":"), sort_keys=True)
