"""Canonical v1 JSON transport envelope handed off to Taskiq Workers.

Matches ``packages/contracts/schemas/outbox_transport_envelope.v1.json``.
Contains metadata and references only — never datasets, secrets, or DB URLs.
"""

import json
import re
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from outbox_dispatcher.models import ClaimedOutboxEvent

MAX_TRANSPORT_PAYLOAD_BYTES = 65_536

_EVENT_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
_SCHEMA_VERSION_PATTERN = re.compile(r"^\d+\.\d+(\.\d+)?$")
_AGGREGATE_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_CORRELATION_ID_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


class OutboxTransportEnvelope(BaseModel):
    """Strict, versioned transport envelope preserved across retry attempts."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    outbox_event_id: UUID
    event_type: str = Field(..., min_length=3, max_length=128)
    schema_version: str = Field(..., min_length=3, max_length=32)
    aggregate_type: str = Field(..., min_length=1, max_length=64)
    aggregate_id: UUID
    created_at: datetime
    correlation_id: str | None = Field(default=None, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_type")
    @classmethod
    def check_event_type(cls, value: str) -> str:
        if not _EVENT_TYPE_PATTERN.fullmatch(value):
            raise ValueError("Invalid event_type.")
        return value

    @field_validator("schema_version")
    @classmethod
    def check_schema_version(cls, value: str) -> str:
        if not _SCHEMA_VERSION_PATTERN.fullmatch(value):
            raise ValueError("Invalid schema_version.")
        return value

    @field_validator("aggregate_type")
    @classmethod
    def check_aggregate_type(cls, value: str) -> str:
        if not _AGGREGATE_TYPE_PATTERN.fullmatch(value):
            raise ValueError("Invalid aggregate_type.")
        return value

    @field_validator("correlation_id")
    @classmethod
    def check_correlation_id(cls, value: str | None) -> str | None:
        if value is not None and not _CORRELATION_ID_PATTERN.fullmatch(value):
            raise ValueError("Invalid correlation_id.")
        return value

    @field_validator("created_at")
    @classmethod
    def check_created_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("created_at must be timezone-aware.")
        return value.astimezone(UTC)

    @field_validator("payload")
    @classmethod
    def check_payload(cls, value: dict[str, Any]) -> dict[str, Any]:
        encoded = json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True)
        if len(encoded.encode("utf-8")) > MAX_TRANSPORT_PAYLOAD_BYTES:
            raise ValueError("Transport payload exceeds maximum allowed size.")
        return value


def to_transport_envelope(event: ClaimedOutboxEvent) -> OutboxTransportEnvelope:
    """Validate and convert a claimed Outbox row to the canonical v1 transport envelope."""
    return OutboxTransportEnvelope(
        outbox_event_id=event.id,
        event_type=event.event_type,
        schema_version=event.schema_version,
        aggregate_type=event.aggregate_type,
        aggregate_id=event.aggregate_id,
        created_at=event.created_at,
        correlation_id=event.correlation_id,
        payload=event.payload,
    )
