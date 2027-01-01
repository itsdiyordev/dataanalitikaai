"""Harmless infrastructure diagnostic & transport probe tasks (no DB/Storage/LLM/user data)."""

import logging
import re
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from taskiq_worker.broker import broker

logger = logging.getLogger("taskiq_worker.tasks.diagnostics")

_CORRELATION_ID_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")
_EVENT_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
_SCHEMA_VERSION_PATTERN = re.compile(r"^\d+\.\d+(\.\d+)?$")
_AGGREGATE_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_ENVELOPE_CORR_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


class TransportEnvelopeV1(BaseModel):
    """Worker-side validation for ``outbox_transport_envelope.v1.json``."""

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
        if value is not None and not _ENVELOPE_CORR_PATTERN.fullmatch(value):
            raise ValueError("Invalid correlation_id.")
        return value

    @field_validator("created_at")
    @classmethod
    def check_created_at_tz(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("created_at must be timezone-aware.")
        return value


def validate_correlation_id(correlation_id: str) -> str:
    """Validate minimal correlation identifier for diagnostic ping."""
    if not isinstance(correlation_id, str):
        raise ValueError("correlation_id must be a string.")
    cleaned = correlation_id.strip()
    if not _CORRELATION_ID_PATTERN.fullmatch(cleaned):
        raise ValueError("correlation_id must match ^[A-Za-z0-9._:-]{1,64}$.")
    return cleaned


@broker.task(task_name="platform.ping")
async def platform_ping(correlation_id: str) -> dict[str, str]:
    """Deterministic, idempotent infrastructure smoke-test task."""
    validated = validate_correlation_id(correlation_id)
    logger.info(
        "Executed diagnostic ping",
        extra={"event": "platform_ping", "correlation_id": validated},
    )
    return {
        "status": "pong",
        "correlation_id": validated,
        "worker": "taskiq_worker",
    }


@broker.task(task_name="platform.transport_probe")
async def platform_transport_probe(envelope: dict[str, Any]) -> dict[str, str]:
    """Infrastructure-only probe validating the canonical OutboxTransportEnvelope v1.

    Does NOT access PostgreSQL, StorageBackend, LLMs, or business data.
    Never logs the event payload.
    """
    parsed = TransportEnvelopeV1.model_validate(envelope)
    logger.info(
        "Executed diagnostic transport probe",
        extra={
            "event": "platform_transport_probe",
            "outbox_event_id": str(parsed.outbox_event_id),
            "event_type": parsed.event_type,
            "schema_version": parsed.schema_version,
            "correlation_id": parsed.correlation_id,
        },
    )
    return {
        "status": "received",
        "outbox_event_id": str(parsed.outbox_event_id),
        "event_type": parsed.event_type,
        "schema_version": parsed.schema_version,
        "worker": "taskiq_worker",
    }
