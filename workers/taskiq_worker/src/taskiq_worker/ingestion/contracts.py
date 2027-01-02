"""Strict worker-side contract for ``dataset.ingestion.requested`` v1.0."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_EVENT_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$")
_SCHEMA_VERSION_PATTERN = re.compile(r"^\d+\.\d+(\.\d+)?$")
_AGGREGATE_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_CORR_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


class DatasetIngestionRequestedPayloadV1(BaseModel):
    """Matches ``packages/contracts/schemas/dataset_ingestion_requested.v1.json``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    workspace_id: UUID
    dataset_id: UUID
    dataset_version_id: UUID
    file_format: Literal["csv", "parquet"]
    raw_sha256: str = Field(..., min_length=64, max_length=64)
    raw_file_size_bytes: int = Field(..., ge=1)
    generation: int = Field(..., ge=1)
    attempt_reason: Literal[
        "initial_upload",
        "transient_retry",
        "recovery_requeue",
        "operator_retry",
    ]
    processing_options_version: int = Field(default=1, ge=1)

    @field_validator("raw_sha256")
    @classmethod
    def check_sha256(cls, value: str) -> str:
        if not _SHA256_RE.fullmatch(value):
            raise ValueError("Invalid raw_sha256.")
        return value


class IngestionTransportEnvelopeV1(BaseModel):
    """Strict transport envelope carrying a validated ``dataset.ingestion.requested`` payload."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    outbox_event_id: UUID
    event_type: Literal["dataset.ingestion.requested"]
    schema_version: Literal["1.0"]
    aggregate_type: Literal["dataset_version"]
    aggregate_id: UUID
    created_at: datetime
    correlation_id: str | None = Field(default=None, max_length=128)
    payload: DatasetIngestionRequestedPayloadV1

    @field_validator("created_at")
    @classmethod
    def check_tz(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("created_at must be timezone-aware.")
        return value

    @field_validator("correlation_id")
    @classmethod
    def check_corr(cls, value: str | None) -> str | None:
        if value is not None and not _CORR_PATTERN.fullmatch(value):
            raise ValueError("Invalid correlation_id.")
        return value


def parse_ingestion_envelope(raw: dict[str, Any]) -> IngestionTransportEnvelopeV1:
    """Validate incoming Taskiq envelope strictly (rejects unknown fields / XLSX)."""
    return IngestionTransportEnvelopeV1.model_validate(raw)
