"""Strict Pydantic v2 schemas and error-code allowlists for Internal Ingestion API."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_SCHEMA_JSON_BYTES = 1_048_576  # 1 MiB
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")

# Mirror of packages/tabular_processing/src/tabular_processing/errors.py
# user-error codes (strictly non-retryable on the server side).
NON_RETRYABLE_USER_ERROR_CODES: frozenset[str] = frozenset(
    {
        "DATASET_FILE_EMPTY",
        "DATASET_FILE_TOO_LARGE",
        "DATASET_TOO_MANY_ROWS",
        "DATASET_TOO_MANY_COLUMNS",
        "DATASET_SCHEMA_INVALID",
        "DATASET_DUPLICATE_COLUMN",
        "CSV_ENCODING_UNSUPPORTED",
        "CSV_MALFORMED_ROW",
        "CSV_TYPE_MISMATCH",
        "CSV_HEADER_INVALID",
        "PARQUET_CORRUPT",
        "PARQUET_METADATA_INVALID",
        "PARQUET_SCHEMA_UNSUPPORTED",
        "PARQUET_RESOURCE_LIMIT",
        "PROCESSING_OUTPUT_TOO_LARGE",
        "RAW_INTEGRITY_MISMATCH",
        "RAW_OBJECT_MISSING",
        "PROCESSING_CONFIG_INVALID",
    }
)

RETRYABLE_ERROR_CODES: frozenset[str] = frozenset(
    {
        "PROCESSING_INTERNAL_ERROR",
        "PROCESSING_SOURCE_NOT_SEEKABLE",
        "STORAGE_READ_FAILED",
        "STORAGE_WRITE_FAILED",
        "PROCESSING_TIMEOUT",
        "WORKER_SHUTDOWN",
        "API_UNAVAILABLE",
        "ATTEMPT_LIMIT_EXCEEDED",
        "GENERATION_LIMIT_EXCEEDED",
    }
)

ALLOWED_INGESTION_ERROR_CODES: frozenset[str] = (
    NON_RETRYABLE_USER_ERROR_CODES | RETRYABLE_ERROR_CODES
)

IngestionStage = Literal["download", "validate", "convert", "upload_parquet", "internal"]


def canonical_json_dumps(value: Any) -> str:
    """Serialize JSON deterministically without NaN/Infinity for equality comparison."""
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":"))


class ClaimAttemptRequest(BaseModel):
    """Body of ``POST /internal/v1/ingestion/attempts/claim`` (max 4 KiB)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    outbox_event_id: UUID
    workspace_id: UUID
    dataset_id: UUID
    dataset_version_id: UUID
    worker_id: str = Field(..., min_length=1, max_length=64)
    expected_raw_sha256: str = Field(..., min_length=64, max_length=64)
    expected_raw_file_size_bytes: int = Field(..., ge=1)
    generation: int = Field(..., ge=1)

    @field_validator("worker_id")
    @classmethod
    def validate_worker_id(cls, value: str) -> str:
        if not _WORKER_ID_RE.fullmatch(value):
            raise ValueError("Invalid worker_id format.")
        return value

    @field_validator("expected_raw_sha256")
    @classmethod
    def validate_sha(cls, value: str) -> str:
        if not _SHA256_RE.fullmatch(value):
            raise ValueError("expected_raw_sha256 must be 64-char lowercase hex.")
        return value


class ClaimAttemptClaimedResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["claimed"] = "claimed"
    attempt_id: UUID
    lease_token: UUID
    lease_expires_at: datetime
    capability_token: str
    file_format: Literal["csv", "parquet"]
    raw_sha256: str
    raw_file_size_bytes: int
    attempt_number: int
    processing_limits: dict[str, int]
    csv_options: dict[str, Any]


class ClaimAttemptAlreadyTerminalResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["already_terminal"] = "already_terminal"
    current_status: str


class ClaimAttemptStaleGenerationResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["skipped_stale_generation"] = "skipped_stale_generation"
    current_generation: int


class HeartbeatRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    current_stage: Literal["validating", "converting"]


class HeartbeatResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lease_expires_at: datetime
    capability_token: str


class StatusUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    target_status: Literal["converting"]


class StatusUpdateResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str


class ParquetUploadResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    artifact_id: UUID
    parquet_sha256: str
    parquet_file_size_bytes: int


class ProcessingStatsPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    input_bytes: int = Field(..., ge=0)
    batches_processed: int = Field(..., ge=0)
    row_groups_processed: int = Field(default=0, ge=0)
    uncompressed_bytes: int | None = Field(default=None, ge=0)
    metadata_row_count: int | None = Field(default=None, ge=0)


class CompleteAttemptRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        allow_inf_nan=False,
        populate_by_name=True,
    )

    row_count: int = Field(..., ge=0)
    column_count: int = Field(..., ge=0)
    table_schema: dict[str, Any] = Field(..., alias="schema_json")
    parser_name: str = Field(..., min_length=1, max_length=64)
    parser_version: str = Field(..., min_length=1, max_length=32)
    schema_contract_version: int = Field(..., ge=1)
    converted_to_parquet: bool
    artifact_id: UUID | None = None
    parquet_sha256: str = Field(..., min_length=64, max_length=64)
    parquet_file_size_bytes: int = Field(..., ge=0)
    stats: ProcessingStatsPayload

    @field_validator("parquet_sha256")
    @classmethod
    def validate_pq_sha(cls, value: str) -> str:
        if not _SHA256_RE.fullmatch(value):
            raise ValueError("parquet_sha256 must be 64-char lowercase hex.")
        return value

    @field_validator("table_schema")
    @classmethod
    def validate_schema_json_size(cls, value: dict[str, Any]) -> dict[str, Any]:
        encoded = canonical_json_dumps(value)
        if len(encoded.encode("utf-8")) > MAX_SCHEMA_JSON_BYTES:
            raise ValueError("schema_json exceeds maximum allowed size.")
        return value


class CompleteAttemptResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str
    completed_at: datetime
    idempotent_replay: bool


class FailAttemptRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    error_code: str = Field(..., min_length=2, max_length=64)
    retryable: bool
    stage: IngestionStage

    @field_validator("error_code")
    @classmethod
    def validate_error_code(cls, value: str) -> str:
        if value not in ALLOWED_INGESTION_ERROR_CODES:
            raise ValueError("error_code is not in the approved allowlist.")
        return value


class FailAttemptResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["failed", "retry_scheduled"]
    is_terminal: bool
    next_attempt_at: datetime | None = None
    generation: int | None = None
