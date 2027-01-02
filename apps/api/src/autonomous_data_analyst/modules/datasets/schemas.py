"""Strict Pydantic validation schemas for Dataset Registry operations (MOD-05)."""

import re
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat

MAX_DATASET_TAGS = 20
MAX_TAG_LENGTH = 40

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_STORAGE_KEY_RE = re.compile(r"^[A-Za-z0-9/_\.-]{1,512}$")
_ERROR_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,63}$")


def _validate_tags(tags: list[str]) -> list[str]:
    if len(tags) > MAX_DATASET_TAGS:
        raise ValueError(f"Too many tags (max {MAX_DATASET_TAGS}).")
    normalized: list[str] = []
    seen: set[str] = set()
    for raw in tags:
        cleaned = raw.strip()
        if not cleaned or len(cleaned) > MAX_TAG_LENGTH:
            raise ValueError(f"Tag length must be 1..{MAX_TAG_LENGTH} characters.")
        key = cleaned.lower()
        if key not in seen:
            seen.add(key)
            normalized.append(cleaned)
    return normalized


def _validate_storage_key(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned.startswith("/")
        or ".." in cleaned.split("/")
        or "\\" in cleaned
        or not _STORAGE_KEY_RE.fullmatch(cleaned)
    ):
        raise ValueError("Invalid storage object key format.")
    return cleaned


class DatasetCreateInput(BaseModel):
    """Input contract for creating a logical dataset inside a workspace."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(..., min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=4000)
    tags: list[str] = Field(default_factory=list)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Dataset name must not be blank.")
        return cleaned

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, value: list[str]) -> list[str]:
        return _validate_tags(value)


class DatasetMetadataUpdateInput(BaseModel):
    """Allowed mutable metadata fields for an active/archived dataset."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=4000)
    tags: list[str] | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Dataset name must not be blank.")
        return cleaned

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None

    @field_validator("tags")
    @classmethod
    def validate_tags(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return _validate_tags(value)


class DatasetVersionCreateInput(BaseModel):
    """Input contract for registering a new immutable dataset version."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    original_filename: str = Field(..., min_length=1, max_length=255)
    file_format: DatasetFileFormat
    parent_version_id: UUID | None = None
    raw_storage_key: str | None = Field(default=None, max_length=512)
    parquet_storage_key: str | None = Field(default=None, max_length=512)
    file_size_bytes: int | None = Field(default=None, ge=0)
    sha256: str | None = Field(default=None, min_length=64, max_length=64)
    row_count: int | None = Field(default=None, ge=0)
    col_count: int | None = Field(default=None, ge=0)
    table_schema: dict[str, Any] | list[Any] | None = None
    profile_json: dict[str, Any] | None = None
    quality_report_json: dict[str, Any] | None = None
    quality_score: Decimal | None = Field(default=None, ge=Decimal("0"), le=Decimal("100"))
    lineage_spec: dict[str, Any] | None = None

    @field_validator("original_filename")
    @classmethod
    def validate_filename(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or "\x00" in cleaned or "/" in cleaned or "\\" in cleaned or ".." in cleaned:
            raise ValueError("original_filename must be a safe basename without path separators.")
        return cleaned

    @field_validator("raw_storage_key", "parquet_storage_key")
    @classmethod
    def validate_keys(cls, value: str | None) -> str | None:
        return _validate_storage_key(value)

    @field_validator("sha256")
    @classmethod
    def validate_sha256(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip().lower()
        if not _SHA256_RE.fullmatch(normalized):
            raise ValueError("sha256 must be a 64-character lowercase hex digest.")
        return normalized


class DatasetVersionProcessingUpdateInput(BaseModel):
    """Allowed processing metadata updates during the ingestion lifecycle."""

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    parquet_storage_key: str | None = Field(default=None, max_length=512)
    file_size_bytes: int | None = Field(default=None, ge=0)
    sha256: str | None = Field(default=None, min_length=64, max_length=64)
    parquet_file_size_bytes: int | None = Field(default=None, ge=0)
    parquet_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    parser_name: str | None = Field(default=None, min_length=1, max_length=64)
    parser_version: str | None = Field(default=None, min_length=1, max_length=32)
    schema_contract_version: int | None = Field(default=None, ge=1)
    row_count: int | None = Field(default=None, ge=0)
    col_count: int | None = Field(default=None, ge=0)
    error_code: str | None = Field(default=None, max_length=64)
    table_schema: dict[str, Any] | list[Any] | None = None
    profile_json: dict[str, Any] | None = None
    quality_report_json: dict[str, Any] | None = None
    quality_score: Decimal | None = Field(default=None, ge=Decimal("0"), le=Decimal("100"))

    @field_validator("parquet_storage_key")
    @classmethod
    def validate_key(cls, value: str | None) -> str | None:
        return _validate_storage_key(value)

    @field_validator("sha256", "parquet_sha256")
    @classmethod
    def validate_sha256(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip().lower()
        if not _SHA256_RE.fullmatch(normalized):
            raise ValueError("sha256 must be a 64-character lowercase hex digest.")
        return normalized

    @field_validator("error_code")
    @classmethod
    def validate_error_code(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not _ERROR_CODE_RE.fullmatch(cleaned):
            raise ValueError("error_code must match ^[A-Z][A-Z0-9_]{1,63}$.")
        return cleaned
