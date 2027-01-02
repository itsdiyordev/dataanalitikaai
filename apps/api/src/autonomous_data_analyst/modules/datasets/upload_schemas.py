"""Safe API response DTOs for Secure Dataset Upload API (TASK 2.2).

Never exposes internal storage object keys, physical filesystem paths,
temporary filenames, or backend storage details.
"""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class UploadMeta(BaseModel):
    """Standard metadata envelope for upload responses."""

    trace_id: str | None
    api_version: str = "v1"


class UploadResponse(BaseModel):
    """Safe metadata returned after a successful CSV or Parquet upload."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: UUID
    dataset_version_id: UUID
    version_number: int
    original_filename: str
    file_format: str
    file_size_bytes: int
    sha256: str
    status: str
    created_at: datetime


class UploadEnvelope(BaseModel):
    """Top-level response envelope matching docs/22_API_AND_INTERNAL_CONTRACTS.md."""

    data: UploadResponse
    meta: UploadMeta
