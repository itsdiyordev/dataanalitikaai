"""Typed models and errors for the DuckDB Security Feasibility Spike (TASK 1.11)."""

from dataclasses import dataclass

import pyarrow as pa


class SpikeError(Exception):
    """Base error for spike boundary violations."""


class DatasetAccessDeniedError(SpikeError):
    """Raised when a dataset reference is unknown or belongs to another workspace."""


class UnsafePathError(SpikeError):
    """Raised on path traversal, absolute path, symlink, or root escape."""


class ArtifactIntegrityError(SpikeError):
    """Raised when a Parquet artifact checksum does not match the approved digest."""


@dataclass(frozen=True, slots=True)
class DatasetReference:
    """Logical dataset reference modeled instead of user-supplied filesystem paths."""

    workspace_id: str
    dataset_id: str
    version: int


@dataclass(frozen=True, slots=True)
class ApprovedDatasetEntry:
    """Approved artifact metadata representing a future Dataset Registry entry."""

    ref: DatasetReference
    relative_path: str
    expected_sha256: str
    logical_relation: str


@dataclass(frozen=True, slots=True)
class LoadedParquetArtifact:
    """Trusted Arrow table loaded by the host-side PyArrow loader."""

    ref: DatasetReference
    logical_relation: str
    sha256: str
    table: pa.Table


@dataclass(frozen=True, slots=True)
class LockdownConfig:
    """Security and resource settings tested in the ephemeral DuckDB spike."""

    memory_limit: str = "256MB"
    threads: int = 1
    enable_external_access: bool = False
    autoinstall_known_extensions: bool = False
    autoload_known_extensions: bool = False
    allow_community_extensions: bool = False
    lock_configuration: bool = True
