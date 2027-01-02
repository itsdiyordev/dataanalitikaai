"""Lifecycle enums and transition allowlists for Datasets and DatasetVersions."""

from enum import StrEnum


class DatasetStatus(StrEnum):
    """Logical dataset lifecycle states (MOD-05)."""

    ACTIVE = "active"
    ARCHIVED = "archived"
    DELETED = "deleted"


class DatasetVersionStatus(StrEnum):
    """Processing lifecycle states aligned with SRS FR-014 and ING-DEC-01."""

    UPLOADED = "uploaded"
    VALIDATING = "validating"
    CONVERTING = "converting"
    PROCESSED = "processed"
    PROFILING = "profiling"
    READY = "ready"
    FAILED = "failed"


class DatasetFileFormat(StrEnum):
    """Approved MVP tabular formats (FR-011; XLSX multi-sheet policy OD-008 stays OPEN)."""

    CSV = "csv"
    PARQUET = "parquet"
    XLSX = "xlsx"


ALLOWED_DATASET_TRANSITIONS: dict[DatasetStatus, frozenset[DatasetStatus]] = {
    DatasetStatus.ACTIVE: frozenset({DatasetStatus.ARCHIVED, DatasetStatus.DELETED}),
    DatasetStatus.ARCHIVED: frozenset({DatasetStatus.ACTIVE, DatasetStatus.DELETED}),
    DatasetStatus.DELETED: frozenset(),
}

ALLOWED_VERSION_TRANSITIONS: dict[DatasetVersionStatus, frozenset[DatasetVersionStatus]] = {
    DatasetVersionStatus.UPLOADED: frozenset(
        {DatasetVersionStatus.VALIDATING, DatasetVersionStatus.FAILED}
    ),
    DatasetVersionStatus.VALIDATING: frozenset(
        {DatasetVersionStatus.CONVERTING, DatasetVersionStatus.FAILED}
    ),
    DatasetVersionStatus.CONVERTING: frozenset(
        {DatasetVersionStatus.PROCESSED, DatasetVersionStatus.FAILED}
    ),
    DatasetVersionStatus.PROCESSED: frozenset(
        {DatasetVersionStatus.PROFILING, DatasetVersionStatus.FAILED}
    ),
    DatasetVersionStatus.PROFILING: frozenset(
        {DatasetVersionStatus.READY, DatasetVersionStatus.FAILED}
    ),
    DatasetVersionStatus.READY: frozenset(),
    DatasetVersionStatus.FAILED: frozenset(),
}
