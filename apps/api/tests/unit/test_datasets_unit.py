"""Unit tests for Dataset Registry schemas, lifecycle rules, and validation (TASK 2.1)."""

from decimal import Decimal

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.modules.datasets.enums import (
    ALLOWED_DATASET_TRANSITIONS,
    ALLOWED_VERSION_TRANSITIONS,
    DatasetFileFormat,
    DatasetStatus,
    DatasetVersionStatus,
)
from autonomous_data_analyst.modules.datasets.schemas import (
    DatasetCreateInput,
    DatasetMetadataUpdateInput,
    DatasetVersionCreateInput,
    DatasetVersionProcessingUpdateInput,
)


def test_dataset_create_and_metadata_validation() -> None:
    created = DatasetCreateInput(
        name="  Q4 Sales  ",
        description="  Revenue report  ",
        tags=["Sales", "sales", " Q4 "],
    )
    assert created.name == "Q4 Sales"
    assert created.description == "Revenue report"
    assert created.tags == ["Sales", "Q4"]

    with pytest.raises(ValidationError):
        DatasetCreateInput(name="   ")
    with pytest.raises(ValidationError):
        DatasetCreateInput(name="ok", extra_field="no")  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        DatasetCreateInput(name="ok", tags=[f"t{i}" for i in range(21)])

    upd = DatasetMetadataUpdateInput(description=None)
    assert "description" in upd.model_fields_set


@pytest.mark.parametrize(
    "bad_filename",
    [
        "",
        "   ",
        "../secret.csv",
        "dir/file.csv",
        "dir\\file.csv",
        "bad\x00.csv",
    ],
)
def test_version_rejects_unsafe_filenames(bad_filename: str) -> None:
    with pytest.raises(ValidationError):
        DatasetVersionCreateInput(
            original_filename=bad_filename,
            file_format=DatasetFileFormat.CSV,
        )


def test_version_validates_storage_key_sha256_and_quality_score() -> None:
    valid_sha = "a" * 64
    v = DatasetVersionCreateInput(
        original_filename="sales.csv",
        file_format=DatasetFileFormat.CSV,
        raw_storage_key="workspaces/ws1/datasets/ds1/v1/source.bin",
        parquet_storage_key="workspaces/ws1/datasets/ds1/v1/data.parquet",
        file_size_bytes=1234,
        sha256=valid_sha.upper(),
        quality_score=Decimal("95.50"),
    )
    assert v.sha256 == valid_sha
    assert v.quality_score == Decimal("95.50")

    for bad_key in ("/abs/path", "../escape", "a\\b"):
        with pytest.raises(ValidationError):
            DatasetVersionCreateInput(
                original_filename="sales.csv",
                file_format=DatasetFileFormat.CSV,
                raw_storage_key=bad_key,
            )

    with pytest.raises(ValidationError):
        DatasetVersionCreateInput(
            original_filename="sales.csv",
            file_format=DatasetFileFormat.CSV,
            sha256="not-a-hex-digest",
        )
    with pytest.raises(ValidationError):
        DatasetVersionCreateInput(
            original_filename="sales.csv",
            file_format=DatasetFileFormat.CSV,
            quality_score=Decimal("100.01"),
        )
    with pytest.raises(ValidationError):
        DatasetVersionProcessingUpdateInput(error_code="lowercase bad")


def test_lifecycle_transition_allowlists() -> None:
    assert DatasetStatus.ARCHIVED in ALLOWED_DATASET_TRANSITIONS[DatasetStatus.ACTIVE]
    assert DatasetStatus.ACTIVE in ALLOWED_DATASET_TRANSITIONS[DatasetStatus.ARCHIVED]
    assert ALLOWED_DATASET_TRANSITIONS[DatasetStatus.DELETED] == frozenset()

    assert (
        DatasetVersionStatus.VALIDATING
        in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.UPLOADED]
    )
    assert (
        DatasetVersionStatus.CONVERTING
        in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.VALIDATING]
    )
    assert (
        DatasetVersionStatus.PROCESSED
        in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.CONVERTING]
    )
    assert (
        DatasetVersionStatus.PROFILING
        in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.PROCESSED]
    )
    assert (
        DatasetVersionStatus.PROFILING
        not in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.CONVERTING]
    )
    assert DatasetVersionStatus.READY in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.PROFILING]
    assert (
        DatasetVersionStatus.READY not in ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.UPLOADED]
    )
    assert ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.READY] == frozenset()
    assert ALLOWED_VERSION_TRANSITIONS[DatasetVersionStatus.FAILED] == frozenset()
