"""Unit tests for ProcessingLimits and CsvProcessingOptions validation (TASK 2.3)."""

import pytest

from tabular_processing import (
    CsvProcessingOptions,
    ProcessingConfigInvalidError,
    ProcessingLimits,
)


def test_default_limits_are_valid_and_bounded() -> None:
    limits = ProcessingLimits()
    assert limits.max_input_bytes == 100 * 1024 * 1024
    assert limits.max_rows == 10_000_000
    assert limits.max_columns == 512
    assert limits.batch_size == 8_192
    assert limits.max_parquet_total_uncompressed_bytes == 1024 * 1024 * 1024
    assert limits.max_parquet_row_groups == 10_000
    assert limits.max_schema_depth == 8
    assert limits.max_csv_field_bytes == 1024 * 1024
    assert limits.csv_inference_block_bytes == 1024 * 1024


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_input_bytes": 0},
        {"max_input_bytes": -1},
        {"max_rows": -1},
        {"max_columns": 0},
        {"batch_size": 0},
        {"max_schema_depth": 0},
        {"max_csv_field_bytes": 0},
        {"max_parquet_row_groups": 0},
        {"max_parquet_metadata_bytes": 0},
        {"max_parquet_output_bytes": 0},
        {"max_input_bytes": True},
        {
            "max_parquet_total_uncompressed_bytes": 100,
            "max_parquet_row_group_uncompressed_bytes": 200,
        },
    ],
)
def test_invalid_limits_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ProcessingConfigInvalidError):
        ProcessingLimits(**kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"delimiter": ""},
        {"delimiter": ",,"},
        {"delimiter": "x"},
        {"quote_char": '""'},
        {"escape_char": "\\\\"},
        {"parquet_compression": "lz4_invalid"},
        {"parquet_version": "9.9"},
        {"parquet_row_group_size": 0},
        {"parquet_row_group_size": True},
    ],
)
def test_invalid_csv_options_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ProcessingConfigInvalidError):
        CsvProcessingOptions(**kwargs)  # type: ignore[arg-type]
