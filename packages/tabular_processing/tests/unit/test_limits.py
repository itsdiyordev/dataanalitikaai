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
        {"delimiter": 123},
        {"quote_char": '""'},
        {"quote_char": ","},
        {"quote_char": "\n"},
        {"quote_char": "\x00"},
        {"quote_char": "\x1f"},
        {"quote_char": "\x7f"},
        {"quote_char": "é"},
        {"quote_char": "§"},
        {"quote_char": "😀"},
        {"quote_char": 123},
        {"escape_char": "\\\\"},
        {"escape_char": ","},
        {"escape_char": '"'},
        {"escape_char": "\r"},
        {"escape_char": "\x00"},
        {"escape_char": "\x7f"},
        {"escape_char": "é"},
        {"escape_char": "§"},
        {"escape_char": "😀"},
        {"escape_char": 123},
        {"double_quote": "yes"},
        {"double_quote": 1},
        {"newlines_in_values": 0},
        {"ignore_empty_lines": "false"},
        {"allow_utf8_bom": None},
        {"strings_can_be_null": 1},
        {"null_values": "NA"},
        {"null_values": ["NA"]},
        {"null_values": (123,)},
        {"column_types": ["id", "string"]},
        {"column_types": {"": "string"}},
        {"column_types": {"  ": "string"}},
        {"column_types": {123: "string"}},
        {"column_types": {"id": ""}},
        {"column_types": {"id": 123}},
        {"parquet_compression": "lz4_invalid"},
        {"parquet_compression": 42},
        {"parquet_version": "9.9"},
        {"parquet_version": 2.6},
        {"parquet_row_group_size": 0},
        {"parquet_row_group_size": -5},
        {"parquet_row_group_size": True},
        {"parquet_row_group_size": "100"},
        {"parquet_row_group_size": 12.5},
    ],
)
def test_invalid_csv_options_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ProcessingConfigInvalidError):
        CsvProcessingOptions(**kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_input_bytes": 1.5},
        {"max_input_bytes": "100"},
        {"max_input_bytes": None},
        {"max_rows": False},
        {"max_rows": 1.2},
        {"max_columns": True},
        {"batch_size": "100"},
        {"max_parquet_metadata_bytes": False},
    ],
)
def test_invalid_limit_types_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ProcessingConfigInvalidError):
        ProcessingLimits(**kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"quote_char": '"'},
        {"quote_char": "'"},
        {"quote_char": None},
        {"escape_char": "\\"},
        {"escape_char": None},
        {"quote_char": None, "escape_char": None},
        {"quote_char": "'", "escape_char": "\\"},
    ],
)
def test_valid_ascii_and_none_quote_escape_options(kwargs: dict[str, object]) -> None:
    opts = CsvProcessingOptions(**kwargs)  # type: ignore[arg-type]
    if "quote_char" in kwargs:
        assert opts.quote_char == kwargs["quote_char"]
    if "escape_char" in kwargs:
        assert opts.escape_char == kwargs["escape_char"]


def test_wrong_options_or_limits_objects_rejected() -> None:
    import io

    from tabular_processing import inspect_and_validate_parquet, process_csv_to_parquet
    from tabular_processing.schema import resolve_override_type

    with pytest.raises(ProcessingConfigInvalidError):
        resolve_override_type(None)  # type: ignore[arg-type]
    with pytest.raises(ProcessingConfigInvalidError):
        resolve_override_type(123)  # type: ignore[arg-type]
    with pytest.raises(ProcessingConfigInvalidError):
        resolve_override_type(True)  # type: ignore[arg-type]

    with pytest.raises(ProcessingConfigInvalidError):
        process_csv_to_parquet(
            io.BytesIO(b"a\n1\n"),
            io.BytesIO(),
            options={"delimiter": ","},  # type: ignore[arg-type]
        )
    with pytest.raises(ProcessingConfigInvalidError):
        process_csv_to_parquet(
            io.BytesIO(b"a\n1\n"),
            io.BytesIO(),
            limits={"max_rows": 10},  # type: ignore[arg-type]
        )
    with pytest.raises(ProcessingConfigInvalidError):
        inspect_and_validate_parquet(
            io.BytesIO(b""),
            limits={"max_rows": 10},  # type: ignore[arg-type]
        )
