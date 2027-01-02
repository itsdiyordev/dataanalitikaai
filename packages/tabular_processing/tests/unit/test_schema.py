"""Unit tests for canonical schema contract, type allowlist, and header rules (TASK 2.3)."""

import json

import pyarrow as pa
import pytest

from tabular_processing import (
    CsvHeaderInvalidError,
    DatasetDuplicateColumnError,
    DatasetSchemaInvalidError,
    DatasetTooManyColumnsError,
    ParquetResourceLimitError,
    ParquetSchemaUnsupportedError,
    ProcessingConfigInvalidError,
)
from tabular_processing.schema import (
    build_canonical_schema_json,
    compute_schema_depth,
    resolve_override_type,
    validate_arrow_schema,
    validate_column_names,
)


def test_supported_flat_scalar_types_and_deterministic_schema_json() -> None:
    schema = pa.schema(
        [
            pa.field("flag", pa.bool_(), nullable=False),
            pa.field("i8", pa.int8()),
            pa.field("i64", pa.int64()),
            pa.field("u32", pa.uint32()),
            pa.field("f64", pa.float64()),
            pa.field("amt", pa.decimal128(12, 2)),
            pa.field("name", pa.string()),
            pa.field("dt", pa.date32()),
            pa.field("tm", pa.time32("s")),
            pa.field("ts", pa.timestamp("us", tz="UTC")),
            pa.field("dur", pa.duration("ms")),
            pa.field("empty", pa.null()),
        ],
        metadata={b"secret_meta": b"must_not_leak"},
    )
    cols = validate_arrow_schema(
        schema,
        max_columns=50,
        max_column_name_length=64,
        max_schema_depth=8,
    )
    s1 = build_canonical_schema_json(columns=cols, row_count=42, parser_version="27.0.0")
    s2 = build_canonical_schema_json(columns=cols, row_count=42, parser_version="27.0.0")
    assert s1 == s2
    encoded = json.dumps(s1, sort_keys=True)
    assert encoded == json.dumps(s2, sort_keys=True)
    assert "must_not_leak" not in encoded
    assert s1["schema_version"] == 1
    assert s1["row_count"] == 42
    assert s1["column_count"] == 12
    assert s1["columns"][5]["type"] == "decimal128(12,2)"
    assert s1["columns"][9]["type"] == "timestamp[us, tz=UTC]"


@pytest.mark.parametrize(
    "bad_type",
    [
        pa.struct([pa.field("a", pa.int64())]),
        pa.list_(pa.int64()),
        pa.large_list(pa.string()),
        pa.map_(pa.string(), pa.int64()),
        pa.union([pa.field("i", pa.int64()), pa.field("s", pa.string())], mode="sparse"),
        pa.binary(),
        pa.dictionary(pa.int32(), pa.string()),
    ],
)
def test_unsupported_complex_types_rejected(bad_type: pa.DataType) -> None:
    schema = pa.schema([pa.field("col", bad_type)])
    with pytest.raises(ParquetSchemaUnsupportedError):
        validate_arrow_schema(
            schema,
            max_columns=10,
            max_column_name_length=64,
            max_schema_depth=8,
        )


def test_schema_depth_limit_enforced() -> None:
    nested = pa.list_(pa.list_(pa.struct([pa.field("x", pa.int64())])))
    schema = pa.schema([pa.field("deep", nested)])
    assert compute_schema_depth(schema) == 4
    with pytest.raises(ParquetResourceLimitError):
        validate_arrow_schema(
            schema,
            max_columns=10,
            max_column_name_length=64,
            max_schema_depth=2,
        )


def test_header_and_column_name_validation() -> None:
    with pytest.raises(CsvHeaderInvalidError):
        validate_column_names([], max_columns=10, max_column_name_length=64, is_csv_header=True)
    with pytest.raises(DatasetSchemaInvalidError):
        validate_column_names([], max_columns=10, max_column_name_length=64, is_csv_header=False)
    with pytest.raises(CsvHeaderInvalidError):
        validate_column_names(
            ["id", "  "], max_columns=10, max_column_name_length=64, is_csv_header=True
        )
    with pytest.raises(CsvHeaderInvalidError):
        validate_column_names(
            ["id", "bad\x07col"], max_columns=10, max_column_name_length=64, is_csv_header=True
        )
    with pytest.raises(CsvHeaderInvalidError):
        validate_column_names(
            ["a" * 100], max_columns=10, max_column_name_length=32, is_csv_header=True
        )
    with pytest.raises(DatasetDuplicateColumnError):
        validate_column_names(
            ["id", "id"], max_columns=10, max_column_name_length=64, is_csv_header=True
        )
    with pytest.raises(DatasetTooManyColumnsError):
        validate_column_names(
            ["a", "b", "c"], max_columns=2, max_column_name_length=64, is_csv_header=True
        )


def test_override_type_resolution() -> None:
    assert resolve_override_type("string") == pa.string()
    assert resolve_override_type("int64") == pa.int64()
    assert resolve_override_type("decimal128(10, 2)") == pa.decimal128(10, 2)
    with pytest.raises(ProcessingConfigInvalidError):
        resolve_override_type("struct<a:int>")
    with pytest.raises(ProcessingConfigInvalidError):
        resolve_override_type("decimal128(99, 2)")
