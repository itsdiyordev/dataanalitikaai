"""Canonical schema contract, flat Arrow type allowlist, and header validation (TASK 2.3)."""

from __future__ import annotations

import json
import re
from typing import Any

import pyarrow as pa

from tabular_processing.errors import (
    CsvHeaderInvalidError,
    DatasetDuplicateColumnError,
    DatasetSchemaInvalidError,
    DatasetTooManyColumnsError,
    ParquetResourceLimitError,
    ParquetSchemaUnsupportedError,
    ProcessingConfigInvalidError,
)
from tabular_processing.models import SCHEMA_CONTRACT_VERSION, ColumnSchema

# Control characters prohibited in column names (C0 + DEL).
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")

# Mapping from explicit string override names (CsvProcessingOptions.column_types) to Arrow types.
_OVERRIDE_TYPE_MAP: dict[str, pa.DataType] = {
    "bool": pa.bool_(),
    "int8": pa.int8(),
    "int16": pa.int16(),
    "int32": pa.int32(),
    "int64": pa.int64(),
    "uint8": pa.uint8(),
    "uint16": pa.uint16(),
    "uint32": pa.uint32(),
    "uint64": pa.uint64(),
    "float32": pa.float32(),
    "float64": pa.float64(),
    "string": pa.string(),
    "large_string": pa.large_string(),
    "date32": pa.date32(),
    "date64": pa.date64(),
    "timestamp[s]": pa.timestamp("s"),
    "timestamp[ms]": pa.timestamp("ms"),
    "timestamp[us]": pa.timestamp("us"),
    "timestamp[ns]": pa.timestamp("ns"),
    "null": pa.null(),
}

_DECIMAL_RE = re.compile(r"^(decimal128|decimal256)\(\s*(\d+)\s*,\s*(\d+)\s*\)$")


def resolve_override_type(type_name: str) -> pa.DataType:
    """Resolve a documented override type string into a PyArrow DataType."""
    if not isinstance(type_name, str) or not type_name.strip():
        raise ProcessingConfigInvalidError("Column type override must be a non-empty string.")
    normalized = type_name.strip().lower()
    if normalized in _OVERRIDE_TYPE_MAP:
        return _OVERRIDE_TYPE_MAP[normalized]
    match = _DECIMAL_RE.fullmatch(normalized)
    if match:
        kind, prec_str, scale_str = match.groups()
        prec, scale = int(prec_str), int(scale_str)
        max_prec = 38 if kind == "decimal128" else 76
        if 1 <= prec <= max_prec and 0 <= scale <= prec:
            return (
                pa.decimal128(prec, scale) if kind == "decimal128" else pa.decimal256(prec, scale)
            )
    raise ProcessingConfigInvalidError(f"Unsupported column type override: {type_name!r}.")


def compute_type_depth(dtype: pa.DataType) -> int:
    """Compute nesting depth of a PyArrow DataType (scalar types have depth 1)."""
    if pa.types.is_nested(dtype):
        num_fields = dtype.num_fields
        if num_fields == 0:
            return 2
        return 1 + max(compute_type_depth(dtype.field(i).type) for i in range(num_fields))
    return 1


def compute_schema_depth(schema: pa.Schema) -> int:
    """Compute maximum nesting depth across all fields in a PyArrow schema."""
    if len(schema) == 0:
        return 0
    return max(compute_type_depth(field.type) for field in schema)


def is_supported_scalar_type(dtype: pa.DataType) -> bool:
    """Return True iff ``dtype`` belongs to the flat MVP scalar Arrow allowlist."""
    if isinstance(dtype, pa.ExtensionType):
        return False
    if pa.types.is_nested(dtype):
        return False
    return bool(
        pa.types.is_boolean(dtype)
        or pa.types.is_integer(dtype)
        or pa.types.is_floating(dtype)
        or pa.types.is_decimal(dtype)
        or pa.types.is_string(dtype)
        or pa.types.is_large_string(dtype)
        or pa.types.is_date(dtype)
        or pa.types.is_time(dtype)
        or pa.types.is_timestamp(dtype)
        or pa.types.is_duration(dtype)
        or pa.types.is_null(dtype)
    )


def canonical_type_name(dtype: pa.DataType) -> str:
    """Produce a deterministic, canonical type label free of arbitrary metadata."""
    if pa.types.is_boolean(dtype):
        return "bool"
    if pa.types.is_int8(dtype):
        return "int8"
    if pa.types.is_int16(dtype):
        return "int16"
    if pa.types.is_int32(dtype):
        return "int32"
    if pa.types.is_int64(dtype):
        return "int64"
    if pa.types.is_uint8(dtype):
        return "uint8"
    if pa.types.is_uint16(dtype):
        return "uint16"
    if pa.types.is_uint32(dtype):
        return "uint32"
    if pa.types.is_uint64(dtype):
        return "uint64"
    if pa.types.is_float16(dtype):
        return "float16"
    if pa.types.is_float32(dtype):
        return "float32"
    if pa.types.is_float64(dtype):
        return "float64"
    if pa.types.is_decimal128(dtype):
        return f"decimal128({dtype.precision},{dtype.scale})"
    if pa.types.is_decimal256(dtype):
        return f"decimal256({dtype.precision},{dtype.scale})"
    if pa.types.is_string(dtype):
        return "string"
    if pa.types.is_large_string(dtype):
        return "large_string"
    if pa.types.is_date32(dtype):
        return "date32"
    if pa.types.is_date64(dtype):
        return "date64"
    if pa.types.is_time32(dtype) or pa.types.is_time64(dtype):
        kind = "time32" if pa.types.is_time32(dtype) else "time64"
        return f"{kind}[{dtype.unit}]"
    if pa.types.is_timestamp(dtype):
        if dtype.tz:
            return f"timestamp[{dtype.unit}, tz={dtype.tz}]"
        return f"timestamp[{dtype.unit}]"
    if pa.types.is_duration(dtype):
        return f"duration[{dtype.unit}]"
    if pa.types.is_null(dtype):
        return "null"
    raise ParquetSchemaUnsupportedError("Unsupported Arrow column data type.")


def validate_column_names(
    names: list[str],
    *,
    max_columns: int,
    max_column_name_length: int,
    is_csv_header: bool = False,
) -> None:
    """Validate column count, emptiness, control chars, length, and uniqueness."""
    if not names:
        if is_csv_header:
            raise CsvHeaderInvalidError("CSV header row is missing or empty.")
        raise DatasetSchemaInvalidError("Dataset schema contains no columns.")
    if len(names) > max_columns:
        raise DatasetTooManyColumnsError()

    seen: set[str] = set()
    for name in names:
        if not name or not name.strip():
            if is_csv_header:
                raise CsvHeaderInvalidError("CSV header contains an empty column name.")
            raise DatasetSchemaInvalidError("Schema contains an empty column name.")
        if _CONTROL_CHAR_RE.search(name):
            if is_csv_header:
                raise CsvHeaderInvalidError("CSV header column name contains control characters.")
            raise DatasetSchemaInvalidError("Schema column name contains control characters.")
        if len(name) > max_column_name_length:
            if is_csv_header:
                raise CsvHeaderInvalidError(
                    "CSV header column name exceeds maximum allowed length."
                )
            raise DatasetSchemaInvalidError("Schema column name exceeds maximum allowed length.")
        if name in seen:
            raise DatasetDuplicateColumnError()
        seen.add(name)


def validate_arrow_schema(
    schema: pa.Schema,
    *,
    max_columns: int,
    max_column_name_length: int,
    max_schema_depth: int,
    is_csv: bool = False,
) -> tuple[ColumnSchema, ...]:
    """Validate an Arrow schema and return immutable canonical ``ColumnSchema`` entries."""
    names = list(schema.names)
    validate_column_names(
        names,
        max_columns=max_columns,
        max_column_name_length=max_column_name_length,
        is_csv_header=is_csv,
    )
    depth = compute_schema_depth(schema)
    if depth > max_schema_depth:
        raise ParquetResourceLimitError("Schema depth exceeds the configured limit.")

    columns: list[ColumnSchema] = []
    for field in schema:
        has_extension_metadata = bool(field.metadata and b"ARROW:extension:name" in field.metadata)
        if has_extension_metadata or not is_supported_scalar_type(field.type):
            raise ParquetSchemaUnsupportedError(
                "Schema contains an unsupported nested, extension, or complex column type."
            )
        columns.append(
            ColumnSchema(
                name=field.name,
                type=canonical_type_name(field.type),
                nullable=bool(field.nullable),
            )
        )
    return tuple(columns)


def build_canonical_schema_json(
    *,
    columns: tuple[ColumnSchema, ...],
    row_count: int,
    parser_name: str = "pyarrow",
    parser_version: str | None = None,
) -> dict[str, Any]:
    """Build deterministic, versioned JSON metadata free of PyArrow metadata or raw rows."""
    resolved_version = parser_version or str(pa.__version__)
    payload: dict[str, Any] = {
        "schema_version": SCHEMA_CONTRACT_VERSION,
        "format": "arrow",
        "parser": {
            "name": parser_name,
            "version": resolved_version,
        },
        "columns": [col.to_dict() for col in columns],
        "row_count": row_count,
        "column_count": len(columns),
    }
    # Ensure strictly JSON-serializable with allow_nan=False.
    json.dumps(payload, allow_nan=False)
    return payload
