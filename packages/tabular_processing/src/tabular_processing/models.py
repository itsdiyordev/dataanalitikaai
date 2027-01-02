"""Immutable public models and options for CSV/Parquet processing (TASK 2.3)."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from tabular_processing.errors import ProcessingConfigInvalidError

SCHEMA_CONTRACT_VERSION = 1
DEFAULT_PARQUET_VERSION = "2.6"
DEFAULT_PARQUET_COMPRESSION = "zstd"
ALLOWED_PARQUET_COMPRESSIONS = frozenset({"zstd", "snappy", "gzip", "none"})
ALLOWED_PARQUET_VERSIONS = frozenset({"1.0", "2.4", "2.6"})
ALLOWED_CSV_DELIMITERS = frozenset({",", ";", "\t", "|", ":"})

# Allowed explicit column-type override names (mapped to PyArrow scalar types in schema.py).
SUPPORTED_OVERRIDE_TYPE_NAMES = frozenset(
    {
        "bool",
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float32",
        "float64",
        "string",
        "large_string",
        "date32",
        "date64",
        "timestamp[s]",
        "timestamp[ms]",
        "timestamp[us]",
        "timestamp[ns]",
        "null",
    }
)


class InputFormat(StrEnum):
    """Supported tabular input formats."""

    CSV = "csv"
    PARQUET = "parquet"


@dataclass(frozen=True, slots=True)
class CsvProcessingOptions:
    """Explicit dialect, encoding, inference, and output options for CSV processing.

    Defaults:
    - UTF-8 encoding with optional UTF-8 BOM stripped cleanly.
    - Comma delimiter (no auto-guessing).
    - Double quotes enabled; quoted newlines disabled unless explicitly enabled.
    - ``ignore_empty_lines=False`` (empty data rows fail closed unless configured).
    - ``null_values=()`` and ``strings_can_be_null=False`` so literal tokens such as
      ``NA``, ``N/A``, or ``NULL`` are NOT silently coerced to null.
    - Parquet writer uses version ``2.6`` and ``zstd`` compression.
    """

    delimiter: str = ","
    quote_char: str | None = '"'
    escape_char: str | None = None
    double_quote: bool = True
    newlines_in_values: bool = False
    ignore_empty_lines: bool = False
    allow_utf8_bom: bool = True
    null_values: tuple[str, ...] = ()
    strings_can_be_null: bool = False
    column_types: Mapping[str, str] = field(default_factory=dict)
    parquet_compression: str = DEFAULT_PARQUET_COMPRESSION
    parquet_version: str = DEFAULT_PARQUET_VERSION
    parquet_row_group_size: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.delimiter, str) or (
            len(self.delimiter) != 1 or self.delimiter not in ALLOWED_CSV_DELIMITERS
        ):
            raise ProcessingConfigInvalidError(
                "CSV delimiter must be a single supported character."
            )
        if self.quote_char is not None:
            if (
                not isinstance(self.quote_char, str)
                or len(self.quote_char) != 1
                or not self.quote_char.isascii()
                or ord(self.quote_char) < 0x20
                or ord(self.quote_char) == 0x7F
            ):
                raise ProcessingConfigInvalidError(
                    "CSV quote_char must be a single printable ASCII character or None."
                )
            if self.quote_char == self.delimiter:
                raise ProcessingConfigInvalidError("CSV quote_char must differ from delimiter.")
        if self.escape_char is not None:
            if (
                not isinstance(self.escape_char, str)
                or len(self.escape_char) != 1
                or not self.escape_char.isascii()
                or ord(self.escape_char) < 0x20
                or ord(self.escape_char) == 0x7F
            ):
                raise ProcessingConfigInvalidError(
                    "CSV escape_char must be a single printable ASCII character or None."
                )
            if self.escape_char == self.delimiter or self.escape_char == self.quote_char:
                raise ProcessingConfigInvalidError(
                    "CSV escape_char must differ from delimiter and quote_char."
                )
        for bool_name, bool_val in (
            ("double_quote", self.double_quote),
            ("newlines_in_values", self.newlines_in_values),
            ("ignore_empty_lines", self.ignore_empty_lines),
            ("allow_utf8_bom", self.allow_utf8_bom),
            ("strings_can_be_null", self.strings_can_be_null),
        ):
            if not isinstance(bool_val, bool):
                raise ProcessingConfigInvalidError(f"Option {bool_name} must be a boolean.")
        if not isinstance(self.parquet_compression, str) or (
            self.parquet_compression not in ALLOWED_PARQUET_COMPRESSIONS
        ):
            raise ProcessingConfigInvalidError("Unsupported Parquet compression codec.")
        if not isinstance(self.parquet_version, str) or (
            self.parquet_version not in ALLOWED_PARQUET_VERSIONS
        ):
            raise ProcessingConfigInvalidError("Unsupported Parquet format version.")
        if self.parquet_row_group_size is not None and (
            isinstance(self.parquet_row_group_size, bool)
            or not isinstance(self.parquet_row_group_size, int)
            or self.parquet_row_group_size <= 0
        ):
            raise ProcessingConfigInvalidError(
                "parquet_row_group_size must be a positive integer or None."
            )
        if not isinstance(self.null_values, tuple):
            raise ProcessingConfigInvalidError("null_values must be a tuple of strings.")
        for token in self.null_values:
            if not isinstance(token, str):
                raise ProcessingConfigInvalidError("null_values entries must be strings.")
        if not isinstance(self.column_types, Mapping):
            raise ProcessingConfigInvalidError("column_types must be a mapping of str to str.")
        for col_name, col_type in self.column_types.items():
            if not isinstance(col_name, str) or not col_name or not col_name.strip():
                raise ProcessingConfigInvalidError("column_types keys must be non-empty strings.")
            if not isinstance(col_type, str) or not col_type.strip():
                raise ProcessingConfigInvalidError(
                    "column_types values must be non-empty type name strings."
                )


@dataclass(frozen=True, slots=True)
class ColumnSchema:
    """Canonical representation of one flat scalar column (no sample values)."""

    name: str
    type: str
    nullable: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "type": self.type,
            "nullable": self.nullable,
        }


@dataclass(frozen=True, slots=True)
class ProcessingStats:
    """Deterministic processing counters collected during validation/conversion."""

    input_bytes: int
    batches_processed: int
    row_groups_processed: int = 0
    uncompressed_bytes: int | None = None
    metadata_row_count: int | None = None


@dataclass(frozen=True, slots=True)
class ProcessingResult:
    """Immutable validated processing outcome (compatible with ``dataset_versions``)."""

    input_format: InputFormat
    row_count: int
    column_count: int
    schema_json: dict[str, Any]
    columns: tuple[ColumnSchema, ...]
    parser_name: str
    parser_version: str
    schema_contract_version: int
    converted_to_parquet: bool
    output_size_bytes: int | None
    stats: ProcessingStats
