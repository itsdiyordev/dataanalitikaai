"""Validated resource limits for DoS-bounded CSV and Parquet processing (TASK 2.3)."""

from dataclasses import dataclass

from tabular_processing.errors import ProcessingConfigInvalidError

MIB = 1024 * 1024
GIB = 1024 * MIB

# Default limits aligned with the platform 100 MiB upload baseline.
DEFAULT_MAX_INPUT_BYTES = 100 * MIB
DEFAULT_MAX_ROWS = 10_000_000
DEFAULT_MAX_COLUMNS = 512
DEFAULT_BATCH_SIZE = 8_192
DEFAULT_CSV_INFERENCE_BLOCK_BYTES = 1 * MIB
DEFAULT_MAX_CSV_FIELD_BYTES = 1 * MIB
DEFAULT_MAX_PARQUET_ROW_GROUPS = 10_000
DEFAULT_MAX_PARQUET_TOTAL_UNCOMPRESSED_BYTES = 1 * GIB
DEFAULT_MAX_PARQUET_ROW_GROUP_UNCOMPRESSED_BYTES = 256 * MIB
DEFAULT_MAX_PARQUET_METADATA_BYTES = 16 * MIB
DEFAULT_MAX_SCHEMA_DEPTH = 8
DEFAULT_MAX_PARQUET_OUTPUT_BYTES = 512 * MIB
DEFAULT_MAX_COLUMN_NAME_LENGTH = 256
DEFAULT_THRIFT_STRING_SIZE_LIMIT = 10 * MIB
DEFAULT_THRIFT_CONTAINER_SIZE_LIMIT = 100_000
DEFAULT_READ_CHUNK_BYTES = 1 * MIB


def _require_positive_int(name: str, value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ProcessingConfigInvalidError(f"Limit {name} must be a positive integer.")


def _require_non_negative_int(name: str, value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ProcessingConfigInvalidError(f"Limit {name} must be a non-negative integer.")


@dataclass(frozen=True, slots=True)
class ProcessingLimits:
    """Explicit, validated resource bounds required for every processing call."""

    max_input_bytes: int = DEFAULT_MAX_INPUT_BYTES
    max_rows: int = DEFAULT_MAX_ROWS
    max_columns: int = DEFAULT_MAX_COLUMNS
    batch_size: int = DEFAULT_BATCH_SIZE
    csv_inference_block_bytes: int = DEFAULT_CSV_INFERENCE_BLOCK_BYTES
    max_csv_field_bytes: int = DEFAULT_MAX_CSV_FIELD_BYTES
    max_parquet_row_groups: int = DEFAULT_MAX_PARQUET_ROW_GROUPS
    max_parquet_total_uncompressed_bytes: int = DEFAULT_MAX_PARQUET_TOTAL_UNCOMPRESSED_BYTES
    max_parquet_row_group_uncompressed_bytes: int = DEFAULT_MAX_PARQUET_ROW_GROUP_UNCOMPRESSED_BYTES
    max_parquet_metadata_bytes: int = DEFAULT_MAX_PARQUET_METADATA_BYTES
    max_schema_depth: int = DEFAULT_MAX_SCHEMA_DEPTH
    max_parquet_output_bytes: int = DEFAULT_MAX_PARQUET_OUTPUT_BYTES
    max_column_name_length: int = DEFAULT_MAX_COLUMN_NAME_LENGTH
    thrift_string_size_limit: int = DEFAULT_THRIFT_STRING_SIZE_LIMIT
    thrift_container_size_limit: int = DEFAULT_THRIFT_CONTAINER_SIZE_LIMIT
    read_chunk_bytes: int = DEFAULT_READ_CHUNK_BYTES

    def __post_init__(self) -> None:
        positive_fields = (
            ("max_input_bytes", self.max_input_bytes),
            ("max_columns", self.max_columns),
            ("batch_size", self.batch_size),
            ("csv_inference_block_bytes", self.csv_inference_block_bytes),
            ("max_csv_field_bytes", self.max_csv_field_bytes),
            ("max_parquet_row_groups", self.max_parquet_row_groups),
            (
                "max_parquet_total_uncompressed_bytes",
                self.max_parquet_total_uncompressed_bytes,
            ),
            (
                "max_parquet_row_group_uncompressed_bytes",
                self.max_parquet_row_group_uncompressed_bytes,
            ),
            ("max_parquet_metadata_bytes", self.max_parquet_metadata_bytes),
            ("max_schema_depth", self.max_schema_depth),
            ("max_parquet_output_bytes", self.max_parquet_output_bytes),
            ("max_column_name_length", self.max_column_name_length),
            ("thrift_string_size_limit", self.thrift_string_size_limit),
            ("thrift_container_size_limit", self.thrift_container_size_limit),
            ("read_chunk_bytes", self.read_chunk_bytes),
        )
        for field_name, val in positive_fields:
            _require_positive_int(field_name, val)

        _require_non_negative_int("max_rows", self.max_rows)

        if (
            self.max_parquet_row_group_uncompressed_bytes
            > self.max_parquet_total_uncompressed_bytes
        ):
            raise ProcessingConfigInvalidError(
                "max_parquet_row_group_uncompressed_bytes must not exceed "
                "max_parquet_total_uncompressed_bytes."
            )
