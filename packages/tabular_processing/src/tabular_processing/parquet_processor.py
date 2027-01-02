"""Full metadata preflight and bounded batch validation for Apache Parquet (TASK 2.3).

Design guarantees:
- Requires a seekable ``BinaryIO`` source; never loads the full file into RAM.
- Validates magic bytes, footer length, metadata bounds, row/column/row-group
  limits, uncompressed byte budgets, schema depth, column names, and the flat
  scalar Arrow type allowlist BEFORE decoding any data page.
- Uses conservative ``ParquetFile`` options (``memory_map=False``,
  ``pre_buffer=False``, ``page_checksum_verification=True``, explicit Thrift
  limits, ``schema_depth_limit``) and scans every row group and column in
  bounded ``iter_batches(..., use_threads=False, use_pandas_metadata=False)``.
- Compares actual scanned row count against metadata row count.
"""

from __future__ import annotations

import io
import struct
from typing import BinaryIO

import pyarrow as pa
import pyarrow.parquet as pq

from tabular_processing.errors import (
    DatasetFileEmptyError,
    DatasetFileTooLargeError,
    DatasetTooManyColumnsError,
    DatasetTooManyRowsError,
    ParquetCorruptError,
    ParquetMetadataInvalidError,
    ParquetResourceLimitError,
    ProcessingConfigInvalidError,
    ProcessingError,
    ProcessingInternalError,
    ProcessingSourceNotSeekableError,
)
from tabular_processing.limits import ProcessingLimits
from tabular_processing.models import InputFormat, ProcessingResult, ProcessingStats
from tabular_processing.schema import build_canonical_schema_json, validate_arrow_schema

_PARQUET_MAGIC = b"PAR1"
_MIN_PARQUET_BYTES = 12


def _preflight_binary_bounds(source: BinaryIO, limits: ProcessingLimits) -> int:
    """Validate seekability, file size, leading/trailing PAR1 magic, and footer size."""
    try:
        is_seekable = bool(source.seekable())
    except Exception as exc:
        raise ProcessingSourceNotSeekableError() from exc
    if not is_seekable:
        raise ProcessingSourceNotSeekableError()

    try:
        source.seek(0, io.SEEK_END)
        file_size = int(source.tell())
    except (OSError, io.UnsupportedOperation, ValueError) as exc:
        raise ProcessingSourceNotSeekableError() from exc

    if file_size == 0:
        raise DatasetFileEmptyError()
    if file_size > limits.max_input_bytes:
        raise DatasetFileTooLargeError()
    if file_size < _MIN_PARQUET_BYTES:
        raise ParquetCorruptError()

    source.seek(0, io.SEEK_SET)
    header = source.read(4)
    if header != _PARQUET_MAGIC:
        raise ParquetCorruptError("Invalid Parquet header magic bytes.")

    source.seek(file_size - 8, io.SEEK_SET)
    tail = source.read(8)
    if len(tail) != 8 or tail[4:] != _PARQUET_MAGIC:
        raise ParquetCorruptError("Invalid or truncated Parquet footer magic bytes.")

    footer_len = int(struct.unpack("<I", tail[:4])[0])
    if footer_len == 0 or footer_len > file_size - _MIN_PARQUET_BYTES:
        raise ParquetCorruptError("Parquet footer length is invalid.")
    if footer_len > limits.max_parquet_metadata_bytes:
        raise ParquetResourceLimitError("Parquet metadata exceeds configured byte limit.")

    source.seek(0, io.SEEK_SET)
    return file_size


def _validate_metadata_limits(
    metadata: pq.FileMetaData,
    limits: ProcessingLimits,
) -> tuple[int, int, int]:
    """Validate metadata counts and uncompressed size budgets before reading pages."""
    num_row_groups = int(metadata.num_row_groups)
    num_rows = int(metadata.num_rows)
    num_columns = int(metadata.num_columns)

    if num_row_groups < 0 or num_rows < 0 or num_columns < 0:
        raise ParquetMetadataInvalidError("Parquet metadata contains negative counts.")
    if num_columns > limits.max_columns:
        raise DatasetTooManyColumnsError()
    if num_row_groups > limits.max_parquet_row_groups:
        raise ParquetResourceLimitError("Parquet row-group count exceeds configured limit.")
    if num_rows > limits.max_rows:
        raise DatasetTooManyRowsError()

    total_uncompressed = 0
    for rg_idx in range(num_row_groups):
        rg = metadata.row_group(rg_idx)
        rg_declared_bytes = int(rg.total_byte_size)
        if rg_declared_bytes < 0:
            raise ParquetMetadataInvalidError("Parquet row group declares negative byte size.")
        rg_col_sum = 0
        for col_idx in range(rg.num_columns):
            col_meta = rg.column(col_idx)
            col_uncompressed = int(col_meta.total_uncompressed_size)
            if col_uncompressed < 0:
                raise ParquetMetadataInvalidError(
                    "Parquet column chunk declares negative uncompressed size."
                )
            rg_col_sum += col_uncompressed
        rg_effective = max(rg_declared_bytes, rg_col_sum)
        if rg_effective > limits.max_parquet_row_group_uncompressed_bytes:
            raise ParquetResourceLimitError(
                "Parquet row-group uncompressed size exceeds configured limit."
            )
        total_uncompressed += rg_effective
        if total_uncompressed > limits.max_parquet_total_uncompressed_bytes:
            raise ParquetResourceLimitError(
                "Parquet total uncompressed size exceeds configured limit."
            )

    return num_rows, num_row_groups, total_uncompressed


def inspect_and_validate_parquet(
    source: BinaryIO,
    *,
    limits: ProcessingLimits | None = None,
) -> ProcessingResult:
    """Validate Parquet metadata, schema, checksums, and all data batches incrementally."""
    if limits is not None and not isinstance(limits, ProcessingLimits):
        raise ProcessingConfigInvalidError("limits must be a ProcessingLimits instance.")
    resolved_limits = limits or ProcessingLimits()
    file_size = _preflight_binary_bounds(source, resolved_limits)

    try:
        pf = pq.ParquetFile(
            source,
            memory_map=False,
            pre_buffer=False,
            thrift_string_size_limit=resolved_limits.thrift_string_size_limit,
            thrift_container_size_limit=resolved_limits.thrift_container_size_limit,
            schema_depth_limit=resolved_limits.max_schema_depth,
            page_checksum_verification=True,
            arrow_extensions_enabled=True,
        )
    except ProcessingError:
        raise
    except (pa.ArrowInvalid, pa.ArrowException, OSError) as exc:
        msg = str(exc).lower()
        if "depth" in msg or "thrift" in msg or "limit" in msg:
            raise ParquetResourceLimitError() from exc
        raise ParquetCorruptError() from exc
    except Exception as exc:
        raise ProcessingInternalError() from exc

    metadata = pf.metadata
    schema = pf.schema_arrow

    metadata_row_count, num_row_groups, total_uncompressed = _validate_metadata_limits(
        metadata, resolved_limits
    )
    columns = validate_arrow_schema(
        schema,
        max_columns=resolved_limits.max_columns,
        max_column_name_length=resolved_limits.max_column_name_length,
        max_schema_depth=resolved_limits.max_schema_depth,
        is_csv=False,
    )

    expected_names = list(schema.names)
    expected_types = [field.type for field in schema]
    actual_rows = 0
    batches_processed = 0
    row_groups_processed = 0

    try:
        for rg_idx in range(num_row_groups):
            rg_rows = 0
            for batch in pf.iter_batches(
                batch_size=resolved_limits.batch_size,
                row_groups=[rg_idx],
                columns=None,
                use_threads=False,
                use_pandas_metadata=False,
            ):
                if (
                    list(batch.schema.names) != expected_names
                    or [f.type for f in batch.schema] != expected_types
                ):
                    raise ParquetMetadataInvalidError(
                        "Parquet batch schema does not match file schema."
                    )
                batches_processed += 1
                actual_rows += batch.num_rows
                rg_rows += batch.num_rows
                if actual_rows > resolved_limits.max_rows:
                    raise DatasetTooManyRowsError()
            expected_rg_rows = int(metadata.row_group(rg_idx).num_rows)
            if rg_rows != expected_rg_rows:
                raise ParquetMetadataInvalidError(
                    "Parquet row-group actual row count does not match metadata."
                )
            row_groups_processed += 1
    except ProcessingError:
        raise
    except (pa.ArrowInvalid, pa.ArrowException, OSError) as exc:
        raise ParquetCorruptError() from exc
    except Exception as exc:
        raise ProcessingInternalError() from exc

    if actual_rows != metadata_row_count:
        raise ParquetMetadataInvalidError(
            "Parquet actual row count does not match metadata row count."
        )

    schema_json = build_canonical_schema_json(columns=columns, row_count=actual_rows)
    return ProcessingResult(
        input_format=InputFormat.PARQUET,
        row_count=actual_rows,
        column_count=len(columns),
        schema_json=schema_json,
        columns=columns,
        parser_name="pyarrow",
        parser_version=str(pa.__version__),
        schema_contract_version=int(schema_json["schema_version"]),
        converted_to_parquet=False,
        output_size_bytes=None,
        stats=ProcessingStats(
            input_bytes=file_size,
            batches_processed=batches_processed,
            row_groups_processed=row_groups_processed,
            uncompressed_bytes=total_uncompressed,
            metadata_row_count=metadata_row_count,
        ),
    )
