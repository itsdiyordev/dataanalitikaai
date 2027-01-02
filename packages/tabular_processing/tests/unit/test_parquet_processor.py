"""Comprehensive Parquet validation unit tests (TASK 2.3)."""

import io
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from conftest import NonSeekableReader, make_extension_table, make_parquet_bytes
from tabular_processing import (
    DatasetDuplicateColumnError,
    DatasetFileEmptyError,
    DatasetFileTooLargeError,
    DatasetSchemaInvalidError,
    DatasetTooManyColumnsError,
    DatasetTooManyRowsError,
    InputFormat,
    ParquetCorruptError,
    ParquetResourceLimitError,
    ParquetSchemaUnsupportedError,
    ProcessingLimits,
    ProcessingSourceNotSeekableError,
    inspect_and_validate_parquet,
)


def test_valid_parquet_multi_row_group_and_empty() -> None:
    tbl = pa.table({"id": list(range(100)), "name": [f"r{i}" for i in range(100)]})
    data = make_parquet_bytes(tbl, row_group_size=25, write_page_checksum=True)
    res = inspect_and_validate_parquet(io.BytesIO(data), limits=ProcessingLimits(batch_size=10))
    assert res.input_format is InputFormat.PARQUET
    assert res.converted_to_parquet is False
    assert res.output_size_bytes is None
    assert res.row_count == 100
    assert res.column_count == 2
    assert res.stats.row_groups_processed == 4
    assert res.stats.batches_processed >= 4
    assert res.stats.metadata_row_count == 100

    empty_tbl = pa.table({"id": pa.array([], type=pa.int64())})
    empty_data = make_parquet_bytes(empty_tbl)
    empty_res = inspect_and_validate_parquet(io.BytesIO(empty_data))
    assert empty_res.row_count == 0
    assert empty_res.column_count == 1


def test_non_seekable_empty_and_corrupt_parquet() -> None:
    tbl = pa.table({"id": [1, 2, 3]})
    data = make_parquet_bytes(tbl)

    with pytest.raises(ProcessingSourceNotSeekableError):
        inspect_and_validate_parquet(NonSeekableReader(data))  # type: ignore[arg-type]

    with pytest.raises(DatasetFileEmptyError):
        inspect_and_validate_parquet(io.BytesIO(b""))

    with pytest.raises(ParquetCorruptError):
        inspect_and_validate_parquet(io.BytesIO(b"NOT_PARQUET_AT_ALL"))

    with pytest.raises(ParquetCorruptError):
        inspect_and_validate_parquet(io.BytesIO(data[:-4]))

    with pytest.raises(ParquetCorruptError):
        # Corrupt declared footer length.
        bad = bytearray(data)
        bad[-8:-4] = struct.pack("<I", len(data) + 100)
        inspect_and_validate_parquet(io.BytesIO(bytes(bad)))


def test_corrupt_data_page_detected_by_checksum_verification() -> None:
    tbl = pa.table({"id": list(range(500)), "val": [f"row-{i}-payload" for i in range(500)]})
    data = bytearray(make_parquet_bytes(tbl, row_group_size=250, write_page_checksum=True))
    # Flip bytes inside the first data page (past PAR1 header, before footer).
    data[40] ^= 0xFF
    data[41] ^= 0xAA
    with pytest.raises(ParquetCorruptError):
        inspect_and_validate_parquet(io.BytesIO(bytes(data)))


def test_schema_rejections_nested_extension_duplicate_and_empty_name() -> None:
    # Nested schema
    nested = pa.table({"x": [{"a": 1}, {"a": 2}]})
    with pytest.raises(ParquetSchemaUnsupportedError):
        inspect_and_validate_parquet(io.BytesIO(make_parquet_bytes(nested)))

    # Extension type
    ext_tbl = make_extension_table()
    with pytest.raises(ParquetSchemaUnsupportedError):
        inspect_and_validate_parquet(io.BytesIO(make_parquet_bytes(ext_tbl)))

    # Duplicate column name
    dup_tbl = pa.Table.from_arrays(
        [pa.array([1]), pa.array([2])],
        names=["id", "id"],
    )
    with pytest.raises(DatasetDuplicateColumnError):
        inspect_and_validate_parquet(io.BytesIO(make_parquet_bytes(dup_tbl)))

    # Empty column name
    empty_col = pa.Table.from_arrays([pa.array([1])], names=[""])
    with pytest.raises(DatasetSchemaInvalidError):
        inspect_and_validate_parquet(io.BytesIO(make_parquet_bytes(empty_col)))


def test_parquet_resource_limits() -> None:
    tbl = pa.table({"a": list(range(200)), "b": [f"v{i}" for i in range(200)]})
    data = make_parquet_bytes(tbl, row_group_size=50)

    with pytest.raises(DatasetFileTooLargeError):
        inspect_and_validate_parquet(io.BytesIO(data), limits=ProcessingLimits(max_input_bytes=16))
    with pytest.raises(DatasetTooManyColumnsError):
        inspect_and_validate_parquet(io.BytesIO(data), limits=ProcessingLimits(max_columns=1))
    with pytest.raises(DatasetTooManyRowsError):
        inspect_and_validate_parquet(io.BytesIO(data), limits=ProcessingLimits(max_rows=50))
    with pytest.raises(ParquetResourceLimitError):
        inspect_and_validate_parquet(
            io.BytesIO(data), limits=ProcessingLimits(max_parquet_row_groups=2)
        )
    with pytest.raises(ParquetResourceLimitError):
        inspect_and_validate_parquet(
            io.BytesIO(data), limits=ProcessingLimits(max_parquet_metadata_bytes=10)
        )
    with pytest.raises(ParquetResourceLimitError):
        inspect_and_validate_parquet(
            io.BytesIO(data),
            limits=ProcessingLimits(
                max_parquet_total_uncompressed_bytes=50,
                max_parquet_row_group_uncompressed_bytes=50,
            ),
        )
    # Schema depth limit
    deep = pa.table({"d": [[{"k": 1}]]})
    with pytest.raises(ParquetResourceLimitError):
        inspect_and_validate_parquet(
            io.BytesIO(make_parquet_bytes(deep)),
            limits=ProcessingLimits(max_schema_depth=1),
        )
    # Ensure pq.ParquetFile is not bypassed
    assert pq.ParquetFile(io.BytesIO(data)).metadata.num_rows == 200
