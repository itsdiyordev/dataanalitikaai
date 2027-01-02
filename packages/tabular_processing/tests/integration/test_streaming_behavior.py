"""Streaming guarantees: bounded batches, no full-table reads, early abort (TASK 2.3)."""

import io
from unittest.mock import patch

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from conftest import make_parquet_bytes
from tabular_processing import (
    DatasetTooManyRowsError,
    ProcessingLimits,
    inspect_and_validate_parquet,
    process_csv_to_parquet,
)


def test_csv_streams_multiple_bounded_batches_without_read_csv_or_read_all() -> None:
    rows = ["id,value\n"] + [f"{i},{i * 2}\n" for i in range(5_000)]
    csv_bytes = "".join(rows).encode("utf-8")
    sink = io.BytesIO()

    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Full-table read API must NEVER be called!")

    with patch.object(pacsv, "read_csv", forbidden), patch.object(pq, "read_table", forbidden):
        res = process_csv_to_parquet(
            io.BytesIO(csv_bytes),
            sink,
            limits=ProcessingLimits(batch_size=500, csv_inference_block_bytes=16_384),
        )

    assert res.row_count == 5_000
    assert res.stats.batches_processed >= 10
    assert res.output_size_bytes == len(sink.getvalue())


def test_parquet_streams_multiple_bounded_batches_and_never_calls_read_table() -> None:
    tbl = pa.table({"id": list(range(3_000)), "v": [f"row_{i}" for i in range(3_000)]})
    data = make_parquet_bytes(tbl, row_group_size=750)

    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("pq.read_table must NEVER be called!")

    with patch.object(pq, "read_table", forbidden):
        res = inspect_and_validate_parquet(
            io.BytesIO(data),
            limits=ProcessingLimits(batch_size=400),
        )

    assert res.row_count == 3_000
    assert res.stats.row_groups_processed == 4
    assert res.stats.batches_processed >= 8


def test_csv_early_termination_on_row_limit_closes_reader() -> None:
    rows = ["id,value\n"] + [f"{i},{i}\n" for i in range(5_000)]
    csv_bytes = "".join(rows).encode("utf-8")
    sink = io.BytesIO()

    with pytest.raises(DatasetTooManyRowsError):
        process_csv_to_parquet(
            io.BytesIO(csv_bytes),
            sink,
            limits=ProcessingLimits(
                max_rows=300,
                batch_size=100,
                csv_inference_block_bytes=8_192,
            ),
        )
