"""Integration tests for CSV-to-Parquet round-trip conversion (TASK 2.3)."""

import io
from pathlib import Path

import pyarrow.parquet as pq

from tabular_processing import (
    CsvProcessingOptions,
    ProcessingLimits,
    inspect_and_validate_parquet,
    process_csv_to_parquet,
)


def test_csv_to_parquet_round_trip_and_multi_row_group(tmp_path: Path) -> None:
    csv_path = tmp_path / "source.csv"
    pq_path = tmp_path / "output.parquet"

    rows = ["order_id,sku,qty,price,note\n"]
    for i in range(1, 501):
        note = "" if i % 5 == 0 else f"item_{i}"
        rows.append(f"{i:06d},SKU-{i % 7},{i},{i * 1.25:.2f},{note}\n")
    original_bytes = "".join(rows).encode("utf-8")
    csv_path.write_bytes(original_bytes)

    options = CsvProcessingOptions(
        column_types={"order_id": "string"},
        null_values=("",),
        strings_can_be_null=True,
        parquet_row_group_size=125,
        parquet_compression="zstd",
    )
    limits = ProcessingLimits(batch_size=100, csv_inference_block_bytes=16_384)

    with csv_path.open("rb") as src, pq_path.open("w+b") as sink:
        res = process_csv_to_parquet(src, sink, options=options, limits=limits)

    assert res.row_count == 500
    assert res.column_count == 5
    assert res.converted_to_parquet is True
    assert res.output_size_bytes == pq_path.stat().st_size
    assert res.stats.batches_processed >= 5
    assert res.stats.row_groups_processed == 4

    # Source file MUST remain completely unmodified.
    assert csv_path.read_bytes() == original_bytes

    # Reopen generated Parquet and validate independently.
    with pq_path.open("rb") as pq_src:
        val_res = inspect_and_validate_parquet(pq_src, limits=limits)
        assert val_res.row_count == 500
        assert val_res.column_count == 5
        assert val_res.converted_to_parquet is False
        assert val_res.stats.row_groups_processed == 4
        assert [c.name for c in val_res.columns] == ["order_id", "sku", "qty", "price", "note"]

    table = pq.read_table(pq_path)
    assert table.column("order_id").to_pylist()[:3] == ["000001", "000002", "000003"]
    assert table.column("note").to_pylist()[4] is None
    assert table.column("note").to_pylist()[0] == "item_1"

    # No stray temp files created by the processing engine.
    assert sorted(p.name for p in tmp_path.iterdir()) == ["output.parquet", "source.csv"]


def test_in_memory_csv_sink_footer_valid() -> None:
    src = io.BytesIO(b"a,b\n1,hello\n2,world\n")
    sink = io.BytesIO()
    res = process_csv_to_parquet(src, sink)
    assert res.row_count == 2
    out = sink.getvalue()
    assert out.startswith(b"PAR1") and out.endswith(b"PAR1")
