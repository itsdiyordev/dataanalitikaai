"""Comprehensive CSV unit tests covering dialect, encoding, inference, and limits (TASK 2.3)."""

import io

import pyarrow.parquet as pq
import pytest

from tabular_processing import (
    CsvEncodingUnsupportedError,
    CsvHeaderInvalidError,
    CsvMalformedRowError,
    CsvProcessingOptions,
    CsvTypeMismatchError,
    DatasetDuplicateColumnError,
    DatasetFileEmptyError,
    DatasetFileTooLargeError,
    DatasetTooManyColumnsError,
    DatasetTooManyRowsError,
    InputFormat,
    ProcessingConfigInvalidError,
    ProcessingLimits,
    process_csv_to_parquet,
)


def _run_csv(
    data: bytes,
    *,
    options: CsvProcessingOptions | None = None,
    limits: ProcessingLimits | None = None,
) -> tuple[object, bytes]:
    sink = io.BytesIO()
    res = process_csv_to_parquet(io.BytesIO(data), sink, options=options, limits=limits)
    return res, sink.getvalue()


def test_valid_utf8_and_bom_and_unicode() -> None:
    raw = "\ufeffid,город,amount\n1,Москва,12.5\n2,Tashkent,99.0\n".encode()
    res, pq_bytes = _run_csv(raw)
    assert res.input_format is InputFormat.CSV  # type: ignore[attr-defined]
    assert res.row_count == 2  # type: ignore[attr-defined]
    assert res.column_count == 3  # type: ignore[attr-defined]
    assert res.converted_to_parquet is True  # type: ignore[attr-defined]
    assert [c.name for c in res.columns] == ["id", "город", "amount"]  # type: ignore[attr-defined]
    assert res.output_size_bytes == len(pq_bytes)  # type: ignore[attr-defined]
    table = pq.read_table(io.BytesIO(pq_bytes))
    assert table.column("город").to_pylist() == ["Москва", "Tashkent"]


def test_quoted_delimiters_multiline_and_alternate_delimiter() -> None:
    raw = b'id;note\n1;"hello; world"\n2;"line1\nline2"\n'
    opts = CsvProcessingOptions(delimiter=";", newlines_in_values=True)
    res, pq_bytes = _run_csv(raw, options=opts)
    assert res.row_count == 2  # type: ignore[attr-defined]
    tbl = pq.read_table(io.BytesIO(pq_bytes))
    assert tbl.column("note").to_pylist() == ["hello; world", "line1\nline2"]


def test_header_only_csv_returns_zero_rows() -> None:
    res, pq_bytes = _run_csv(b"id,name\n")
    assert res.row_count == 0  # type: ignore[attr-defined]
    assert res.column_count == 2  # type: ignore[attr-defined]
    pf = pq.ParquetFile(io.BytesIO(pq_bytes))
    assert pf.metadata.num_rows == 0
    assert pf.schema_arrow.names == ["id", "name"]


def test_empty_file_and_header_errors() -> None:
    with pytest.raises(DatasetFileEmptyError):
        _run_csv(b"")
    with pytest.raises(DatasetFileEmptyError):
        _run_csv(b"\xef\xbb\xbf")
    with pytest.raises(CsvHeaderInvalidError):
        _run_csv(b"   \n1,2\n")
    with pytest.raises(CsvHeaderInvalidError):
        _run_csv(b"id,,name\n1,2,3\n")
    with pytest.raises(Duplicate := DatasetDuplicateColumnError):
        _run_csv(b"id,id\n1,2\n")
    assert Duplicate is DatasetDuplicateColumnError


def test_encoding_rejections() -> None:
    with pytest.raises(CsvEncodingUnsupportedError):
        _run_csv("id,city\n1,Москва\n".encode("cp1251"))
    with pytest.raises(CsvEncodingUnsupportedError):
        _run_csv(b"\xff\xfe" + "id,a\n1,2\n".encode("utf-16-le"))
    with pytest.raises(CsvEncodingUnsupportedError):
        _run_csv(b"id,a\n1,ok\x00bad\n")
    with pytest.raises(CsvEncodingUnsupportedError):
        _run_csv(b"\xef\xbb\xbfid,a\n1,2\n", options=CsvProcessingOptions(allow_utf8_bom=False))


def test_malformed_quoting_and_inconsistent_widths() -> None:
    with pytest.raises(CsvMalformedRowError):
        _run_csv(b'id,name\n1,"unterminated\n2,ok\n')
    with pytest.raises(CsvMalformedRowError):
        _run_csv(b"id,a,b\n1,2\n")
    with pytest.raises(CsvMalformedRowError):
        _run_csv(b"id,a\n1,2,3\n")


def test_type_mismatch_in_later_batch_fails_closed() -> None:
    lines = ["id,val\n"] + [f"{i},{i * 10}\n" for i in range(400)] + ["401,not_a_number\n"]
    raw = "".join(lines).encode()
    with pytest.raises(CsvTypeMismatchError):
        _run_csv(raw, limits=ProcessingLimits(csv_inference_block_bytes=2048, batch_size=128))


def test_leading_zero_override_and_null_token_policy() -> None:
    raw = b"customer_id,tag\n00123,NA\n00456,NULL\n00789,\n"
    # Default: NA, NULL, and empty string are preserved literally (strings_can_be_null=False).
    res_lit, pq_lit = _run_csv(
        raw,
        options=CsvProcessingOptions(column_types={"customer_id": "string"}),
    )
    assert res_lit.columns[0].type == "string"  # type: ignore[attr-defined]
    tbl_lit = pq.read_table(io.BytesIO(pq_lit))
    assert tbl_lit.column("customer_id").to_pylist() == ["00123", "00456", "00789"]
    assert tbl_lit.column("tag").to_pylist() == ["NA", "NULL", ""]

    # Explicit null tokens configured:
    _, pq_null = _run_csv(
        raw,
        options=CsvProcessingOptions(
            column_types={"customer_id": "string"},
            null_values=("NA", "NULL", ""),
            strings_can_be_null=True,
        ),
    )
    tbl_null = pq.read_table(io.BytesIO(pq_null))
    assert tbl_null.column("tag").to_pylist() == [None, None, None]

    # Unknown override column rejected explicitly.
    with pytest.raises(ProcessingConfigInvalidError):
        _run_csv(raw, options=CsvProcessingOptions(column_types={"missing": "string"}))


def test_csv_resource_limits() -> None:
    raw = b"id,name\n1,alice\n2,bob\n3,carol\n"
    with pytest.raises(DatasetFileTooLargeError):
        _run_csv(raw, limits=ProcessingLimits(max_input_bytes=10))
    with pytest.raises(DatasetTooManyRowsError):
        _run_csv(raw, limits=ProcessingLimits(max_rows=2))
    with pytest.raises(DatasetTooManyColumnsError):
        _run_csv(raw, limits=ProcessingLimits(max_columns=1))
    with pytest.raises(CsvMalformedRowError):
        _run_csv(
            b"id,note\n1," + b"x" * 200 + b"\n",
            limits=ProcessingLimits(max_csv_field_bytes=100),
        )
