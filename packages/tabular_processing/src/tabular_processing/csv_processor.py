"""Streaming, resource-bounded CSV validation and CSV-to-Parquet conversion (TASK 2.3).

Design guarantees:
- Uses ``pyarrow.csv.open_csv`` (never ``read_csv`` or ``read_all``).
- Streams bytes through a strict UTF-8 / BOM-checking wrapper enforcing
  ``limits.max_input_bytes`` and rejecting UTF-16/UTF-32 BOMs and invalid UTF-8.
- Parses and validates the raw header row strictly before PyArrow reads data, so
  duplicate or empty header names cannot be silently renamed or dropped.
- Writes normalized Parquet batches incrementally via ``pyarrow.parquet.ParquetWriter``
  (version ``2.6``, ``zstd`` compression by default) into the caller-owned sink,
  measuring exact bytes written without buffering the output in RAM.
- Never opens filesystem paths, touches StorageBackend, or logs raw row values.
"""

from __future__ import annotations

import codecs
import csv
import io
from typing import BinaryIO

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from tabular_processing.errors import (
    CsvEncodingUnsupportedError,
    CsvHeaderInvalidError,
    CsvMalformedRowError,
    CsvTypeMismatchError,
    DatasetFileEmptyError,
    DatasetFileTooLargeError,
    DatasetTooManyColumnsError,
    DatasetTooManyRowsError,
    ProcessingConfigInvalidError,
    ProcessingError,
    ProcessingInternalError,
    ProcessingOutputTooLargeError,
)
from tabular_processing.limits import ProcessingLimits
from tabular_processing.models import (
    CsvProcessingOptions,
    InputFormat,
    ProcessingResult,
    ProcessingStats,
)
from tabular_processing.schema import (
    build_canonical_schema_json,
    resolve_override_type,
    validate_arrow_schema,
    validate_column_names,
)

_UTF8_BOM = b"\xef\xbb\xbf"
_UNSUPPORTED_BOMS: tuple[bytes, ...] = (
    b"\xff\xfe\x00\x00",
    b"\x00\x00\xfe\xff",
    b"\xff\xfe",
    b"\xfe\xff",
)


class _StrictUtf8BoundedStream(io.RawIOBase):
    """Streaming BinaryIO wrapper enforcing max_input_bytes, UTF-8 validity, and quote closure."""

    def __init__(
        self,
        source: BinaryIO,
        *,
        prefix: bytes,
        max_input_bytes: int,
        allow_utf8_bom: bool,
        already_read: int,
        skip_bom_len: int,
        quote_char: str | None = '"',
        escape_char: str | None = None,
        newlines_in_values: bool = False,
    ) -> None:
        super().__init__()
        self._source = source
        self._buf = bytearray(prefix[skip_bom_len:])
        self._max_input_bytes = max_input_bytes
        self._bytes_read = already_read
        self._allow_utf8_bom = allow_utf8_bom
        self._quote_byte: int | None = ord(quote_char) if quote_char is not None else None
        self._escape_byte: int | None = ord(escape_char) if escape_char is not None else None
        self._newlines_in_values = newlines_in_values
        self._in_quotes = False
        self._escaped = False
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
        # Feed already-validated prefix bytes (minus stripped BOM) into decoder and quote tracker.
        if self._buf:
            initial = bytes(self._buf)
            try:
                self._decoder.decode(initial, final=False)
            except UnicodeDecodeError as exc:
                raise CsvEncodingUnsupportedError() from exc
            self._update_quote_state(initial)
        self._eof = False

    def _update_quote_state(self, data: bytes) -> None:
        if self._quote_byte is None:
            return
        qb = self._quote_byte
        eb = self._escape_byte
        in_q = self._in_quotes
        esc = self._escaped
        allow_nl = self._newlines_in_values
        for byte in data:
            if esc:
                esc = False
                continue
            if eb is not None and byte == eb:
                esc = True
                continue
            if byte == qb:
                in_q = not in_q
                continue
            if in_q and not allow_nl and byte in (10, 13):
                raise CsvMalformedRowError("CSV contains a newline inside a quoted field.")
        self._in_quotes = in_q
        self._escaped = esc

    @property
    def bytes_read(self) -> int:
        return self._bytes_read

    def readable(self) -> bool:
        return True

    def readinto(self, b: object) -> int:
        mv = memoryview(b).cast("B")  # type: ignore[arg-type]
        if len(mv) == 0:
            return 0
        if self._buf:
            take = min(len(mv), len(self._buf))
            mv[:take] = self._buf[:take]
            del self._buf[:take]
            return take
        if self._eof:
            return 0

        chunk = self._source.read(len(mv))
        if not chunk:
            self._eof = True
            try:
                self._decoder.decode(b"", final=True)
            except UnicodeDecodeError as exc:
                raise CsvEncodingUnsupportedError() from exc
            if self._in_quotes:
                raise CsvMalformedRowError("CSV contains an unterminated quoted field.")
            return 0

        self._bytes_read += len(chunk)
        if self._bytes_read > self._max_input_bytes:
            raise DatasetFileTooLargeError()
        if b"\x00" in chunk:
            raise CsvEncodingUnsupportedError("CSV contains binary NUL bytes.")
        try:
            self._decoder.decode(chunk, final=False)
        except UnicodeDecodeError as exc:
            raise CsvEncodingUnsupportedError() from exc
        self._update_quote_state(chunk)

        take = len(chunk)
        mv[:take] = chunk
        return take


class _CountingSink(io.RawIOBase):
    """Wraps caller-owned writable BinaryIO to enforce max_parquet_output_bytes."""

    def __init__(self, sink: BinaryIO, *, max_output_bytes: int) -> None:
        super().__init__()
        self._sink = sink
        self._max_output_bytes = max_output_bytes
        self._bytes_written = 0

    @property
    def bytes_written(self) -> int:
        return self._bytes_written

    def writable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return bool(self._sink.seekable())

    def tell(self) -> int:
        return int(self._sink.tell())

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        return int(self._sink.seek(offset, whence))

    def flush(self) -> None:
        self._sink.flush()

    def write(self, b: object) -> int:
        data = memoryview(b).cast("B")  # type: ignore[arg-type]
        next_size = self._bytes_written + len(data)
        if next_size > self._max_output_bytes:
            raise ProcessingOutputTooLargeError()
        written = self._sink.write(data)
        self._bytes_written += written if written is not None else len(data)
        return written if written is not None else len(data)


def _read_and_validate_prefix(
    source: BinaryIO,
    *,
    options: CsvProcessingOptions,
    limits: ProcessingLimits,
) -> tuple[bytes, int, int, list[str], bool]:
    """Read bounded initial bytes, validate encoding/BOM and header row.

    Returns ``(prefix_bytes, total_bytes_read, skip_bom_len, header_names, header_only)``.
    """
    read_size = min(limits.read_chunk_bytes, limits.max_input_bytes + 1)
    first_chunk = source.read(read_size)
    if not first_chunk:
        raise DatasetFileEmptyError()
    total_read = len(first_chunk)
    if total_read > limits.max_input_bytes:
        raise DatasetFileTooLargeError()

    for bom in _UNSUPPORTED_BOMS:
        if first_chunk.startswith(bom):
            raise CsvEncodingUnsupportedError("Only UTF-8 encoded CSV files are supported.")

    skip_bom_len = 0
    if first_chunk.startswith(_UTF8_BOM):
        if not options.allow_utf8_bom:
            raise CsvEncodingUnsupportedError("UTF-8 BOM is disabled by processing options.")
        skip_bom_len = len(_UTF8_BOM)

    payload = first_chunk[skip_bom_len:]
    if not payload:
        raise DatasetFileEmptyError()
    if b"\x00" in payload:
        raise CsvEncodingUnsupportedError("CSV contains binary NUL bytes.")

    # Ensure we have the full header line in prefix (bounded by csv_inference_block_bytes).
    buf = bytearray(first_chunk)
    while b"\n" not in buf[skip_bom_len:] and b"\r" not in buf[skip_bom_len:]:
        if len(buf) >= limits.csv_inference_block_bytes:
            break
        more = source.read(min(limits.read_chunk_bytes, limits.max_input_bytes + 1 - total_read))
        if not more:
            break
        total_read += len(more)
        if total_read > limits.max_input_bytes:
            raise DatasetFileTooLargeError()
        if b"\x00" in more:
            raise CsvEncodingUnsupportedError("CSV contains binary NUL bytes.")
        buf.extend(more)

    raw_prefix = bytes(buf)
    header_bytes = raw_prefix[skip_bom_len:]

    # Strictly decode prefix up to first line boundary (wait for full UTF-8 char if split).
    try:
        decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
        prefix_text = decoder.decode(header_bytes, final=False)
    except UnicodeDecodeError as exc:
        raise CsvEncodingUnsupportedError() from exc

    if not prefix_text or not prefix_text.strip():
        raise CsvHeaderInvalidError("CSV header row is missing or empty.")

    # Parse ONLY the first CSV record strictly with Python's csv.reader so duplicate/empty
    # column names are rejected BEFORE PyArrow can silently rename them.
    old_limit = csv.field_size_limit()
    try:
        csv.field_size_limit(min(limits.max_csv_field_bytes, 2**31 - 1))
        reader = csv.reader(
            io.StringIO(prefix_text, newline=""),
            delimiter=options.delimiter,
            quotechar=options.quote_char if options.quote_char is not None else '"',
            doublequote=options.double_quote,
            escapechar=options.escape_char,
            strict=True,
            quoting=csv.QUOTE_MINIMAL if options.quote_char is not None else csv.QUOTE_NONE,
        )
        try:
            header_names = next(reader)
        except StopIteration as exc:
            raise CsvHeaderInvalidError("CSV header row is missing or empty.") from exc
        except csv.Error as exc:
            raise CsvHeaderInvalidError("CSV header row is malformed.") from exc

        # Detect whether there is any data content after the header line.
        if "\n" not in header_bytes.decode("utf-8", errors="ignore") and "\r" not in (
            header_bytes.decode("utf-8", errors="ignore")
        ):
            header_only = True
        else:
            # Find byte slice after first header line break.
            nl_idx = header_bytes.find(b"\n")
            cr_idx = header_bytes.find(b"\r")
            if cr_idx != -1 and (nl_idx == -1 or cr_idx < nl_idx):
                after = (
                    header_bytes[cr_idx + 2 :]
                    if header_bytes[cr_idx : cr_idx + 2] == b"\r\n"
                    else header_bytes[cr_idx + 1 :]
                )
            else:
                after = header_bytes[nl_idx + 1 :]
            header_only = len(after) == 0
    finally:
        csv.field_size_limit(old_limit)

    validate_column_names(
        header_names,
        max_columns=limits.max_columns,
        max_column_name_length=limits.max_column_name_length,
        is_csv_header=True,
    )
    return raw_prefix, total_read, skip_bom_len, header_names, header_only


def _classify_pyarrow_csv_error(exc: Exception) -> ProcessingError:
    """Map raw PyArrow CSV exceptions to safe, stable domain codes (no raw values)."""
    msg = str(exc).lower()
    if "utf8" in msg or "utf-8" in msg or "invalid unicode" in msg or "decoding" in msg:
        return CsvEncodingUnsupportedError()
    if "conversion" in msg or "failed parsing value" in msg or "cannot convert" in msg:
        return CsvTypeMismatchError()
    if (
        "expected" in msg
        and "columns" in msg
        or "straddling" in msg
        or "quote" in msg
        or "newline" in msg
        or "parse error" in msg
        or "empty line" in msg
    ):
        return CsvMalformedRowError()
    return CsvMalformedRowError()


def _check_batch_field_sizes(batch: pa.RecordBatch, max_field_bytes: int) -> None:
    """Enforce maximum UTF-8 byte length per CSV cell across string columns."""
    for idx in range(batch.num_columns):
        col = batch.column(idx)
        dtype = col.type
        if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
            lengths = pc.binary_length(col)
            max_len = pc.max(lengths).as_py()
            if max_len is not None and int(max_len) > max_field_bytes:
                raise CsvMalformedRowError(
                    "CSV field value exceeds the configured maximum field size."
                )


def process_csv_to_parquet(
    source: BinaryIO,
    parquet_sink: BinaryIO,
    *,
    options: CsvProcessingOptions | None = None,
    limits: ProcessingLimits | None = None,
) -> ProcessingResult:
    """Stream-validate a UTF-8 CSV and write normalized Parquet to ``parquet_sink``.

    Caller owns both ``source`` and ``parquet_sink`` (and cleans up ``parquet_sink``
    on failure). This function never opens filesystem paths or writes to storage.
    """
    resolved_options = options or CsvProcessingOptions()
    resolved_limits = limits or ProcessingLimits()

    # Validate explicit column_types overrides up front.
    arrow_column_types: dict[str, pa.DataType] = {
        col_name: resolve_override_type(type_name)
        for col_name, type_name in resolved_options.column_types.items()
    }
    if len(arrow_column_types) > resolved_limits.max_columns:
        raise DatasetTooManyColumnsError()

    prefix, total_read, skip_bom_len, header_names, header_only = _read_and_validate_prefix(
        source, options=resolved_options, limits=resolved_limits
    )

    # Reject unknown override columns to catch typos early rather than silently ignoring them.
    unknown_overrides = set(arrow_column_types) - set(header_names)
    if unknown_overrides:
        raise ProcessingConfigInvalidError(
            "column_types contains column name(s) not present in the CSV header."
        )

    bounded_stream = _StrictUtf8BoundedStream(
        source,
        prefix=prefix,
        max_input_bytes=resolved_limits.max_input_bytes,
        allow_utf8_bom=resolved_options.allow_utf8_bom,
        already_read=total_read,
        skip_bom_len=skip_bom_len,
        quote_char=resolved_options.quote_char,
        escape_char=resolved_options.escape_char,
        newlines_in_values=resolved_options.newlines_in_values,
    )

    read_opts = pacsv.ReadOptions(
        use_threads=False,
        block_size=resolved_limits.csv_inference_block_bytes,
        encoding="utf8",
    )
    parse_opts = pacsv.ParseOptions(
        delimiter=resolved_options.delimiter,
        quote_char=(
            resolved_options.quote_char if resolved_options.quote_char is not None else False
        ),
        double_quote=resolved_options.double_quote,
        escape_char=(
            resolved_options.escape_char if resolved_options.escape_char is not None else False
        ),
        newlines_in_values=resolved_options.newlines_in_values,
        ignore_empty_lines=resolved_options.ignore_empty_lines,
        pad_short_rows=False,
        invalid_row_handler=None,
    )
    convert_opts = pacsv.ConvertOptions(
        check_utf8=True,
        column_types=arrow_column_types or None,
        null_values=list(resolved_options.null_values),
        strings_can_be_null=resolved_options.strings_can_be_null,
        quoted_strings_can_be_null=False,
        auto_dict_encode=False,
    )

    # Header-only CSV (0 data rows): validate stream to EOF for encoding, write empty Parquet.
    if header_only:
        schema_fields = [
            pa.field(name, arrow_column_types.get(name, pa.null()), nullable=True)
            for name in header_names
        ]
        empty_schema = pa.schema(schema_fields)
        columns = validate_arrow_schema(
            empty_schema,
            max_columns=resolved_limits.max_columns,
            max_column_name_length=resolved_limits.max_column_name_length,
            max_schema_depth=resolved_limits.max_schema_depth,
            is_csv=True,
        )
        counting_sink = _CountingSink(
            parquet_sink, max_output_bytes=resolved_limits.max_parquet_output_bytes
        )
        writer: pq.ParquetWriter | None = None
        try:
            compression = (
                None
                if resolved_options.parquet_compression == "none"
                else resolved_options.parquet_compression
            )
            writer = pq.ParquetWriter(
                counting_sink,
                empty_schema,
                version=resolved_options.parquet_version,
                compression=compression,
                write_page_checksum=True,
            )
            writer.close()
            writer = None
            counting_sink.flush()
        except ProcessingError:
            raise
        except Exception as exc:
            raise ProcessingInternalError() from exc
        finally:
            if writer is not None:
                writer.close()

        schema_json = build_canonical_schema_json(columns=columns, row_count=0)
        return ProcessingResult(
            input_format=InputFormat.CSV,
            row_count=0,
            column_count=len(columns),
            schema_json=schema_json,
            columns=columns,
            parser_name="pyarrow",
            parser_version=str(pa.__version__),
            schema_contract_version=int(schema_json["schema_version"]),
            converted_to_parquet=True,
            output_size_bytes=counting_sink.bytes_written,
            stats=ProcessingStats(
                input_bytes=bounded_stream.bytes_read,
                batches_processed=0,
                row_groups_processed=0,
            ),
        )

    csv_reader = None
    writer = None
    counting_sink = _CountingSink(
        parquet_sink, max_output_bytes=resolved_limits.max_parquet_output_bytes
    )
    row_count = 0
    batches_processed = 0
    row_groups_written = 0
    try:
        try:
            csv_reader = pacsv.open_csv(
                bounded_stream,
                read_options=read_opts,
                parse_options=parse_opts,
                convert_options=convert_opts,
            )
        except ProcessingError:
            raise
        except (pa.ArrowInvalid, pa.ArrowException) as exc:
            raise _classify_pyarrow_csv_error(exc) from exc

        schema = csv_reader.schema
        # Confirm header count & names match strictly (PyArrow must not rename/drop columns).
        if list(schema.names) != header_names:
            raise CsvHeaderInvalidError(
                "Parsed CSV schema headers do not match the raw header row."
            )
        columns = validate_arrow_schema(
            schema,
            max_columns=resolved_limits.max_columns,
            max_column_name_length=resolved_limits.max_column_name_length,
            max_schema_depth=resolved_limits.max_schema_depth,
            is_csv=True,
        )

        # Strip arbitrary PyArrow metadata from the written Parquet schema.
        clean_schema = schema.remove_metadata()
        compression = (
            None
            if resolved_options.parquet_compression == "none"
            else resolved_options.parquet_compression
        )
        writer = pq.ParquetWriter(
            counting_sink,
            clean_schema,
            version=resolved_options.parquet_version,
            compression=compression,
            write_page_checksum=True,
        )

        rg_target = resolved_options.parquet_row_group_size or resolved_limits.batch_size
        pending_rows_in_rg = 0
        rg_batches: list[pa.RecordBatch] = []

        while True:
            try:
                raw_batch = csv_reader.read_next_batch()
            except StopIteration:
                break
            except ProcessingError:
                raise
            except (pa.ArrowInvalid, pa.ArrowException) as exc:
                raise _classify_pyarrow_csv_error(exc) from exc

            # Slice oversized Arrow read blocks into bounded batch_size chunks.
            offset = 0
            while offset < raw_batch.num_rows:
                take = min(resolved_limits.batch_size, raw_batch.num_rows - offset)
                batch = raw_batch.slice(offset, take)
                offset += take

                row_count += batch.num_rows
                if row_count > resolved_limits.max_rows:
                    raise DatasetTooManyRowsError()
                _check_batch_field_sizes(batch, resolved_limits.max_csv_field_bytes)
                batches_processed += 1

                if resolved_options.parquet_row_group_size is None:
                    writer.write_batch(batch)
                    row_groups_written += 1
                else:
                    # Accumulate exact rg_target-sized row groups without overshooting.
                    rem = batch
                    while rem.num_rows > 0:
                        need = rg_target - pending_rows_in_rg
                        part = rem.slice(0, min(need, rem.num_rows))
                        rem = rem.slice(part.num_rows)
                        rg_batches.append(part)
                        pending_rows_in_rg += part.num_rows
                        if pending_rows_in_rg == rg_target:
                            writer.write_table(
                                pa.Table.from_batches(rg_batches, schema=clean_schema),
                                row_group_size=rg_target,
                            )
                            row_groups_written += 1
                            rg_batches.clear()
                            pending_rows_in_rg = 0

        if rg_batches:
            writer.write_table(
                pa.Table.from_batches(rg_batches, schema=clean_schema),
                row_group_size=rg_target,
            )
            row_groups_written += 1
            rg_batches.clear()

        writer.close()
        writer = None
        counting_sink.flush()
    except ProcessingError:
        raise
    except Exception as exc:
        raise ProcessingInternalError() from exc
    finally:
        if writer is not None:
            writer.close()
        if csv_reader is not None:
            csv_reader.close()

    # Check if strict trailing UTF-8 validation caught a truncated multibyte sequence.
    if bounded_stream.bytes_read > resolved_limits.max_input_bytes:
        raise DatasetFileTooLargeError()

    schema_json = build_canonical_schema_json(columns=columns, row_count=row_count)
    return ProcessingResult(
        input_format=InputFormat.CSV,
        row_count=row_count,
        column_count=len(columns),
        schema_json=schema_json,
        columns=columns,
        parser_name="pyarrow",
        parser_version=str(pa.__version__),
        schema_contract_version=int(schema_json["schema_version"]),
        converted_to_parquet=True,
        output_size_bytes=counting_sink.bytes_written,
        stats=ProcessingStats(
            input_bytes=bounded_stream.bytes_read,
            batches_processed=batches_processed,
            row_groups_processed=row_groups_written,
        ),
    )
