# Tabular Processing Engine (`packages/tabular_processing`)

Isolated, deterministic, resource-bounded Python library for streaming **CSV** parsing/validation/Parquet conversion and full **Apache Parquet** validation (TASK 2.3).

## Boundaries

- **Runtime dependency:** `pyarrow==27.0.0` only (aligned with `workers/analytics_worker/pyproject.toml`).
- **Forbidden imports:** `autonomous_data_analyst`, FastAPI, SQLAlchemy, Psycopg, Redis, Taskiq, JWT/auth, LLM SDKs, DuckDB.
- **No I/O orchestration:** operates exclusively on caller-provided `BinaryIO` streams and sinks; does not open arbitrary filesystem paths, talk to `StorageBackend`, or mutate PostgreSQL state.
- **Not a microservice and not TASK 2.4:** asynchronous ingestion and lifecycle transitions (`uploaded → validating → converting → profiling → ready`) belong to TASK 2.4.

## Public API

- `process_csv_to_parquet(source, parquet_sink, *, options=..., limits=...) -> ProcessingResult`
- `inspect_and_validate_parquet(source, *, limits=...) -> ProcessingResult`

## CSV Baseline Policy

- UTF-8 encoding (optional UTF-8 BOM stripped cleanly).
- Header row required (header-only CSV produces `row_count=0`).
- Default delimiter: `,` (must be a single supported ASCII printable character; no auto-guessing).
- Double-quote escaping, optional `newlines_in_values`, explicit `ignore_empty_lines` (default `False` — empty data lines fail closed unless explicitly ignored).
- No silent malformed-row skipping or short-row padding.
- Default null-token policy: `null_values=()` with `strings_can_be_null=False` — strings like `NA`, `N/A`, `NULL` are preserved literally unless configured in `CsvProcessingOptions`.
- Type inference runs on the bounded initial block (`csv_inference_block_bytes`, default `1 MiB`). Subsequent batches must conform to the established schema; explicit `column_types` overrides are supported (e.g., preserve leading-zero IDs as `string`).

## Supported Flat Arrow Scalar Types

- `bool`
- `int8`, `int16`, `int32`, `int64`
- `uint8`, `uint16`, `uint32`, `uint64`
- `float16`, `float32`, `float64`
- `decimal128(p, s)`, `decimal256(p, s)`
- `string`, `large_string`
- `date32`, `date64`
- `time32[s|ms]`, `time64[us|ns]`
- `timestamp[s|ms|us|ns]` (naive or timezone-aware)
- `duration[s|ms|us|ns]`
- `null` (null-only column; preserved explicitly)

Rejected: `struct`, `list`, `large_list`, `fixed_size_list`, `map`, `union`, extension types, nested schemas, unsupported binary/dictionary types.

## Development

```bash
uv lock --check
uv sync --frozen --all-groups
uv run --frozen ruff check .
uv run --frozen ruff format --check .
uv run --frozen mypy src
uv run --frozen pytest -v -rs -W default
```
