# CSV / Parquet Processing Engine (TASK 2.3)

> **Статус:** Реализована изолированная переиспользуемая библиотека **`packages/tabular_processing/`** (потоковый парсинг/валидация CSV, конвертация CSV→Parquet и полная валидация Apache Parquet).
> **Важно:** **File Analyst MVP (M1) ещё НЕ функционален.** Асинхронная оркестрация, Taskiq-задачи и переходы статусов `DatasetVersion` (`uploaded → validating → converting → profiling → ready`) **не** реализованы (принадлежат **TASK 2.4**). Миграции БД не требовались.

---

## 1. Архитектура и границы пакета

Пакет `packages/tabular_processing/` — **общая библиотека**, а не микросервис.

- **Единственная runtime-зависимость:** `pyarrow==27.0.0` (совпадает с `workers/analytics_worker/pyproject.toml`). PyArrow **не** добавлен в runtime `apps/api`.
- **Запрещённые импорты (проверяется AST-тестом и CI):** `autonomous_data_analyst`, FastAPI, Starlette, SQLAlchemy, Psycopg, PostgreSQL-клиенты, Redis, Taskiq, JWT/auth, LLM SDK, DuckDB, `httpx`.
- **Работа только с переданными потоками:** функции принимают `BinaryIO` и не открывают произвольные пути ФС, не вызывают `StorageBackend` и не меняют PostgreSQL.

---

## 2. Публичный API (`tabular_processing`)

- `process_csv_to_parquet(source: BinaryIO, parquet_sink: BinaryIO, *, options: CsvProcessingOptions | None = None, limits: ProcessingLimits | None = None) -> ProcessingResult`
- `inspect_and_validate_parquet(source: BinaryIO, *, limits: ProcessingLimits | None = None) -> ProcessingResult`

Обе функции синхронны, детерминированы и независимы от HTTP и БД.

---

## 3. Политика CSV

- **Кодировка:** строгий **UTF-8** (необязательный UTF-8 BOM удаляется при `allow_utf8_bom=True`). UTF-16/UTF-32 BOM, бинарные NUL-байты и невалидный UTF-8 отклоняются с `CSV_ENCODING_UNSUPPORTED`.
- **Заголовок:** обязателен (файл только с заголовком даёт `row_count=0`). Проверяются непустые имена, отсутствие управляющих символов, лимит длины (`max_column_name_length=256`), отсутствие дубликатов; порядок колонок сохраняется без переименования.
- **Диалект:** разделитель по умолчанию `,` (допустим один символ из `,`, `;`, `\t`, `|`, `:`; автоопределение отключено). Двойные кавычки, опциональный `escape_char`, `newlines_in_values` (по умолчанию `False`), `ignore_empty_lines` (по умолчанию `False`).
- **Контроль заголовка и коротких чтений (исправлено в TASK 2.3.1):** `_read_and_validate_prefix()` различает реальный EOF (`source.read() == b""`) и короткие чтения (`short reads`), корректно собирает разделённые между чанками UTF-8 BOM и `CRLF`, никогда не классифицирует буфер, закончившийся сразу после `\n` заголовка, как `header_only`, финализирует UTF-8 декодер при EOF (`final=True`) и отклоняет заголовок длиннее `csv_inference_block_bytes` с `CSV_HEADER_INVALID`.
- **Потоковый контроль кавычек и размера полей (`_StrictUtf8BoundedStream`):** regex-сканер специальных символов (`\r`, `\n`, `delimiter`, `quote_char`, `escape_char`) отслеживает: (1) незакрытые кавычки на EOF (PyArrow 27.0.0 иначе молча закрывает поле на EOF), (2) запрещённые `\n`/`\r` внутри кавычек при `newlines_in_values=False`, (3) превышение `max_csv_field_bytes` **до** материализации Arrow `RecordBatch` (при этом внутренние буферы C++-ридера PyArrow, ограниченные `csv_inference_block_bytes` и `batch_size`, по-прежнему действуют — строгая верхняя граница RSS не заявляется без отдельного профилирования). `_check_batch_field_sizes()` остаётся вторым уровнем защиты.
- **Потоковое чтение:** используется только `pyarrow.csv.open_csv` (никогда `read_csv` / `read_all`). Крупные блоки нарезаются на чанки `<= limits.batch_size`.
- **Инференс типов и ограничения:** определяется по первому блоку (`csv_inference_block_bytes`, по умолчанию `1 MiB`). Последующие батчи обязаны соответствовать схеме — несовместимые значения дают `CSV_TYPE_MISMATCH`. Поддерживаются явные переопределения `CsvProcessingOptions.column_types` (например, `{"customer_id": "string"}` для сохранения ведущих нулей).
- **Политика null-токенов:** по умолчанию `null_values=()` и `strings_can_be_null=False` — строки `NA`, `N/A`, `NULL` не превращаются в `null` без явной настройки.
- **Конвертация в Parquet:** инкрементальный `pyarrow.parquet.ParquetWriter` (версия `2.6`, сжатие `zstd`, контрольные суммы страниц `write_page_checksum=True`), запись через `_CountingSink` с жёстким лимитом `max_parquet_output_bytes`. Исходный CSV не изменяется.

---

## 4. Политика валидации Apache Parquet

- **Только seekable-поток:** при `source.seekable() == False` сразу возвращается `PROCESSING_SOURCE_NOT_SEEKABLE` без загрузки в память.
- **Preflight до декодирования страниц:** проверка размера, стартовой и завершающей сигнатуры `PAR1`, корректности и лимита длины footer, `ParquetFile(..., memory_map=False, pre_buffer=False, page_checksum_verification=True, thrift_string_size_limit=..., thrift_container_size_limit=..., schema_depth_limit=...)`, лимитов `num_rows`, `num_columns`, `num_row_groups`, `total_byte_size` / `total_uncompressed_size` по каждому row group и суммарно, глубины схемы и имён колонок.
- **Полный инкрементальный проход:** `iter_batches(batch_size=..., row_groups=[rg_idx], columns=None, use_threads=False, use_pandas_metadata=False)` по всем row groups и всем колонкам.
- **Проверка целостности:** сравнение фактического числа прочитанных строк с метаданными (`row_group.num_rows` и `metadata.num_rows`) и соответствия схемы каждого батча схеме файла.
- **Без лишней перезаписи:** валидный Parquet возвращает `converted_to_parquet=False` и `output_size_bytes=None`.

---

## 5. Разрешённые плоские скалярные типы Arrow

- `bool`
- `int8`, `int16`, `int32`, `int64`, `uint8`, `uint16`, `uint32`, `uint64`
- `float16`, `float32`, `float64`
- `decimal128(p,s)`, `decimal256(p,s)`
- `string`, `large_string`
- `date32`, `date64`, `time32[s|ms]`, `time64[us|ns]`, `timestamp[s|ms|us|ns]` (naive / tz-aware), `duration[s|ms|us|ns]`
- `null`

**Отклоняются (`PARQUET_SCHEMA_UNSUPPORTED`):** `struct`, `list`, `large_list`, `fixed_size_list`, `map`, `union`, `binary`, `dictionary`, зарегистрированные `pa.ExtensionType` и незарегистрированные extension-типы с метаданными `ARROW:extension:name`.

---

## 6. Лимиты ресурсов (`ProcessingLimits`)

> Все параметры `ProcessingLimits`, `CsvProcessingOptions`, `resolve_override_type()` и входных функций проходят строгую проверку типов (запрет `bool` вместо `int`, коллизий `quote_char`/`escape_char` с `delimiter`/`\n`/`\r`, невалидных `null_values` и `column_types`) и единообразно выбрасывают `ProcessingConfigInvalidError`.

| Лимит | По умолчанию |
|---|---:|
| `max_input_bytes` | `100 MiB` |
| `max_rows` | `10,000,000` |
| `max_columns` | `512` |
| `batch_size` | `8,192` |
| `csv_inference_block_bytes` | `1 MiB` |
| `max_csv_field_bytes` | `1 MiB` |
| `max_parquet_row_groups` | `10,000` |
| `max_parquet_total_uncompressed_bytes` | `1 GiB` |
| `max_parquet_row_group_uncompressed_bytes` | `256 MiB` |
| `max_parquet_metadata_bytes` | `16 MiB` |
| `max_schema_depth` | `8` |
| `max_parquet_output_bytes` | `512 MiB` |
| `max_column_name_length` | `256` |
| `thrift_string_size_limit` | `10 MiB` |
| `thrift_container_size_limit` | `100,000` |

---

## 7. Канонический контракт `schema_json` и `ProcessingResult`

```json
{
  "schema_version": 1,
  "format": "arrow",
  "parser": { "name": "pyarrow", "version": "27.0.0" },
  "columns": [
    { "name": "customer_id", "type": "string", "nullable": false },
    { "name": "amount", "type": "decimal128(12,2)", "nullable": true }
  ],
  "row_count": 1000,
  "column_count": 2
}
```

Детерминированный, версионируемый, совместим с `dataset_versions.schema_json` (JSONB), очищен от произвольных метаданных PyArrow и не содержит пользовательских строк/примеров.

---

## 8. Стабильные коды ошибок (`ProcessingErrorCode`)

`DATASET_FILE_EMPTY`, `DATASET_FILE_TOO_LARGE`, `DATASET_TOO_MANY_ROWS`, `DATASET_TOO_MANY_COLUMNS`, `DATASET_SCHEMA_INVALID`, `DATASET_DUPLICATE_COLUMN`, `CSV_ENCODING_UNSUPPORTED`, `CSV_MALFORMED_ROW`, `CSV_TYPE_MISMATCH`, `CSV_HEADER_INVALID`, `PARQUET_CORRUPT`, `PARQUET_METADATA_INVALID`, `PARQUET_SCHEMA_UNSUPPORTED`, `PARQUET_RESOURCE_LIMIT`, `PROCESSING_SOURCE_NOT_SEEKABLE`, `PROCESSING_OUTPUT_TOO_LARGE`, `PROCESSING_CONFIG_INVALID`, `PROCESSING_INTERNAL_ERROR`.

Публичные сообщения не содержат сырых значений ячеек, путей ФС, секретов хранилища и stack trace PyArrow.

---

## 9. Как TASK 2.4 будет вызывать движок

1. Авторизовать `DatasetVersion` и перевести в `validating`.
2. Открыть исходный поток через `StorageBackend.open_read(raw_storage_key, expected_sha256=...)`.
3. Для CSV — создать временный `BinaryIO`-sink (владелец — вызывающий код), вызвать `process_csv_to_parquet(...)` и очистить временный файл в `finally:`.
4. Для Parquet — вызвать `inspect_and_validate_parquet(...)` без перезаписи.
5. Загрузить нормализованный Parquet через `StorageBackend` и зафиксировать метаданные (`row_count`, `col_count`, `schema_json`, `parquet_storage_key`) в `DatasetVersion`.

---

## 10. Явно вне области и ограничения

- XLSX / XLS / XLSM (`OD-008` **`OPEN`**), сжатые CSV, автоопределение кодировки/разделителя, профилирование, Data Quality, Taskiq ingestion, production DuckDB (`SEC-028`), UI, LLM/AI.
- Ограничение инференса CSV: типы определяются по первому блоку (`csv_inference_block_bytes`); неоднородные значения за его пределами завершают обработку с `CSV_TYPE_MISMATCH` (для жёсткого контракта используйте `column_types`).
