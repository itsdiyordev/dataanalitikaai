# Secure Dataset Upload API Implementation (TASK 2.2)

> **Статус:** Реализован безопасный потоковый Upload API для **CSV** и **Apache Parquet** (`modules/datasets/router.py`, `upload_service.py`, `upload_validation.py`, `idempotency.py`, миграция `0008_create_upload_idempotency`).
> **Вне области TASK 2.2:** парсинг CSV/Parquet, **XLSX upload/parsing (`OD-008` остаётся `OPEN`)**, Profiling, Data Quality, Taskiq-задачи обработки, DuckDB execution (`SEC-028`), Dataset list/search/preview/delete API, ECharts, Frontend upload UI, LLM/AI. **File Analyst MVP (M1) ещё НЕ функционален.**

---

## 1. Эндпоинты и контракты API

Авторизация: `require_workspace_owner` (Bearer JWT + активное членство в БД + роль `owner`). `workspace_id` от клиента **не** принимается.

| Метод и путь | Назначение | Формат запроса | Ответы |
|---|---|---|---|
| `POST /api/v1/datasets/uploads` | Первая загрузка: создаёт `Dataset` + `DatasetVersion (v1, status='uploaded')` | `multipart/form-data`: `file`, `name` (обяз.), `description` (опц.), `tags` (опц., JSON-массив или comma-list), заголовок `Idempotency-Key` (опц.) | `201 Created`, `200 OK` (`X-Idempotency-Replayed: true`), `400`, `401`, `403`, `409`, `413`, `422`, `429`, `500` |
| `POST /api/v1/datasets/{dataset_id}/versions/uploads` | Новая неизменяемая версия существующего датасета | `multipart/form-data`: `file`, заголовок `Idempotency-Key` (опц.) | `201 Created`, `200 OK` (`X-Idempotency-Replayed: true`), `400`, `401`, `403`, `404`, `409`, `413`, `422`, `429`, `500` |

Безопасный ответ (`UploadEnvelope`):
- `data`: `dataset_id`, `dataset_version_id`, `version_number`, `original_filename`, `file_format`, `file_size_bytes`, `sha256`, `status` (`"uploaded"`), `created_at`.
- `meta`: `trace_id`, `api_version` (`"v1"`).
- **Никогда не возвращаются:** `raw_storage_key`, `parquet_storage_key`, физические пути ФС и временные имена файлов.
- При загрузке `current_version_id` **не** обновляется; `parquet_storage_key` остаётся `NULL`.

---

## 2. Потоковая передача и ограничения памяти

- **Без полной буферизации в RAM:** чанки читаются через `await upload_file.read(storage_chunk_size_bytes)` и передаются через ограниченный `queue.Queue(maxsize=4)` в `StorageBackend.put_object(...)` в фоновом потоке (`asyncio.to_thread`). Пиковый буфер приложения ограничен ~`4 × storage_chunk_size_bytes` (по умолчанию ~4 МБ) независимо от размера файла.
- **Ранний отказ по `Content-Length`:** зависимость `_enforce_content_length_precheck` отклоняет заведомо превышающий лимит запрос (`storage_max_object_size_bytes + upload_multipart_overhead_bytes`) с `413 UPLOAD_TOO_LARGE` **до** разбора multipart-тела.
- **Проверка размера при потоке:** каждый чанк увеличивает счётчик; при превышении `storage_max_object_size_bytes` поток прерывается до публикации.
- **Ограничение:** парсинг `multipart/form-data` выполняется `python-multipart` / Starlette; в production рекомендуется дублировать лимиты тела запроса на уровне reverse-proxy (Nginx/Caddy/ALB).

---

## 3. Политика валидации файлов и безопасности имён

- **Поддерживаемые форматы:** только `.csv` и `.parquet`. Расширения `.xlsx`, `.xlsm`, `.xls` явно отклоняются с `422 UNSUPPORTED_FILE_FORMAT` (`OD-008` **`OPEN`**).
- **Имя файла (`sanitize_and_classify_filename`):** только plain basename, запрет `/`, `\`, `..`, NUL и control chars, Unicode NFC, лимит 255 символов. Имя клиента **никогда** не используется как путь ФС или storage key; в логи пишется только `<redacted len=...>`.
- **MIME allowlist:** `text/csv`, `application/csv`, `text/plain` для CSV; `application/vnd.apache.parquet`, `application/x-parquet`, `application/parquet` для Parquet; а также `application/octet-stream` / пустое значение для совместимости с браузерами/CLI. Несоответствующий MIME (например `image/png`) отклоняется с `422 MIME_TYPE_MISMATCH`.
- **Проверка содержимого (bounded):**
  - **CSV:** проверка префикса ≤ 64 КБ — запрет пустых файлов, известных бинарных сигнатур (`PAR1`, `PK\x03\x04`, `%PDF`, gzip, ELF, MZ, PNG/JPEG/GIF), NUL-байтов и >2% управляющих байтов (для не-UTF-16/32 BOM). Признаются UTF-8/UTF-16/UTF-32 BOM и однобайтовые кодировки (например `cp1251`). *Не является полным CSV-парсером!*
  - **Parquet:** проверка длины ≥ 12 байт, стартовой `PAR1` и завершающей `PAR1` сигнатуры. *Не распаковывает row groups и не парсит метаданные Parquet!*
- Вся проверка завершается **до** выхода генератора чанков, поэтому невалидный/пустой/усечённый/превышающий лимит файл **не** вызывает атомарную публикацию `os.link()`.

---

## 4. Хранилище, компенсация и долговечная идемпотентность (`0008_create_upload_idempotency`)

- **Хранилище:** повторно используется `StorageBackend` / `LocalFilesystemStorageBackend` с непрозрачными UUID-ключами, атомарным `os.link()` и инкрементальным SHA-256.
- **Транзакционная граница:** во время потокового чтения и записи файла транзакция PostgreSQL **не удерживается**.
- **Компенсирующее удаление:** при сбое регистрации в БД, конфликте идемпотентности или повторе уже завершённого запроса опубликованный дубликат удаляется через `storage.delete_object()` с безопасным структурированным логированием (`upload_compensation_started`, `upload_compensation_failed`).
- **Таблица `public.upload_idempotency_keys` (миграция `0008_create_upload_idempotency`):**
  - `UNIQUE (workspace_id, user_id, idempotency_key)`
  - `request_fingerprint` (SHA-256 канонического JSON параметров запроса + `file_sha256` + `file_size_bytes`)
  - Состояния: `in_progress`, `completed`, `failed`; `expires_at` для восстановления после аварийного завершения процесса.
  - Повтор завершённого ключа с тем же fingerprint → `200 OK` + `X-Idempotency-Replayed: true`.
  - Повтор с другим fingerprint → `409 IDEMPOTENCY_CONFLICT`.
  - Активный `in_progress` (`expires_at > now`) → `409 UPLOAD_IN_PROGRESS`.
  - Просроченный `in_progress` (`expires_at <= now`) → безопасный захват для повтора.

---

## 5. Централизованная конфигурация (`bootstrap/config.py`)

| Переменная | По умолчанию | Источник / статус |
|---|---|---|
| `STORAGE_MAX_OBJECT_SIZE_BYTES` | `104857600` (100 MB) | Существующая настройка (`FR-012` / `OD-007`) |
| `STORAGE_CHUNK_SIZE_BYTES` | `1048576` (1 MiB) | Существующая настройка |
| `UPLOAD_MULTIPART_OVERHEAD_BYTES` | `1048576` (1 MiB) | Предлагаемый дефолт TASK 2.2 |
| `UPLOAD_RATE_LIMIT_WINDOW_SECONDS` | `300` | Предлагаемый дефолт TASK 2.2 |
| `UPLOAD_RATE_LIMIT_PER_WORKSPACE` | `30` | Предлагаемый дефолт TASK 2.2 |
| `UPLOAD_IDEMPOTENCY_STALE_SECONDS` | `600` | Предлагаемый дефолт TASK 2.2 |
| `UPLOAD_MAX_CONCURRENT_PER_WORKSPACE` | `4` | Предлагаемый дефолт TASK 2.2 (in-process guard) |

---

## 6. Известные ограничения и отложенная функциональность

- `WorkspaceUploadConcurrencyGuard` является **process-local**; при масштабировании на несколько API-реплик потребуется распределённый учёт (например через Redis/PostgreSQL).
- При отказе компенсирующего удаления требуется последующая фоновая сверка orphan-объектов (будущие задачи).
- В `TASK 2.2` **не** реализованы: полный парсинг CSV/Parquet, **XLSX (`OD-008` `OPEN`)**, Profiling, Data Quality, Taskiq ingest, production DuckDB (`SEC-028`), Dataset list/search/preview/delete API, ECharts, Frontend upload UI, `OD-006`/`OD-014` (`OPEN`).
