# Secure Dataset Upload API Implementation (TASK 2.2 + Remediation)

> **Статус:** Реализован безопасный потоковый Upload API для **CSV** и **Apache Parquet** (`modules/datasets/router.py`, `upload_middleware.py`, `upload_service.py`, `upload_validation.py`, `idempotency.py`, миграции `0008_create_upload_idempotency` и `0009_harden_upload_idempotency`).
> **Важно:** TASK 2.2 **не** считается принятым до завершения независимого ревью remediation-коммита и архива. **File Analyst MVP (M1) ещё НЕ функционален.**
> **Вне области:** парсинг CSV/Parquet, **XLSX upload/parsing (`OD-008` остаётся `OPEN`)**, Profiling, Data Quality, Taskiq-задачи обработки, DuckDB execution (`SEC-028`), Dataset list/search/preview/delete API, ECharts, Frontend upload UI, LLM/AI.

---

## 1. Эндпоинты и контракты API

Авторизация: `require_workspace_owner` (Bearer JWT + активное членство в БД + роль `owner`). `workspace_id` от клиента **не** принимается.

| Метод и путь | Назначение | Формат запроса | Ответы |
|---|---|---|---|
| `POST /api/v1/datasets/uploads` | Первая загрузка: создаёт `Dataset` + `DatasetVersion (v1, status='uploaded')` | `multipart/form-data`: `file`, `name` (обяз.), `description` (опц.), `tags` (опц., JSON-массив или comma-list), заголовок `Idempotency-Key` (опц.) | `201 Created`, `200 OK` (`X-Idempotency-Replayed: true`), `400`, `401`, `403`, `409`, `413`, `422`, `429`, `500`, `503` |
| `POST /api/v1/datasets/{dataset_id}/versions/uploads` | Новая неизменяемая версия существующего датасета | `multipart/form-data`: `file`, заголовок `Idempotency-Key` (опц.) | `201 Created`, `200 OK` (`X-Idempotency-Replayed: true`), `400`, `401`, `403`, `404`, `409`, `413`, `422`, `429`, `500`, `503` |

Безопасный ответ (`UploadEnvelope`):
- `data`: `dataset_id`, `dataset_version_id`, `version_number`, `original_filename`, `file_format`, `file_size_bytes`, `sha256`, `status` (`"uploaded"`), `created_at`.
- `meta`: `trace_id`, `api_version` (`"v1"`).
- **Никогда не возвращаются:** `raw_storage_key`, `parquet_storage_key`, физические пути ФС и временные имена файлов.
- При загрузке `current_version_id` **не** обновляется; `parquet_storage_key` остаётся `NULL`.

---

## 2. Защита тела `multipart/form-data` ДО парсинга (исправлено в remediation)

> **Исправление документации:** ранняя версия TASK 2.2 ошибочно утверждала, что зависимость `Depends(_enforce_content_length_precheck)` выполняется до парсинга multipart. В закреплённом **FastAPI `0.170.9`** / **Starlette `1.11.2`** разбор `request.form()` выполняется *до* разрешения зависимостей маршрута. Эта зависимость **удалена**.

Реальная защита теперь работает **на уровне ASGI и маршрута до разбора multipart и временного spooling**:

1. **Нативные параметры FastAPI `0.170.9` в `create_datasets_router(settings)` (`modules/datasets/router.py`):**
   - `max_body_size = storage_max_object_size_bytes + upload_multipart_overhead_bytes` (реализовано встроенным `starlette.middleware.body_limit.RequestBodyLimitMiddleware` — ограничивает и `Content-Length`, и поток без `Content-Length`, и `Transfer-Encoding: chunked`).
   - `form_limits` на `POST /api/v1/datasets/uploads`: `max_files=1`, `max_fields=3`, `max_part_size=upload_max_field_size_bytes` (`16384` байт по умолчанию).
   - `form_limits` на `POST /api/v1/datasets/{dataset_id}/versions/uploads`: `max_files=1`, `max_fields=0`, `max_part_size=upload_max_field_size_bytes`.
   - Невалидный multipart, лишние файлы, лишние поля и превышение `max_part_size` безопасно отклоняются с `400 BAD_REQUEST`.
2. **Минимальный ASGI-middleware `UploadAdmissionMiddleware` (`modules/datasets/upload_middleware.py`):**
   - Обоснование: FastAPI `max_body_size` не ограничивает число одновременных multipart-парсингов в процессе и возвращает `PlainTextResponse(413)` вместо платформенного JSON `ErrorEnvelope`.
   - До маршрутизации и чтения тела:
     - отклоняет отрицательный/нечисловой `Content-Length` (`400 BAD_REQUEST`, 0 байт прочитано);
     - отклоняет `Content-Length > max_body_size` (`413 UPLOAD_TOO_LARGE`, 0 байт прочитано, работает и для неаутентифицированных запросов);
     - ограничивает параллельный pre-parse вход через `GlobalUploadAdmissionGuard` (`UPLOAD_MAX_GLOBAL_CONCURRENT`, по умолчанию `16`, при насыщении — `429 UPLOAD_CONCURRENCY_LIMIT`, 0 байт прочитано);
     - преобразует `PlainTextResponse(413)` от Starlette `RequestBodyLimitMiddleware` в единый JSON `413 UPLOAD_TOO_LARGE` с `trace_id`.
   - **Не** реализует собственный multipart-парсер и **не** дублирует Auth, CSRF, CORS или `WorkspaceContext`.
3. **Второй независимый лимит при потоковой записи:** `_stream_and_store_file` контролирует фактический размер *файла* (`storage_max_object_size_bytes`) независимо от multipart-обрамления.

---

## 3. Двухэтапная долговечная идемпотентность (`0008` + `0009`)

Миграция `0008_create_upload_idempotency` не изменялась. Добавлена аддитивная миграция **`0009_harden_upload_idempotency`**:
- `pre_stream_fingerprint` (Stage-1 SHA-256 до потокового чтения: операция, `target_dataset_id`, метаданные, имя файла, формат, MIME);
- `request_fingerprint` (`NULL` до Stage 2; Stage-2 SHA-256 включает `file_size_bytes` и `file_sha256`);
- `reservation_token` (UUID fencing-токен для защиты от перезаписи устаревшей задачей);
- `pending_object_key` (непрозрачный UUID-ключ, коммитится **до** вызова `StorageBackend.put_object()`);
- `expected_sha256`, `expected_size_bytes`, `last_error_code`;
- новый допустимый статус `reconciliation_required`.

Жизненный цикл (каждая транзакция короткая; **во время потоковой записи файла транзакция PostgreSQL не удерживается**):
1. **TX 1 (Stage 1, до потока):** `try_reserve_stage1` коммитит `status='in_progress'`, `pre_stream_fingerprint`, `reservation_token`.
   - Конкурентный дубликат с тем же `pre_stream_fingerprint` → `409 UPLOAD_IN_PROGRESS`.
   - Конфликтующие метаданные/операция → `409 IDEMPOTENCY_CONFLICT`.
   - Повтор `completed` с тем же `pre_stream_fingerprint` → поток проверяется и хэшируется **без записи нового блоба** (`_stream_and_hash_for_replay`): совпадение Stage-2 `request_fingerprint` → `200 OK` + `X-Idempotency-Replayed: true`, отличие байтов → `409 IDEMPOTENCY_CONFLICT`.
2. **TX 1b (до `put_object`):** коммитится `pending_object_key`, поэтому даже жёсткий `SIGKILL` сразу после `os.link()` оставляет отслеживаемую ссылку в PostgreSQL.
3. **Потоковая запись (`StorageBackend.put_object`):** без открытой транзакции БД. При сбое до `os.link()` проверяется `storage.exists(object_key)`: если объекта нет → `status='failed'`, `pending_object_key=NULL`; если состояние неопределённо → `reconciliation_required` с сохранением `pending_object_key`.
4. **TX 2 (Stage 2, после публикации):** коммитятся `expected_sha256`, `expected_size_bytes`, финальный `request_fingerprint`.
5. **TX 3 (финальная регистрация):** проверяется `reservation_token`, создаются `Dataset`/`DatasetVersion`, идемпотентность переводится в `completed` с `response_payload`.

---

## 4. Безопасная обработка неопределённого `COMMIT` и восстановление

PostgreSQL и локальная файловая система **не являются атомарными** между собой.

- **Сбой строго ДО вызова `session.commit()`:** выполняется компенсирующее удаление `stored_meta.key`. Если удаление не удалось, `pending_object_key` **сохраняется**, а резервация получает `status='reconciliation_required'`, `last_error_code='COMPENSATION_DELETE_FAILED'`.
- **Любое исключение ВО ВРЕМЯ `await session.commit()`:** объект **никогда не удаляется вслепую**. Сервис открывает **свежую независимую сессию PostgreSQL** (`_verify_commit_outcome_after_exception`) и проверяет наличие `DatasetVersion` с `(workspace_id, raw_storage_key)` и совпадением `sha256` и `file_size_bytes`:
  - **Подтверждён `COMMIT`:** объект сохраняется, при необходимости идемпотентность дозавершается в `completed`, возвращается `UploadOutcome`.
  - **Доказано отсутствие `COMMIT`:** выполняется компенсирующее удаление (при сбое удаления ссылка сохраняется в `reconciliation_required`), исходное исключение пробрасывается.
  - **Проверка недоступна / исход неизвестен:** объект **сохраняется**, пишется безопасное `ERROR`-событие `upload_commit_outcome_unknown`, возвращается `503 UPLOAD_COMMIT_UNCERTAIN` (`retryable=true`).
- **`reconcile_reservation()` и восстановление просроченных резерваций:** никогда не удаляют объект, на который ссылается закоммиченная `DatasetVersion` (дозавершают `completed` и возвращают версию). Несвязанные orphan-объекты удаляются с очисткой `pending_object_key`.

---

## 5. Централизованная конфигурация (`bootstrap/config.py`)

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `STORAGE_MAX_OBJECT_SIZE_BYTES` | `104857600` (100 MB) | Лимит размера файла (`FR-012` / `OD-007`) |
| `STORAGE_CHUNK_SIZE_BYTES` | `1048576` (1 MiB) | Размер чанка потоковой передачи |
| `UPLOAD_MULTIPART_OVERHEAD_BYTES` | `1048576` (1 MiB) | Запас на multipart-обрамление сверх лимита файла |
| `UPLOAD_MAX_FIELD_SIZE_BYTES` | `16384` (16 KiB) | Макс. размер одного текстового поля формы |
| `UPLOAD_MAX_GLOBAL_CONCURRENT` | `16` | Глобальный pre-parse лимит параллельных multipart-разборов |
| `UPLOAD_MAX_CONCURRENT_PER_WORKSPACE` | `4` | Per-workspace лимит активных загрузок |
| `UPLOAD_RATE_LIMIT_WINDOW_SECONDS` | `300` | Окно rate-limit загрузок |
| `UPLOAD_RATE_LIMIT_PER_WORKSPACE` | `30` | Лимит загрузок на workspace за окно |
| `UPLOAD_IDEMPOTENCY_STALE_SECONDS` | `600` | TTL `in_progress`-резервации до восстановления |

---

## 6. Открытые решения и известные ограничения

- `GlobalUploadAdmissionGuard` и `WorkspaceUploadConcurrencyGuard` являются **process-local**; при нескольких репликах API потребуется распределённый учёт (Redis/PostgreSQL).
- При `UPLOAD_COMMIT_UNCERTAIN` или `COMPENSATION_DELETE_FAILED` требуется повтор запроса с тем же `Idempotency-Key` или запуск `reconcile_reservation()`.
- В production рекомендуется дублировать лимит тела запроса на уровне reverse-proxy.
- `OD-008` (XLSX), `OD-006` (Python sandbox) и `OD-014` (PostgreSQL RLS) остаются **`OPEN`**.
