# Secure Dataset Upload API Implementation (TASK 2.2 + Remediation Round 2)

> **Статус:** Реализован защищённый потоковый Upload API для **CSV** и **Apache Parquet** (миграции `0008_create_upload_idempotency`, `0009_harden_upload_idempotency`, `0010_upload_recovery_attempts`).
> **Важно:** TASK 2.2 **не** считается принятым до завершения независимого ревью кода, ZIP-архива, поведения БД, тестов и CI-логов. **File Analyst MVP (M1) ещё НЕ функционален. TASK 2.3 не начата.**
> **Вне области:** парсинг CSV/Parquet, **XLSX (`OD-008` `OPEN`)**, Profiling, Data Quality, Taskiq ingest, DuckDB (`SEC-028`), Dataset list/search/preview/delete API, ECharts, Frontend UI, LLM/AI.

---

## 1. Эндпоинты и контракты API

Авторизация: `require_workspace_owner` (Bearer JWT + активное членство в БД + роль `owner`). `workspace_id` от клиента **не** принимается. `Idempotency-Key` остаётся **опциональным** заголовком (публичный контракт не изменён).

| Метод и путь | Назначение | Формат | Ответы |
|---|---|---|---|
| `POST /api/v1/datasets/uploads` | Первая загрузка: `Dataset` + `DatasetVersion (v1, status='uploaded')` | `multipart/form-data`: `file`, `name`, `description` (опц.), `tags` (опц., ≤ 2048 байт), `Idempotency-Key` (опц.) | `201`, `200` (`X-Idempotency-Replayed: true`), `400`, `401`, `403`, `409`, `413`, `422`, `429`, `500`, `503` |
| `POST /api/v1/datasets/{dataset_id}/versions/uploads` | Новая неизменяемая версия | `multipart/form-data`: `file`, `Idempotency-Key` (опц.) | `201`, `200` (`X-Idempotency-Replayed: true`), `400`, `401`, `403`, `404`, `409`, `413`, `422`, `429`, `500`, `503` |

Ответ `UploadEnvelope` никогда не раскрывает `raw_storage_key`, `parquet_storage_key` и физические пути ФС. `current_version_id` при загрузке не обновляется.

---

## 2. Защита тела `multipart/form-data` и pre-parse допуск

1. **Полный размер тела запроса:** нативные параметры FastAPI `0.170.9` (`max_body_size = storage_max_object_size_bytes + upload_multipart_overhead_bytes`) на обоих маршрутах в `create_datasets_router(settings)`. Встроенный `starlette.middleware.body_limit.RequestBodyLimitMiddleware` ограничивает и `Content-Length`, и поток без `Content-Length`, и `Transfer-Encoding: chunked` *до* multipart spooling. Второй независимый лимит (`storage_max_object_size_bytes` на сам файл) действует внутри `_stream_and_store_file`.
2. **Строгие лимиты парсера (`form_limits`):**
   - `/uploads`: `max_files=1`, `max_fields=3`, `max_part_size=upload_max_field_size_bytes` (`16384` байт).
   - `/{dataset_id}/versions/uploads`: `max_files=1`, `max_fields=0`, `max_part_size=upload_max_field_size_bytes`.
3. **Pre-parse параллелизм (`UploadAdmissionMiddleware`):**
   - Шаблон пути: `^/api/v1/datasets/(?:uploads|[^/]+/versions/uploads)/?$` — **не зависит** от канонического формата UUID, поэтому невалидный `dataset_id` (например, `not-a-uuid`), неканонический UUID и trailing slash **не могут** обойти `GlobalUploadAdmissionGuard` (`UPLOAD_MAX_GLOBAL_CONCURRENT=16` → `429 UPLOAD_CONCURRENCY_LIMIT`, `0` байт прочитано).
   - Некорректный/отрицательный `Content-Length` → `400 BAD_REQUEST` (`0` байт прочитано).
   - `Content-Length > max_body_size` → `413 UPLOAD_TOO_LARGE` (`0` байт прочитано, работает и без авторизации).
   - Ответ `PlainTextResponse(413)` от Starlette преобразуется в единый JSON-конверт `413 UPLOAD_TOO_LARGE` с `trace_id`.

---

## 3. Долговечное отслеживание ВСЕХ попыток загрузки (`0008`–`0010`)

- Миграция `0008_create_upload_idempotency` **не изменялась**.
- Миграция `0009_harden_upload_idempotency` добавила `pre_stream_fingerprint`, `reservation_token`, `pending_object_key`, `expected_sha256`, `expected_size_bytes`, `last_error_code`, статус `reconciliation_required`. Её `downgrade()` **не удаляет** небезопасные строки и завершается с `RuntimeError`, если присутствуют `in_progress`, `reconciliation_required`, `request_fingerprint IS NULL` или `pending_object_key IS NOT NULL`.
- Миграция `0010_upload_recovery_attempts` добавила `is_client_idempotent` (`BOOLEAN NOT NULL DEFAULT true`) и сделала `idempotency_key` nullable (CHECK `is_client_idempotent = (idempotency_key IS NOT NULL)`). Её `downgrade()` также отказывается выполняться при наличии unkeyed-строк.
  - **Keyed-загрузки** (`Idempotency-Key` передан): `is_client_idempotent=true`, `idempotency_key=<ключ>` → клиентская идемпотентность (replay/conflict) + восстановление.
  - **Unkeyed-загрузки** (без заголовка): `is_client_idempotent=false`, `idempotency_key=NULL` → внутреннее восстановление по `attempt_id` (никогда не конфликтуют между собой в `UNIQUE` и не участвуют в клиентском replay).

Порядок коротких транзакций (во время потоковой записи транзакция PostgreSQL **не удерживается**):
1. **TX 1 (Stage 1):** коммит `status='in_progress'`, `pre_stream_fingerprint`, fencing `reservation_token`.
2. **TX 1b (до `put_object`):** коммит `pending_object_key`.
3. **Поток (`StorageBackend.put_object`) + heartbeat продления аренды** (без открытой транзакции БД).
4. **TX 2 (Stage 2):** коммит `expected_sha256`, `expected_size_bytes`, финального `request_fingerprint`.
5. **TX 3 (регистрация):** `FOR UPDATE` проверка `reservation_token` + создание `Dataset`/`DatasetVersion` + `status='completed'`.

---

## 4. Продление аренды (fenced lease heartbeat)

- Во время потоковой записи фоновая задача `_lease_heartbeat_loop` периодически вызывает `renew_lease()` (интервал: `UPLOAD_LEASE_RENEW_INTERVAL_SECONDS`, по умолчанию `max(0.05, stale_seconds / 3.0)`).
- Обновление выполняется атомарно с условием `WHERE id = :id AND workspace_id = :ws AND reservation_token = :token AND status = 'in_progress'`. Устаревший воркер **не может** продлить или перезаписать чужую резервацию.
- При потере fencing-токена или невозможности продлить аренду до её истечения поток немедленно отменяется (`UploadInProgressError`), Stage 2/3 не выполняются, а перед очисткой `pending_object_key` проверяется `storage.exists(object_key)`.

---

## 5. Сериализация проверки неопределённого `COMMIT`

PostgreSQL и локальная ФС **не атомарны**. При любом исключении во время `await session.commit()` сервис **никогда** не удаляет объект по обычному `SELECT`:

1. Открывается **свежая независимая сессия PostgreSQL** с ограниченным `SET LOCAL lock_timeout = '<upload_verify_lock_timeout_ms>ms'` (по умолчанию `5000` мс).
2. **Сначала** захватывается `SELECT ... FOR UPDATE` на строке резервации (`upload_idempotency_keys.id`) — проверка **ждёт** завершения TX3 (`COMMIT` или `ROLLBACK`).
3. Только **после** захвата блокировки проверяется `dataset_versions` по `(workspace_id, raw_storage_key)`:
   - **Подтверждён `COMMIT`** (совпадают `sha256` и `file_size_bytes`): объект сохраняется; статус `completed` дозаписывается только если `reservation_token` совпадает; возвращается `UploadOutcome`.
   - **Доказано отсутствие `COMMIT`** (блокировка удержана, `reservation_token` совпадает, версии нет): выполняется компенсирующее удаление (при сбое удаления ссылка сохраняется в `reconciliation_required`).
   - **`lock_timeout`, недоступность PostgreSQL или потеря fencing-токена:** объект **сохраняется**, логируется `upload_commit_outcome_unknown`, возвращается `503 UPLOAD_COMMIT_UNCERTAIN` (`retryable=true`).

---

## 6. Автоматическое vs операторское восстановление

- **Автоматически при запросе/повторе (выполняется приложением):**
  - проверка неопределённого `COMMIT` сразу после исключения `session.commit()`;
  - для keyed-повтора после истечения `expires_at` (или для `failed`/`reconciliation_required`): при Stage-1 reclaim проверяется `dataset_versions` по `pending_object_key` (если версия закоммичена — объект сохраняется и возвращается `completed`; если нет — orphan удаляется).
  - **Важно:** немедленный повтор keyed-запроса сразу после `503 UPLOAD_COMMIT_UNCERTAIN` (пока `status='in_progress'` и `expires_at > now`) **может вернуть `409 UPLOAD_IN_PROGRESS`** до истечения TTL резервации или вызова `reconcile_reservation()`.
- **Требует вызова оператора / будущей фоновой задачи (НЕ запускается автоматически по таймеру):**
  - периодический sweep зависших `in_progress`/`reconciliation_required` записей (включая **unkeyed-попытки** без `Idempotency-Key`);
  - методы `reconcile_reservation(workspace_id, user_id, idempotency_key)` и `reconcile_attempt(workspace_id, attempt_id)` предоставлены в `DatasetUploadService`, но фонового планировщика в TASK 2.2 **нет**.

---

## 7. Конфигурация и открытые решения

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `STORAGE_MAX_OBJECT_SIZE_BYTES` | `104857600` (100 MB) | Лимит файла (`FR-012` / `OD-007`) |
| `UPLOAD_MULTIPART_OVERHEAD_BYTES` | `1048576` (1 MiB) | Запас multipart-обрамления |
| `UPLOAD_MAX_FIELD_SIZE_BYTES` | `16384` (16 KiB) | Макс. размер одного текстового поля |
| `UPLOAD_MAX_GLOBAL_CONCURRENT` | `16` | Pre-parse глобальный лимит параллелизма (process-local) |
| `UPLOAD_MAX_CONCURRENT_PER_WORKSPACE` | `4` | Per-workspace лимит загрузок (process-local) |
| `UPLOAD_IDEMPOTENCY_STALE_SECONDS` | `600` | TTL аренды (`ge=30`) |
| `UPLOAD_LEASE_RENEW_INTERVAL_SECONDS` | `None` (`ttl/3`) | Интервал продления аренды при потоке |
| `UPLOAD_VERIFY_LOCK_TIMEOUT_MS` | `5000` | `lock_timeout` при проверке амбивалентного `COMMIT` |

`OD-008` (XLSX), `OD-006` (Python sandbox) и `OD-014` (PostgreSQL RLS) остаются **`OPEN`**.
