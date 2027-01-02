# Контракты событий и безопасности Internal Ingestion API (TASK 2.4.0 — Remediated)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/48_DATASET_INGESTION_EVENT_CONTRACTS.md` |
| **Задача** | `TASK 2.4.0 — Architecture Remediation & Unified Implementation Blueprint` |
| **Тип задачи** | **DESIGN-ONLY** (файлы `packages/contracts/`, `routing.py` и код НЕ изменялись) |
| **Статус** | `REMEDIATED DESIGN — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `bf1c9838ef6e0065d527454053bc440511f293a6` |
| **Базовый транспортный контракт** | `packages/contracts/schemas/outbox_transport_envelope.v1.json` (**не** ломается) |

---

## 1. Общие принципы контрактов

1. Полная обратная совместимость с `OutboxEventEnvelope` (`apps/api/.../outbox/envelope.py`) и `OutboxTransportEnvelope` v1 (`payload <= 65_536` байт UTF-8, глубина `<= 8`, `extra="forbid"`, `allow_nan=False`).
2. **Строгий запрет** в `outbox_events.payload`, Redis Streams и Taskiq Result Backend: байты файлов, сырые строки/сэмплы, `JWT_SIGNING_KEY`, пользовательские JWT/cookies/CSRF, физические пути ФС, **`raw_storage_key` / `parquet_storage_key`**.
3. `apps/api` всегда резолвит ключи хранения **исключительно** из доверенных записей PostgreSQL (`dataset_versions`, `dataset_ingestion_artifacts`).
4. Разделение идентичностей: `outbox_event_id` (стабильный бизнес-ID), `transport_task_id` (свежий UUID на каждую попытку `broker.kick`), `idempotency_key` (PG partial unique index), `attempt_id` + `lease_token` (экземпляр попытки воркера и fencing-токен).

---

## 2. Событие Outbox: `dataset.ingestion.requested` (`v1.0`)

### 2.1. Поля конверта

| Поле | Значение / формат |
|---|---|
| `id` / `outbox_event_id` | UUID v4 |
| `event_type` | `"dataset.ingestion.requested"` |
| `schema_version` | `"1.0"` |
| `aggregate_type` | `"dataset_version"` |
| `aggregate_id` | `<dataset_version_id>` (UUID) |
| `created_at` | Timezone-aware UTC ISO-8601 |
| `correlation_id` | `get_trace_id()` (`^[A-Za-z0-9._:-]{1,128}$`) или `null` |
| `idempotency_key` *(только PG)* | `dataset_ingestion_requested:v1:{dataset_version_id}:{generation}` (`generation=1` при upload, `>=2` при retry/requeue/operator recovery) |

### 2.2. JSON Schema `payload` (`dataset_ingestion_requested.v1.json`)

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://autonomous-data-analyst.local/contracts/dataset_ingestion_requested.v1.json",
  "title": "dataset.ingestion.requested payload v1.0",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "workspace_id",
    "dataset_id",
    "dataset_version_id",
    "file_format",
    "raw_sha256",
    "raw_file_size_bytes",
    "generation",
    "attempt_reason"
  ],
  "properties": {
    "workspace_id": { "type": "string", "format": "uuid" },
    "dataset_id": { "type": "string", "format": "uuid" },
    "dataset_version_id": { "type": "string", "format": "uuid" },
    "file_format": { "type": "string", "enum": ["csv", "parquet"] },
    "raw_sha256": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
    "raw_file_size_bytes": { "type": "integer", "minimum": 1 },
    "generation": { "type": "integer", "minimum": 1 },
    "attempt_reason": {
      "type": "string",
      "enum": ["initial_upload", "transient_retry", "recovery_requeue", "operator_retry"]
    },
    "processing_options_version": { "type": "integer", "minimum": 1, "default": 1 }
  }
}
```

- `xlsx` исключён до закрытия `OD-008`.
- `raw_storage_key` отсутствует — подмена ключа через Redis невозможна.
- `EVENT_TYPE_ROUTES` (`workers/outbox_dispatcher/src/outbox_dispatcher/routing.py`):
  ```python
  EVENT_TYPE_ROUTES: dict[tuple[str, str], str] = {
      ("diagnostic.transport_probe", "1.0"): "platform.transport_probe",
      ("dataset.ingestion.requested", "1.0"): "datasets.ingest_version",
  }
  ```

### 2.3. Taskiq Result Backend Summary (обезличенный)
```json
{
  "status": "processed",
  "outbox_event_id": "11111111-1111-4111-8111-111111111111",
  "dataset_version_id": "22222222-2222-4222-8222-222222222222",
  "attempt_id": "55555555-5555-4555-8555-555555555555",
  "error_code": null,
  "worker": "taskiq_worker"
}
```
Допустимые `status`: `"processed"`, `"failed"`, `"retry_scheduled"`, `"skipped_terminal"`, `"skipped_busy"`, `"skipped_backoff"`, `"lease_lost"`. Запрещено возвращать `schema_json`, имена колонок, пути ФС или тексты исключений.

---

## 3. Пропагация `correlation_id`

`Upload HTTP (X-Request-Id / trace_id)` → `outbox_events.correlation_id` → `OutboxTransportEnvelope.correlation_id` + `TaskiqMessage.labels.correlation_id` → логи `taskiq_worker` + заголовок `X-Correlation-ID` → Internal API → `audit_events.trace_id` и структурные логи.

---

## 4. Модель безопасности Internal Ingestion API (`ING-DEC-05`)

> [!IMPORTANT]
> **Сетевая изоляция обязательна.** Подписанные HMAC-токены **не** являются заменой сетевого контроля доступа. В production `/internal/v1/ingestion/*` обязан быть заблокирован на внешнем reverse-proxy/ingress (HTTP 404/403), слушать только внутреннюю сеть Docker/VPC (или отдельный `internal_bind`), и не иметь CORS-доступа из браузера.

### 4.1. Два вида аутентификации

1. **Service-level HMAC-подпись для `POST /internal/v1/ingestion/attempts/claim`:**
   - Воркер не отправляет «голый» секрет по сети. На каждый вызов `claim` передаются заголовки:
     - `X-Internal-Key-Id: <kid>`
     - `X-Internal-Timestamp: <unix-epoch-seconds>`
     - `X-Internal-Nonce: <uuid4>`
     - `X-Internal-Signature: v1=<hex(HMAC-SHA256(secret[kid], canonical_string))>`
   - **Каноническая строка подписи (`UTF-8`, разделитель `\n`):**
     ```
     v1
     POST
     /internal/v1/ingestion/attempts/claim
     <timestamp>
     <nonce>
     <lowercase-hex-sha256-of-raw-request-body>
     ```
   - **Проверка на сервере:**
     1. `kid` присутствует в keyring (`INGESTION_HMAC_KEYS_JSON`, поддержка минимум `active` + `previous` ключей для бесшовной ротации!).
     2. `|now_utc - timestamp| <= 30s` (окно clock-skew для service-запроса).
     3. Проверка подписи **строго** через `hmac.compare_digest()`.
     4. **Защита от replay `claim`:** `SET NX EX 60` ключа `ada:internal_nonce:{kid}:{nonce}` в Redis (если Redis недоступен — опираемся на идемпотентность `claim` + `FOR UPDATE` + узкое окно 30s, либо fail-closed в production).

2. **Per-attempt HMAC-SHA256 Capability Token для всех `/attempts/{attempt_id}/*`:**
   - **Формат:** `v1.<base64url_nopad(header_json)>.<base64url_nopad(claims_json)>.<base64url_nopad(sig)>`
   - **Заголовок (`header_json`):** `{"alg":"HS256","typ":"ADA-CAP","kid":"<kid>"}`
   - **Каноническая строка подписи:** `<ascii("v1." + b64_header + "." + b64_claims)>`, ключ = `secret[kid]` (минимум 32 байта случайных байт, **строго отдельный** от `JWT_SIGNING_KEY` и `AUTH_RATE_LIMIT_HMAC_KEY`).
   - **Обязательные claims (`claims_json`, `extra="forbid"`, сортированные ключи при сериализации):**

     | Claim | Тип | Назначение |
     |---|---|---|
     | `iss` | `str` | `"ada-api-internal"` |
     | `aud` | `str` | `"ada-ingestion-worker-api"` |
     | `jti` | `UUID` | Уникальный ID токена (для трассировки/аудита; **сам токен не логируется**) |
     | `attempt_id` | `UUID` | Строгая привязка к пути `/attempts/{attempt_id}/*` |
     | `workspace_id` | `UUID` | Привязка к workspace |
     | `dataset_id` | `UUID` | Привязка к датасету |
     | `dataset_version_id` | `UUID` | Привязка к версии |
     | `lease_token` | `UUID` | Должен совпадать с текущим `dataset_versions.ingestion_lease_owner` |
     | `scopes` | `list[str]` | Явный allowlist операций: `["heartbeat","raw:read","status:write","parquet:write","complete","fail"]` (для Parquet zero-copy `parquet:write` **не выдаётся**!) |
     | `iat` | `int` | Unix epoch выдачи |
     | `nbf` | `int` | Не ранее (`iat - 5`) |
     | `exp` | `int` | Не позднее `min(lease_expires_at, iat + lease_ttl_seconds)` |

   - **Clock skew:** допуск `±5s` на `nbf`/`exp` (но сравнение `ingestion_lease_expires_at > clock_timestamp()` в PostgreSQL — строгое, без skew!).
   - **Отзыв и потеря lease:** отдельный blacklist не требуется — **каждый** вызов проверяет `dataset_versions.ingestion_lease_owner == claims.lease_token AND ingestion_lease_expires_at > clock_timestamp()`. Как только lease истёк, сменился или версия стала терминальной — токен мгновенно недействителен (`409 LEASE_LOST`).
   - **Ротация секретов (`kid`):** `apps/api` держит словарь `{"k2": "<new>", "k1": "<prev>"}` и `active_kid="k2"`; подписывает новым, верифицирует оба до истечения всех старых токенов (`<= lease_ttl`). `outbox_dispatcher` и `analytics_worker` этих ключей **не** получают.
   - **Хранение и логирование:** секреты только из env/secret manager; запрет дефолтных/placeholder-значений в `production` (как у `JWT_SIGNING_KEY` в `bootstrap/config.py`); значения заголовков `Authorization`, `X-Internal-Signature` и `capability_token` **всегда** редактируются/исключаются в логах и ответах об ошибках.

---

## 5. Полная спецификация Internal Ingestion API (7 эндпоинтов)

Базовый префикс: `/internal/v1/ingestion`. Все ответы ошибок используют стандартный JSON envelope проекта (`code`, `message`, `retryable`, `trace_id`). Пользовательские JWT во всех 7 эндпоинтах отклоняются с `401`.

### 5.1. `POST /internal/v1/ingestion/attempts/claim`
- **Auth:** Service HMAC (`X-Internal-Key-Id`, `X-Internal-Timestamp`, `X-Internal-Nonce`, `X-Internal-Signature`).
- **Limits:** max body `4 KiB`, `application/json`, `extra="forbid"`.
- **Request:**
  ```json
  {
    "outbox_event_id": "uuid",
    "workspace_id": "uuid",
    "dataset_id": "uuid",
    "dataset_version_id": "uuid",
    "worker_id": "string(1..64)",
    "expected_raw_sha256": "hex64",
    "expected_raw_file_size_bytes": 1048576,
    "generation": 1
  }
  ```
- **Responses:**
  - `200 claimed`: `{decision: "claimed", attempt_id, lease_token, lease_expires_at, capability_token, file_format, raw_sha256, raw_file_size_bytes, processing_limits, csv_options, attempt_number}` (статус переводится `uploaded → validating`, `ingestion_started_at` заполняется при первой попытке).
  - `200 already_terminal`: `{decision: "already_terminal", current_status}` (`processed` / `profiling` / `ready` / `failed` / `dataset.status == 'deleted'`).
  - `404`: `DATASET_VERSION_NOT_FOUND` (не раскрывает существование чужого workspace).
  - `409`: `LEASE_BUSY` (`{decision: "lease_busy", lease_expires_at}`), `BACKOFF_ACTIVE` (`{decision: "backoff_active", next_attempt_at, retry_event_scheduled: true}`), `ATTEMPT_LIMIT_EXCEEDED` (сервер **атомарно** переводит в `failed`), `RAW_METADATA_MISMATCH` (`expected_raw_sha256` или size не совпадает с PG).
  - `401`/`403`: `INTERNAL_AUTH_INVALID` / `INTERNAL_AUTH_REPLAY`.
  - `503`: `DB_UNAVAILABLE`.
- **Идемпотентность и fencing:** `SELECT ... FOR UPDATE` на `dataset_versions`; проверяет `(workspace_id, dataset_id, id)` вместе с `datasets.status`. Генерирует свежий UUID `attempt_id` и `lease_token`.
- **Логи и аудит:** эмиттит `ingestion_started` + `queue_wait_duration`; аудит `dataset.ingestion.started` опционален (достаточно `requested`/`completed`/`failed`, чтобы не раздувать hash-chain на каждый retry).

### 5.2. `POST /internal/v1/ingestion/attempts/{attempt_id}/heartbeat`
- **Auth:** Bearer `capability_token` (scope `heartbeat`).
- **Limits:** max body `1 KiB`.
- **Request:** `{"current_stage": "validating" | "converting"}`.
- **Response `200`:** `{"lease_expires_at": "iso8601", "capability_token": "<refreshed>"}`.
- **Ошибки:** `401` (invalid/expired sig), `403` (wrong `attempt_id`/scope), `409 LEASE_LOST` (lease expired/replaced/terminal), `503 DB_UNAVAILABLE`.
- **Идемпотентность и fencing:** точечный `UPDATE ... SET ingestion_lease_expires_at = clock_timestamp() + :ttl, ingestion_updated_at = clock_timestamp() WHERE id = :ver AND ingestion_lease_owner = :token AND ingestion_lease_expires_at > clock_timestamp() AND status IN ('validating','converting')`.
- **Логи:** DEBUG/INFO `ingestion_heartbeat` (без токена).

### 5.3. `GET /internal/v1/ingestion/attempts/{attempt_id}/raw`
- **Auth:** Bearer `capability_token` (scope `raw:read`).
- **Request:** без тела.
- **Response `200`:** `application/octet-stream` streaming; заголовки `Content-Length`, `X-Content-SHA256`, `Cache-Control: no-store`.
- **Ошибки:** `401`, `403`, `404 RAW_OBJECT_MISSING`, `409 LEASE_LOST`, `422 RAW_INTEGRITY_MISMATCH`, `503 STORAGE_READ_FAILED`.
- **Безопасность и TX:** короткая read-only TX проверяет `lease_token` и берёт `raw_storage_key` из PG → **TX закрывается** → `StorageBackend.open_read(..., expected_sha256=...)` стримит байты. Никаких ключей хранения в заголовках или ответах.
- **Метрики:** `processing_input_bytes`.

### 5.4. `POST /internal/v1/ingestion/attempts/{attempt_id}/status`
- **Auth:** Bearer `capability_token` (scope `status:write`).
- **Limits:** max body `1 KiB`.
- **Request:** `{"target_status": "converting"}` (allowlist промежуточных переходов).
- **Response `200`:** `{"status": "converting"}`.
- **Ошибки:** `401`, `403`, `409 LEASE_LOST` / `INVALID_VERSION_STATE_TRANSITION`.
- **Идемпотентность:** если уже `'converting'` под тем же `lease_token` → `200 {"status": "converting"}` (idempotent repeat!).
- **Логи:** эмиттит `validation_completed`.

### 5.5. `PUT /internal/v1/ingestion/attempts/{attempt_id}/parquet`
- **Auth:** Bearer `capability_token` (scope `parquet:write`; **не выдаётся** для `.parquet` zero-copy!).
- **Limits:** `max_body_size` = `DEFAULT_MAX_PARQUET_OUTPUT_BYTES` (`512 MiB`, через `RequestBodyLimitMiddleware`/streaming byte counter); обязательные заголовки `Content-Length` и `X-Content-SHA256` (`^[0-9a-f]{64}$`).
- **Request:** `application/octet-stream` streaming.
- **Response `200`:** `{"artifact_id": "uuid", "parquet_sha256": "hex64", "parquet_file_size_bytes": 12345}`.
- **Ошибки:** `401`, `403`, `409 LEASE_LOST`, `413 PROCESSING_OUTPUT_TOO_LARGE`, `422 INTEGRITY_MISMATCH`, `503 STORAGE_WRITE_FAILED`.
- **Последовательность (без потери ссылки на orphan):**
  1. **TX A:** проверка `lease_token` и статуса (`converting`/`validating`), генерация UUID `parquet_key`, **`INSERT INTO dataset_ingestion_artifacts(status='staging', storage_key=parquet_key, attempt_lease_token=lease_token)`** → `COMMIT`.
  2. **Вне TX:** streaming `StorageBackend.put_object()` с проверкой фактических байт и `X-Content-SHA256` (при несовпадении — `put_object` не делает `os.link()`!).
  3. **TX B:** сверка `lease_token`; обновление строки артефакта (`sha256`, `size_bytes`, `status='staging'`); если lease потерян — оставить строку в `pending_delete` для Reaper'а и вернуть `409 LEASE_LOST` (**не** удаляя ничего от имени нового воркера!).
- **Метрики:** `processing_output_bytes`, `conversion_completed`.

### 5.6. `POST /internal/v1/ingestion/attempts/{attempt_id}/complete`
- **Auth:** Bearer `capability_token` (scope `complete`).
- **Limits:** max body `1 MiB` (`schema_json` ограничен, `allow_nan=False`, без примеров строк).
- **Request:**
  ```json
  {
    "row_count": 1000,
    "column_count": 12,
    "schema_json": {"schema_contract_version": 1, "columns": []},
    "parser_name": "tabular_processing.pyarrow",
    "parser_version": "27.0.0",
    "schema_contract_version": 1,
    "converted_to_parquet": true,
    "artifact_id": "uuid-or-null",
    "parquet_sha256": "hex64",
    "parquet_file_size_bytes": 12345,
    "stats": {"input_bytes": 50000, "batches_processed": 1, "row_groups_processed": 1}
  }
  ```
- **Проверки:**
  - Если `converted_to_parquet=true`: `artifact_id` обязателен, должен существовать в `dataset_ingestion_artifacts` с `dataset_version_id`, `workspace_id`, `attempt_lease_token = lease_token`, `status = 'staging'`, совпадением `sha256` и `size_bytes`.
  - Если `converted_to_parquet=false` (`ING-DEC-03` zero-copy для `.parquet`): `artifact_id` должен быть `null`, `parquet_sha256 == version.sha256`, `parquet_file_size_bytes == version.file_size_bytes`, `parquet_storage_key = version.raw_storage_key`.
- **TX (атомарная):**
  1. `SELECT ... FOR UPDATE` на `dataset_versions` (проверка `ingestion_lease_owner == lease_token`).
  2. Установка `parquet_storage_key`, `parquet_sha256`, `parquet_file_size_bytes`, `row_count`, `col_count`, `schema_json`, `parser_*`, `status = 'processed'`, `ingestion_completed_at = clock_timestamp()`, очистка `ingestion_lease_owner`/`expires_at`/`next_attempt_at`.
  3. Перевод выбранного артефакта в `committed`, а **всех остальных** `staging`-артефактов этой версии — в `pending_delete`.
  4. `AuditService.record_event(action="dataset.ingestion.completed", status="allowed", resource_type="dataset_version", resource_id=str(version_id), ...)` (без ключей с `"dataset"`/`"token"` в `metadata`!).
- **Идемпотентность:** если `status == 'processed'` и совпадают `parquet_sha256` + `row_count` (после потери HTTP-ответа на `complete`) — **не** возвращать ошибку, вернуть `200 {"status": "processed", "idempotent_replay": true}` (при условии валидного `claim`/проверки).
- **Метрики:** `processing_duration`, `conversion_completed`.

### 5.7. `POST /internal/v1/ingestion/attempts/{attempt_id}/fail`
- **Auth:** Bearer `capability_token` (scope `fail`).
- **Limits:** max body `2 KiB`.
- **Request:**
  ```json
  {
    "error_code": "CSV_MALFORMED_ROW",
    "retryable": false,
    "stage": "validate"
  }
  ```
- **Allowlist `error_code`:** 18 кодов из `ProcessingErrorCode` + системные `RAW_INTEGRITY_MISMATCH`, `RAW_OBJECT_MISSING`, `STORAGE_READ_FAILED`, `STORAGE_WRITE_FAILED`, `PROCESSING_TIMEOUT`, `WORKER_SHUTDOWN`, `API_UNAVAILABLE`, `ATTEMPT_LIMIT_EXCEEDED`, `GENERATION_LIMIT_EXCEEDED`, `PROCESSING_INTERNAL_ERROR`. **Сервер сам** переопределяет `retryable = false` для всех `is_user_error=True` кодов (не доверяет воркеру!).
- **TX (атомарная):**
  1. `SELECT ... FOR UPDATE` на `dataset_versions` (проверка `lease_token`).
  2. Все `staging`-артефакты этой попытки (`attempt_lease_token = lease_token`) → `pending_delete`.
  3. Если `not retryable` ИЛИ `ingestion_attempt_count >= max_attempts` ИЛИ `ingestion_generation_count >= max_total_generations`:
     - терминально: `status = 'failed'`, `error_code`, `ingestion_completed_at = clock_timestamp()`, очистка lease/next_attempt.
     - `AuditService.record_event(action="dataset.ingestion.failed", status="failed", ...)`.
     - Response: `200 {"status": "failed", "is_terminal": true, "next_attempt_at": null}`.
  4. Если `retryable` и лимиты не исчерпаны:
     - вычисляет `next_attempt_at = clock_timestamp() + backoff(attempt_count)` (с jitter ±20%);
     - ставит `status = 'uploaded'`, `ingestion_last_error_code = error_code`, `ingestion_next_attempt_at = next_attempt_at`, `ingestion_generation_count += 1`, очищает lease;
     - **в той же TX** вызывает `OutboxProducer.append_event()` с `event_type="dataset.ingestion.requested"`, `generation=ingestion_generation_count`, `attempt_reason="transient_retry"`, `next_attempt_at=next_attempt_at`! *(См. детали в `docs/49` — требуется опциональный параметр `next_attempt_at` в `OutboxEventEnvelope` / `OutboxProducer`, либо `available_at`!)*
     - Response: `200 {"status": "retry_scheduled", "is_terminal": false, "next_attempt_at": "..."}`.
- **Логи и метрики:** `ingestion_failed`, `retry_count`.

---

## 6. Sequence-диаграммы

### 6.1. Happy path — CSV → Parquet

```mermaid
sequenceDiagram
    autonumber
    actor User as Клиент
    participant API as apps/api (Upload + Internal API)
    participant PG as PostgreSQL
    participant Store as StorageBackend
    participant Disp as outbox_dispatcher
    participant Redis as Redis Streams
    participant Wrk as taskiq_worker + tabular_processing

    User->>API: POST /api/v1/datasets/uploads (CSV)
    API->>Store: put_object(raw_key)
    API->>PG: TX3: dataset_versions(uploaded) + mark_completed + outbox_events(gen=1)
    API-->>User: 201 Created (status="uploaded")

    Disp->>PG: claim_batch()
    Disp->>Redis: broker.kick(OutboxTransportEnvelope v1)
    Disp->>PG: mark_published()

    Redis-->>Wrk: XREADGROUP → datasets.ingest_version
    Wrk->>API: POST /attempts/claim (Service HMAC + nonce)
    API->>PG: TX: status=validating, lease_token, attempt+1
    API-->>Wrk: 200 claimed + capability_token
    Wrk->>API: GET /attempts/{id}/raw
    API->>Store: open_read(raw_key, expected_sha256)
    Wrk->>Wrk: process_csv_to_parquet() (bounded temp)
    Wrk->>API: POST /attempts/{id}/status (converting)
    Wrk->>API: PUT /attempts/{id}/parquet (stream + X-Content-SHA256)
    API->>PG: TX A: INSERT dataset_ingestion_artifacts(staging, K1)
    API->>Store: put_object(K1, atomic os.link)
    API->>PG: TX B: update K1 sha256/size
    API-->>Wrk: 200 artifact_id
    Wrk->>API: POST /attempts/{id}/complete (artifact_id, schema_json, stats)
    API->>PG: TX: status=processed, parquet_key=K1, K1=committed, audit
    API-->>Wrk: 200 processed
    Wrk->>Redis: XACK
```

### 6.2. Transient failure → Durable PG Retry + немедленный `XACK`

```mermaid
sequenceDiagram
    autonumber
    participant Redis as Redis Streams
    participant Wrk as taskiq_worker
    participant API as apps/api (Internal API)
    participant PG as PostgreSQL
    participant Disp as outbox_dispatcher

    Redis-->>Wrk: delivery #1 (gen=1)
    Wrk->>API: POST /attempts/claim → 200 claimed (attempt=1)
    Note over Wrk: Transient STORAGE_READ_FAILED
    Wrk->>API: POST /attempts/{id}/fail (retryable=true)
    API->>PG: TX: staging→pending_delete, status=uploaded, next_attempt_at=+30s, INSERT outbox_events(gen=2, next_attempt_at=+30s)
    API-->>Wrk: 200 retry_scheduled
    Wrk->>Redis: XACK delivery #1 (безопасно — gen=2 уже durable в PG!)
    Note over Disp,PG: Через 30 сек
    Disp->>PG: claim_batch() picks gen=2
    Disp->>Redis: broker.kick(gen=2)
```
