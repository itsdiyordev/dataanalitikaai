# Контракты событий и внутренних интерфейсов инжестинга датасетов (TASK 2.4.0)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/48_DATASET_INGESTION_EVENT_CONTRACTS.md` |
| **Задача** | `TASK 2.4.0 — Dataset Ingestion Pipeline Architecture & Integration Design` |
| **Тип задачи** | **DESIGN-ONLY** (файлы `packages/contracts/`, `routing.py` и код НЕ изменялись) |
| **Статус** | `PROPOSED — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `3c52e364fbf006896ba77ef1537e2d8803bdf51f` |
| **Базовый транспортный контракт** | `packages/contracts/schemas/outbox_transport_envelope.v1.json` (существует, **не** ломается) |

---

## 1. Принципы проектирования контрактов

1. **Обратная совместимость с `OutboxEventEnvelope` и `OutboxTransportEnvelope` v1:** новые бизнес-события полностью укладываются в существующую схему `outbox_transport_envelope.v1.json` (лимит `payload <= 65_536` байт UTF-8, глубина `<= 8`, `extra="forbid"`, `allow_nan=False`).
2. **Только легковесные ссылки и метаданные:** в `outbox_events.payload`, Redis Streams и Taskiq Result Backend **строго запрещено** передавать:
   - байты файлов и строки/сэмплы данных пользователя;
   - пользовательские JWT, cookies, CSRF-токены, пароли, LLM-ключи, `DATABASE_URL`;
   - физические пути файловой системы и внутренние `raw_storage_key` (при выборе Option A `apps/api` сам резолвит ключ по `dataset_version_id` и `workspace_id`).
3. **Разделение идентичностей:**
   - `outbox_event_id` — стабильный бизнес-идентификатор события (не меняется между повторами публикации).
   - `transport_task_id` — **свежий** UUID на каждую попытку `TaskiqRedisPublisher.publish()` (существующее поведение `publisher.py:141`).
   - `idempotency_key` — детерминированный ключ уникальности на стороне PostgreSQL (`uq_outbox_events_idempotency_key`).
   - `attempt_id` и `lease_token` — идентичность конкретной попытки выполнения воркера и её fencing-токен.

---

## 2. Событие Outbox: `dataset.ingestion.requested` (`v1.0`)

### 2.1. Поля конверта `OutboxEventEnvelope` / `OutboxTransportEnvelope`

| Поле | Значение / правило | Обязательность |
|---|---|---|
| `id` / `outbox_event_id` | UUID v4 (генерируется при создании события в `UploadService` TX3) | Обязательно |
| `event_type` | `"dataset.ingestion.requested"` | Обязательно |
| `schema_version` | `"1.0"` | Обязательно |
| `aggregate_type` | `"dataset_version"` | Обязательно |
| `aggregate_id` | `<dataset_version_id>` (UUID) | Обязательно |
| `created_at` | Timezone-aware UTC ISO-8601 | Обязательно |
| `correlation_id` | `get_trace_id()` из HTTP-запроса Upload (`^[A-Za-z0-9._:-]{1,128}$`) или `null` | Обязательно (`null` допустим) |
| `idempotency_key` *(только в PG `outbox_events`, не в transport JSON)* | `dataset_ingestion_requested:v1:{dataset_version_id}:{generation}` (`generation=1` для первичной загрузки; `>=2` для явной повторной постановки оператором/reaper) | Обязательно |

### 2.2. Схема `payload` (`dataset_ingestion_requested.v1.json` — предлагаемая)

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
      "enum": ["initial_upload", "operator_retry", "recovery_requeue"]
    },
    "processing_options_version": { "type": "integer", "minimum": 1, "default": 1 }
  }
}
```

**Примечания:**
- Ожидаемый размер сериализованного `payload`: **~320–420 байт** (менее 1% от лимита `65_536` байт).
- Глубина JSON: **1** (лимит — `8`).
- `xlsx` намеренно **исключён** из `enum` до закрытия `OD-008`.
- `raw_storage_key` **намеренно не включён** в Redis-событие: `apps/api` достаёт его напрямую из `dataset_versions` по `(workspace_id, dataset_id, dataset_version_id)`, исключая подмену ключа извне и утечку ключей хранения в Redis.
- `raw_sha256` и `raw_file_size_bytes` используются только как контрольные ожидания целостности при чтении.

### 2.3. Пример полного `OutboxTransportEnvelope` в Redis Stream

```json
{
  "outbox_event_id": "11111111-1111-4111-8111-111111111111",
  "event_type": "dataset.ingestion.requested",
  "schema_version": "1.0",
  "aggregate_type": "dataset_version",
  "aggregate_id": "22222222-2222-4222-8222-222222222222",
  "created_at": "2027-01-02T12:00:00Z",
  "correlation_id": "req-abc123-trace",
  "payload": {
    "workspace_id": "33333333-3333-4333-8333-333333333333",
    "dataset_id": "44444444-4444-4444-8444-444444444444",
    "dataset_version_id": "22222222-2222-4222-8222-222222222222",
    "file_format": "csv",
    "raw_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "raw_file_size_bytes": 1048576,
    "generation": 1,
    "attempt_reason": "initial_upload",
    "processing_options_version": 1
  }
}
```

### 2.4. Регистрация в `EVENT_TYPE_ROUTES` (`workers/outbox_dispatcher/src/outbox_dispatcher/routing.py`)

Существующий allowlist расширяется строго статической записью:

```python
EVENT_TYPE_ROUTES: dict[tuple[str, str], str] = {
    ("diagnostic.transport_probe", "1.0"): "platform.transport_probe",
    ("dataset.ingestion.requested", "1.0"): "datasets.ingest_version",
}
```

Сопоставление в `TaskiqMessage`:
- `task_id`: новый `str(uuid4())` на каждую попытку публикации.
- `task_name`: `"datasets.ingest_version"`.
- `labels`: `queue_name`, `outbox_event_id`, `schema_version`, `correlation_id`.
- `kwargs`: `{"envelope": envelope.model_dump(mode="json")}`.

Динамический импорт или передача сырого `event_type` в качестве `task_name` остаются **запрещены**.

---

## 3. Пропагация `correlation_id` и идентичностей

```
HTTP Upload (X-Request-ID / trace_id)
  └─► outbox_events.correlation_id  (idempotency_key = ...:v1:{version_id}:{gen})
        └─► outbox_dispatcher → TaskiqMessage.labels.correlation_id + envelope.correlation_id
              └─► taskiq_worker (datasets.ingest_version) logs + header X-Correlation-ID
                    └─► Internal Ingestion API (/internal/v1/ingestion/*)
                          └─► audit_events.trace_id + structured JSON logs
```

---

## 4. Предлагаемый контракт Taskiq Result Backend

`workers/taskiq_worker` при включённом `REDIS_RESULT_BACKEND_ENABLED` обязан возвращать **только** минимальный обезличенный summary (без `schema_json`, имён колонок, путей ФС, токенов и сообщений об ошибках):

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

Допустимые значения `status` в summary: `"processed"` (или `"ready"` согласно `ING-DEC-01`), `"failed"`, `"skipped_terminal"`, `"skipped_busy"`, `"lease_lost"`, `"retry_scheduled"`.

---

## 5. Предлагаемые контракты Internal Ingestion API (Option A, `ING-DEC-02`)

Все эндпоинты располагаются под `/internal/v1/ingestion/`, не экспонируются через публичный ingress и требуют `X-Correlation-ID` (при наличии).

### 5.1. Аутентификация
- **`POST /internal/v1/ingestion/attempts/claim`**: заголовок `X-Internal-Service-Key` (сравнение `hmac.compare_digest` с `INGESTION_INTERNAL_AUTH_SECRET`; пользовательский JWT отклоняется с `401`).
- **Все остальные `/attempts/{attempt_id}/*`**: заголовок `Authorization: Bearer <capability_token>` — короткоживущий HMAC-SHA256-токен (TTL ≤ `lease_ttl`), содержащий `(attempt_id, workspace_id, dataset_id, dataset_version_id, lease_token, exp)`. Подпись и `lease_token` проверяются на сервере; чужой `attempt_id` или устаревший `lease_token` отклоняются (`403` / `409 LEASE_LOST`).

### 5.2. Спецификация эндпоинтов

| Метод и путь | Назначение | Request / Headers | Ответы |
|---|---|---|---|
| `POST /attempts/claim` | Идемпотентный захват попытки и выдача lease + `capability_token` | `{"outbox_event_id", "workspace_id", "dataset_id", "dataset_version_id", "worker_id", "expected_raw_sha256", "expected_raw_file_size_bytes"}` | `200 {decision: "claimed", attempt_id, lease_token, lease_expires_at, capability_token, file_format, raw_sha256, raw_file_size_bytes, processing_limits, csv_options}`<br>`200 {decision: "already_terminal", current_status}`<br>`409 {decision: "lease_busy" \| "backoff_active" \| "attempt_limit_exceeded"}`<br>`404 DATASET_VERSION_NOT_FOUND` |
| `POST /attempts/{attempt_id}/heartbeat` | Продление `ingestion_lease_expires_at` строго по `lease_token` + перевыпуск свежего `capability_token` | `{"current_stage": "validating" \| "converting"}` | `200 {lease_expires_at, capability_token}`<br>`409 LEASE_LOST` (воркер обязан немедленно прервать обработку!) |
| `GET /attempts/{attempt_id}/raw` | Потоковое чтение сырого объекта через `StorageBackend.open_read(..., expected_sha256=...)` | Bearer `capability_token` | `200 application/octet-stream` + `Content-Length`, `X-Content-SHA256`<br>`409 LEASE_LOST` / `404` / `503 STORAGE_UNAVAILABLE` |
| `POST /attempts/{attempt_id}/status` | Fenced-переход промежуточного этапа (напр., `validating -> converting`) | `{"target_status": "converting"}` | `200 {status}`<br>`409 LEASE_LOST` / `INVALID_VERSION_STATE_TRANSITION` |
| `PUT /attempts/{attempt_id}/parquet` | Потоковая загрузка нормализованного Parquet (только для CSV; или при копировании Parquet). Сервер в короткой TX фиксирует `pending_parquet_storage_key` **до** `put_object()` | `application/octet-stream` + `X-Content-SHA256`, `Content-Length` | `200 {parquet_sha256, parquet_file_size_bytes, artifact_staged: true}`<br>`409 LEASE_LOST` / `413` / `422 INTEGRITY_MISMATCH` / `503` |
| `POST /attempts/{attempt_id}/complete` | Фиксация результата `tabular_processing` (без строк!) и перевод в целевой статус (`processed` по `ING-DEC-01` или `ready` по Option 3) | `{"row_count", "column_count", "schema_json", "parser_name", "parser_version", "schema_contract_version", "converted_to_parquet", "parquet_sha256", "parquet_file_size_bytes", "stats": {...}}` | `200 {status, completed_at}`<br>`409 LEASE_LOST` / `422 MISSING_PARQUET_ARTIFACT` |
| `POST /attempts/{attempt_id}/fail` | Фиксация классифицированной ошибки (только allowlist кодов!) | `{"error_code": "<ProcessingErrorCode \| sys code>", "retryable": bool, "stage": "download" \| "validate" \| "convert" \| "upload_parquet" \| "internal"}` | `200 {status, is_terminal, next_attempt_at}`<br>`409 LEASE_LOST` |

**Ограничение на `schema_json` в `POST /complete`:** размер JSON-сериализации ограничивается (например, `<= 1 MiB`), запрещены `NaN`/`Infinity`, вложенные типы и примеры строк (уже гарантировано `tabular_processing.schema`).

**Жёсткий allowlist `error_code` в `POST /fail`:**
- Все 18 кодов из `ProcessingErrorCode` (`packages/tabular_processing/src/tabular_processing/errors.py`) — из них `PROCESSING_INTERNAL_ERROR` считается `retryable=true` (в пределах лимита попыток), остальные user/data-ошибки (`is_user_error=True`, например `CSV_MALFORMED_ROW`, `CSV_ENCODING_UNSUPPORTED`, `PARQUET_CORRUPT`, `DATASET_TOO_MANY_ROWS`, `DATASET_FILE_TOO_LARGE` и т. д.) — строго **терминальные** (`retryable=false`).
- Системные коды оркестрации: `RAW_INTEGRITY_MISMATCH`, `STORAGE_READ_FAILED`, `STORAGE_WRITE_FAILED`, `PROCESSING_TIMEOUT`, `WORKER_SHUTDOWN`, `API_UNAVAILABLE`, `ATTEMPT_LIMIT_EXCEEDED`, `RAW_OBJECT_MISSING`.

---

## 6. Sequence-диаграммы

### 6.1. Happy path — загрузка и обработка CSV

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
    API->>Store: put_object(raw_key) + SHA-256
    API->>PG: TX3: INSERT dataset_versions(uploaded) + mark_completed + OutboxProducer.append_event(dataset.ingestion.requested v1.0)
    API-->>User: 201 Created (status="uploaded")

    loop Poll
        Disp->>PG: claim_batch() (FOR UPDATE SKIP LOCKED)
        Disp->>Redis: broker.kick(OutboxTransportEnvelope v1)
        Disp->>PG: mark_published()
    end

    Redis-->>Wrk: XREADGROUP → datasets.ingest_version(envelope)
    Wrk->>API: POST /internal/v1/ingestion/attempts/claim
    API->>PG: TX: status=validating, lease_token, attempt_count+1, audit?
    API-->>Wrk: 200 claimed + capability_token
    Wrk->>API: GET /attempts/{id}/raw (stream → bounded temp)
    API->>Store: open_read(raw_key, expected_sha256)
    Wrk->>Wrk: process_csv_to_parquet() (bounded RAM, temp output)
    Wrk->>API: POST /attempts/{id}/status (converting)
    Wrk->>API: PUT /attempts/{id}/parquet (stream + X-Content-SHA256)
    API->>PG: TX: pending_parquet_storage_key=parquet_key
    API->>Store: put_object(parquet_key, atomic)
    API-->>Wrk: 200 artifact_staged=true
    Wrk->>API: POST /attempts/{id}/complete (schema_json, row/col counts, parser meta)
    API->>PG: TX: status=processed*, parquet_storage_key, parquet_sha256, clear pending & lease, audit completed
    API-->>Wrk: 200 processed
    Wrk->>Redis: XACK
```

*\* Статус `processed` (Option 1) либо `ready` + `profiling_status='not_started'` (Option 3) — ожидает решения `ING-DEC-01`.*

### 6.2. Happy path — загрузка и валидация Parquet

```mermaid
sequenceDiagram
    autonumber
    participant Wrk as taskiq_worker + tabular_processing
    participant API as apps/api (Internal API)
    participant PG as PostgreSQL
    participant Store as StorageBackend

    Wrk->>API: POST /attempts/claim (file_format="parquet")
    API->>PG: TX: status=validating, lease_token
    Wrk->>API: GET /attempts/{id}/raw (stream → seekable bounded temp)
    API->>Store: open_read(raw_key, expected_sha256)
    Wrk->>Wrk: inspect_and_validate_parquet(page_checksum_verification=True)
    Note over Wrk,API: Zero-copy политика (ING-DEC-03): PUT /parquet не требуется
    Wrk->>API: POST /attempts/{id}/status (converting)
    Wrk->>API: POST /attempts/{id}/complete (converted_to_parquet=false, parquet_sha256=raw_sha256)
    API->>PG: TX: status=processed*, parquet_storage_key=raw_storage_key, clear lease, audit completed
    API-->>Wrk: 200 processed
```

### 6.3. Дублирующая доставка и защита от устаревшего воркера (fencing)

```mermaid
sequenceDiagram
    autonumber
    participant W1 as Worker-1 (завис, старый lease_token=T1)
    participant W2 as Worker-2 (новый lease_token=T2)
    participant API as apps/api (Internal API)
    participant PG as PostgreSQL

    Note over W1,PG: Аренда T1 истекла по clock_timestamp()
    W2->>API: POST /attempts/claim (после XAUTOCLAIM или повторной публикации)
    API->>PG: TX: замена lease_token T1 → T2, attempt_count+1
    API-->>W2: 200 claimed (lease_token=T2)
    W1->>API: POST /attempts/{id}/complete (токен T1)
    API->>PG: UPDATE ... WHERE ingestion_lease_owner = T1 (0 rows!)
    API-->>W1: 409 LEASE_LOST
    Note over W1: W1 удаляет локальные temp-файлы и НЕ трогает артефакты
    W2->>API: POST /attempts/{id}/complete (токен T2)
    API->>PG: UPDATE ... WHERE ingestion_lease_owner = T2 (1 row!)
    API-->>W2: 200 processed
```

---

## 7. Правила эволюции и версионирования схем

1. **Неизменность опубликованных версий:** `dataset.ingestion.requested` v1.0 после релиза **не** меняется несовместимым образом.
2. **Обратно-совместимые расширения (minor: `1.1`):** только добавление **опциональных** полей со значением по умолчанию; старый воркер v1.0 не должен падать (но т. к. `OutboxTransportEnvelope` валидирует сам payload только как `dict`, парсер payload в воркере обязан быть явно согласован с `schema_version` и `EVENT_TYPE_ROUTES`).
3. **Ломающие изменения (major: `2.0`):** новая запись в `EVENT_TYPE_ROUTES` (`("dataset.ingestion.requested", "2.0"): "datasets.ingest_version_v2"`), параллельная поддержка `1.0` и `2.0` до полного осушения `outbox_events` и Redis Stream PEL.
4. **Неизвестный `event_type` или `schema_version`:** отклоняется статическим allowlist в `outbox_dispatcher` с `UNSUPPORTED_EVENT_TYPE` (не публикуется в Redis).
