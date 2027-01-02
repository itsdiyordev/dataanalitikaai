# Контракты событий, HMAC-конфигурации и Internal Ingestion API (TASK 2.4.0 — Final Baseline)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/48_DATASET_INGESTION_EVENT_CONTRACTS.md` |
| **Задача** | `TASK 2.4.0 — Final Architecture Remediation` |
| **Тип задачи** | Нормативный контракт, реализованный в `TASK 2.4` |
| **Статус** | `APPROVED & IMPLEMENTED` (`ING-DEC-01`–`ING-DEC-06` утверждены; см. `docs/15` §7 и `docs/51`) |
| **Базовый коммит (`main`)** | `dc8e4c0335ab1d77de5d7b86d30dbb2485760094` |
| **Базовый транспортный контракт** | `packages/contracts/schemas/outbox_transport_envelope.v1.json` (**не** ломается) |

---

## 1. Общие принципы контрактов

1. Полная обратная совместимость с `OutboxEventEnvelope` (`apps/api/src/autonomous_data_analyst/infrastructure/outbox/envelope.py`) и `OutboxTransportEnvelope` v1 (`payload <= 65_536` байт UTF-8, глубина `<= 8`, `extra="forbid"`, `allow_nan=False`).
2. **Строгий запрет** в `outbox_events.payload`, Redis Streams и Taskiq Result Backend: байты файлов, сырые строки/сэмплы, любые HMAC/JWT секреты, пользовательские JWT/cookies/CSRF, физические пути ФС, **`raw_storage_key` / `parquet_storage_key`**.
3. `apps/api` всегда резолвит ключи хранения **исключительно** из доверенных записей PostgreSQL (`dataset_versions`, `dataset_ingestion_artifacts`).
4. Разделение идентичностей:
   - `outbox_event_id` — стабильный ID события в `outbox_events`.
   - `transport_task_id` — свежий UUID на каждую попытку `broker.kick()` (`publisher.py:141`).
   - `idempotency_key` — `dataset_ingestion_requested:v1:{dataset_version_id}:{generation}` (`uq_outbox_events_idempotency_key`).
   - `generation` — монотонный номер генерации события для `dataset_version_id` (`>= 1`).
   - `attempt_id` — свежий UUID на каждый успешный `POST /attempts/claim` (`200 claimed`).
   - `lease_token` — свежий UUID fencing-токен активной попытки (`dataset_versions.ingestion_lease_owner`).

---

## 2. Канонический контракт планирования (`available_at` vs `ingestion_next_attempt_at`)

Проверено в baseline:
- В `OutboxEventEnvelope` (`envelope.py`) сейчас **нет** поля планирования.
- `OutboxProducer.append_event()` (`producer.py:72`) жёстко пишет `"next_attempt_at": event.created_at`.
- `OutboxClaimRepository._CLAIM_BATCH_SQL` (`outbox_dispatcher/repository.py:55`) выбирает `WHERE published_at IS NULL AND dead_lettered_at IS NULL AND next_attempt_at <= clock_timestamp()`.

**Единственный канонический контракт (запрещены два взаимозаменяемых имени!):**

| Уровень | Каноническое имя | Владелец | Правила |
|---|---|---|---|
| **Публичный API `OutboxEventEnvelope`** | **`available_at: datetime \| None = None`** *(новое опциональное поле; `next_attempt_at` в конверт НЕ добавляется!)* | Вызыватель `OutboxProducer.append_event()` | Если `None` → `OutboxProducer` ставит `outbox_events.next_attempt_at = event.created_at`. Если задано → обязано быть timezone-aware, нормализуется к UTC (`astimezone(UTC)`). Значение в прошлом допустимо (событие сразу готово к публикации). |
| **БД `public.outbox_events`** | `next_attempt_at TIMESTAMPTZ NOT NULL` *(существующая колонка)* | При вставке — `OutboxProducer`; при сбоях Redis — `outbox_dispatcher.release_for_retry()` | Диспетчер фильтрует строго `next_attempt_at <= clock_timestamp()`. Отложенная публикация **не** удерживает lease диспетчера (строка просто не выбирается в `claim_batch()` до наступления `next_attempt_at`). |
| **БД `public.dataset_versions`** | `ingestion_next_attempt_at TIMESTAMPTZ NULL` | Только `apps/api` (`POST /fail` в одной TX с `OutboxProducer.append_event(available_at=retry_at)` и `POST /claim`) | Бизнес-таймстемп следующего разрешённого запуска инжестинга. `outbox_dispatcher` эту колонку **не** читает и **не** пишет. |
| **Транспорт `OutboxTransportEnvelope` v1** | *(не добавляется)* | — | Контракт v1 остаётся неизменным. |

---

## 3. Событие Outbox: `dataset.ingestion.requested` (`v1.0`)

### 3.1. Конверт

| Поле | Значение / формат |
|---|---|
| `id` / `outbox_event_id` | UUID v4 |
| `event_type` | `"dataset.ingestion.requested"` |
| `schema_version` | `"1.0"` |
| `aggregate_type` | `"dataset_version"` |
| `aggregate_id` | `<dataset_version_id>` (UUID) |
| `created_at` | Timezone-aware UTC ISO-8601 |
| `available_at` *(только вход `OutboxEventEnvelope` → PG `next_attempt_at`)* | UTC (`None` при первичном upload; `retry_at` при `transient_retry`; `clock_timestamp()` при `recovery_requeue`) |
| `correlation_id` | `get_trace_id()` (`^[A-Za-z0-9._:-]{1,128}$`) или `null` |
| `idempotency_key` *(только PG)* | `dataset_ingestion_requested:v1:{dataset_version_id}:{generation}` |

### 3.2. JSON Schema `payload` (`dataset_ingestion_requested.v1.json`)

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
- `EVENT_TYPE_ROUTES` (`workers/outbox_dispatcher/src/outbox_dispatcher/routing.py`):
  ```python
  EVENT_TYPE_ROUTES: dict[tuple[str, str], str] = {
      ("diagnostic.transport_probe", "1.0"): "platform.transport_probe",
      ("dataset.ingestion.requested", "1.0"): "datasets.ingest_version",
  }
  ```

### 3.3. Taskiq Result Backend Summary (обезличенный)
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
Допустимые `status`: `"processed"`, `"failed"`, `"retry_scheduled"`, `"skipped_terminal"`, `"skipped_stale_generation"`, `"skipped_busy"`, `"skipped_backoff"`, `"lease_lost"`.

---

## 4. Унифицированная HMAC-конфигурация и Fail-Closed Replay Protection (`ING-DEC-05`)

> [!IMPORTANT]
> **Сетевая изоляция обязательна.** Подписанные токены не заменяют сетевые ACL. `/internal/v1/ingestion/*` обязан быть заблокирован на внешнем reverse-proxy/ingress (HTTP 404/403), работать только во внутренней сети и без CORS.

### 4.1. Три строго разделённых криптографических домена

| Домен | Кто владеет ключами | Канонические имена переменных | Назначение |
|---|---|---|---|
| **1. User JWT** | Только `apps/api` | `JWT_SIGNING_KEY` (существует в `bootstrap/config.py`) | Аутентификация пользователей (никогда не принимается Internal API). |
| **2. Service-level HMAC (`claim`)** | `apps/api` (keyring) + `taskiq_worker` (только активный ключ) | API: `INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_KEYRING_JSON`<br>Worker: `INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_ACTIVE_KEY` | Подпись вызовов `POST /internal/v1/ingestion/attempts/claim`. |
| **3. Capability-token signing (`/attempts/{id}/*`)** | **ТОЛЬКО `apps/api`** (`taskiq_worker` ключ **не** получает!) | API: `INGESTION_CAPABILITY_ACTIVE_KEY_ID`, `INGESTION_CAPABILITY_KEYRING_JSON` | Подпись короткоживущих capability-токенов попытки. Компрометация воркера не позволяет подделать токен на чужой `attempt_id` или `workspace_id`. |

### 4.2. Формат, валидация старта и ротация ключей
- **Формат `kid`:** `^[a-z][a-z0-9_-]{1,31}$` (например, `"k1"`, `"k2"`).
- **Формат keyring JSON:** плоский JSON-объект `{ "<kid>": "<secret_utf8>" }`, где каждый секрет имеет длину **>= 32 байт UTF-8** и не содержит `"change_me"` / `"placeholder"` в `production`. Максимум 4 ключа одновременно (active + previous + rollback margin).
- **Startup validation (fail fast при нарушении):**
  1. `active_kid` обязан присутствовать среди ключей keyring (иначе ошибка старта API).
  2. Секреты keyring не могут совпадать друг с другом, с `JWT_SIGNING_KEY` или с `AUTH_RATE_LIMIT_HMAC_KEY`.
  3. В `WorkerSettings` при включённом ingestion обязательны непустые `INGESTION_HMAC_ACTIVE_KEY_ID` (по regex `kid`) и `INGESTION_HMAC_ACTIVE_KEY` (`>= 32` байт).
- **Неизвестный `kid` в запросе:** `401 INTERNAL_AUTH_INVALID` (одинаковое внешнее тело ответа, без раскрытия списка известных `kid`; в warning-логе пишется только санированный `kid`, сам секрет/подпись — никогда).
- **Произвольные ключи от воркера:** API **всегда** ищет ключ исключительно в собственном `INGESTION_HMAC_KEYRING_JSON[kid]`.
- **Детерминированная процедура ротации Service HMAC (`k1` → `k2`):**
  1. **API deploy:** добавить `k2` в `INGESTION_HMAC_KEYRING_JSON` (`{"k1": "...", "k2": "..."}`), оставить `INGESTION_HMAC_ACTIVE_KEY_ID=k1`. API принимает оба ключа (`k1` и `k2`).
  2. **Worker deploy:** обновить `INGESTION_HMAC_ACTIVE_KEY_ID=k2` и `INGESTION_HMAC_ACTIVE_KEY=<secret_k2>`. При временном расхождении версий (часть воркеров на `k1`, часть на `k2`) оба типа запросов успешно проходят.
  3. **Grace period (минимум `10 мин` после полного rollout воркеров):** API обновляет `INGESTION_HMAC_ACTIVE_KEY_ID=k2` и мониторит метрику `internal_auth_claims_total{kid="k1"} == 0`.
  4. **Cleanup:** удалить `k1` из `INGESTION_HMAC_KEYRING_JSON`. Запросы с `k1` начинают получать `401 INTERNAL_AUTH_INVALID`.
  5. **Rollback:** до шага 4 откат воркера на `k1` работает бесшовно (т. к. `k1` всё ещё в keyring API). После шага 4 требуется сначала вернуть `k1` в keyring API, затем откатить воркер.
- **Ротация Capability-ключей (только `apps/api`):** аналогично, grace period `>= 2 * INGESTION_LEASE_TTL_SECONDS` (`120s`), чтобы все выданные до переключения токены дожили до своего `exp` / следующего `heartbeat`.
- **Логирование:** значения `Authorization`, `X-Internal-Signature`, `INGESTION_HMAC_*`, `INGESTION_CAPABILITY_*` никогда не логируются и не попадают в ошибки.

### 4.3. Service HMAC подпись и **FAIL-CLOSED** Replay Protection (`claim`)
- **Заголовки запроса:**
  - `X-Internal-Key-Id: <kid>`
  - `X-Internal-Timestamp: <unix-epoch-seconds>` (строго `^\d{10,11}$`, UTC)
  - `X-Internal-Nonce: <canonical-lowercase-uuid4>` (CSPRNG 128-bit, 36 символов, `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
  - `X-Internal-Signature: v1=<lowercase-hex-hmac-sha256>`
- **Каноническая строка (UTF-8, разделитель `\n`):**
  ```
  v1
  POST
  /internal/v1/ingestion/attempts/claim
  <timestamp>
  <nonce>
  <lowercase-hex-sha256-of-raw-request-body>
  ```
- **Допуск часов (clock skew):** **`±30s`**.
- **Атомарная Redis replay protection (строго `FAIL-CLOSED`!):**
  - Ключ: `ada:internal_nonce:{kid}:{nonce}`
  - Команда: **`SET ada:internal_nonce:{kid}:{nonce} "1" NX EX 90`** (TTL `90s` > `2 * 30s + 30s` запас).
  - Результат `True` (ключ создан) → продолжить обработку `claim`.
  - Результат `None` (дубликат nonce) → **`403 INTERNAL_AUTH_REPLAY`**.
  - Redis `None`, таймаут, разрыв соединения, `RedisError` → **`503 REPLAY_PROTECTION_UNAVAILABLE`** (`retryable=true`). **PostgreSQL idempotency и `FOR UPDATE` НЕ используются как замена проверки nonce.** Воркер **не** отправляет `XACK` при `503`.
  - **Потеря данных / рестарт Redis:** используется AOF `appendfsync everysec` (`compose.dev.yml` / `compose.ci.yml`). Остаточный риск потери ≤1s nonce-ключей при жёстком крахе Redis ограничен окном `±30s` и сетевой изоляцией (бизнес-состояние защищено PG `FOR UPDATE`).
  - **Повтор HTTP-запроса `claim` после сетевого сбоя:** воркер **всегда** генерирует **новый** `X-Internal-Nonce`, **новый** `X-Internal-Timestamp` и пересчитывает `X-Internal-Signature`.

**Разграничение 4 схожих ситуаций:**

| Ситуация | Признак | Реакция |
|---|---|---|
| **1. Replay перехваченного HTTP-запроса** | Тот же `X-Internal-Nonce` (в пределах 90s) | `403 INTERNAL_AUTH_REPLAY` |
| **2. Легитимный повтор после сетевого сбоя** | Новый `X-Internal-Nonce` + новый timestamp + валидная подпись, тот же `outbox_event_id` | Проходит проверку подписи и обрабатывается идемпотентно через PG |
| **3. Дублирующая бизнес-операция** | Повтор доставки того же `outbox_event_id` / `generation` | `200 already_terminal` / `skipped_stale_generation` / `409 LEASE_BUSY` / `BACKOFF_ACTIVE` |
| **4. Повторная попытка инжестинга** | Новый `attempt_id` + новый `lease_token`, `ingestion_attempt_count + 1` | `200 claimed` (в пределах `INGESTION_MAX_ATTEMPTS`) |

### 4.4. Per-attempt Capability Token (`/attempts/{attempt_id}/*`)
- **Формат:** `v1.<base64url_nopad(header_json)>.<base64url_nopad(claims_json)>.<base64url_nopad(sig)>`
- **Заголовок:** `{"alg":"HS256","typ":"ADA-CAP","kid":"<cap_active_kid>"}`
- **Ключ подписи:** `INGESTION_CAPABILITY_KEYRING_JSON[kid]` (API-only!), проверка `hmac.compare_digest()`.
- **Обязательные claims (`extra="forbid"`, сортированные ключи):**
  `iss="ada-api-internal"`, `aud="ada-ingestion-worker-api"`, `jti` (UUID), `attempt_id` (UUID), `workspace_id` (UUID), `dataset_id` (UUID), `dataset_version_id` (UUID), `lease_token` (UUID), `scopes` (подмножество `["heartbeat","raw:read","status:write","parquet:write","complete","fail"]`; для Parquet zero-copy `parquet:write` **не** выдаётся), `iat`, `nbf` (`iat - 5`), `exp` (`min(lease_expires_at, iat + lease_ttl)`).
- **Clock skew:** `±5s` на `nbf`/`exp`; проверка `ingestion_lease_expires_at > clock_timestamp()` в PG — строгая.

---

## 5. Полная спецификация Internal Ingestion API (7 эндпоинтов)

Базовый префикс: `/internal/v1/ingestion`. Пользовательские JWT везде отклоняются с `401`. Все ошибки возвращаются в стандартном JSON envelope (`code`, `message`, `retryable`, `trace_id`).

### 5.1. `POST /internal/v1/ingestion/attempts/claim`
- **Auth:** Service HMAC (`INGESTION_HMAC_*`) + **fail-closed** Redis nonce. **Limit:** `4 KiB`.
- **Request:** `{outbox_event_id, workspace_id, dataset_id, dataset_version_id, worker_id, expected_raw_sha256, expected_raw_file_size_bytes, generation}`.
- **Responses:**
  - `200 claimed`: `{decision: "claimed", attempt_id, lease_token, lease_expires_at, capability_token, file_format, raw_sha256, raw_file_size_bytes, processing_limits, csv_options, attempt_number}`.
  - `200 already_terminal`: `{decision: "already_terminal", current_status}` (`processed` / `profiling` / `ready` / `failed` / `dataset deleted`).
  - `200 skipped_stale_generation`: `{decision: "skipped_stale_generation", current_generation}` (когда `request.generation < dataset_versions.ingestion_generation_count`).
  - `401`: `INTERNAL_AUTH_INVALID` (подпись, неизвестный `kid`, `timestamp` вне `±30s`).
  - `403`: `INTERNAL_AUTH_REPLAY` (дубликат nonce).
  - `404`: `DATASET_VERSION_NOT_FOUND`.
  - `409`: `LEASE_BUSY` (`{decision: "lease_busy", lease_expires_at}`), `BACKOFF_ACTIVE` (`{decision: "backoff_active", next_attempt_at, retry_event_scheduled: true}`), `ATTEMPT_LIMIT_EXCEEDED`, `GENERATION_LIMIT_EXCEEDED`, `RAW_METADATA_MISMATCH`.
  - `503`: `REPLAY_PROTECTION_UNAVAILABLE` | `DB_UNAVAILABLE`.
- **Логи/метрики:** `ingestion_started`, `queue_wait_duration`, `internal_auth_claims_total{kid}`.

### 5.2. `POST /internal/v1/ingestion/attempts/{attempt_id}/heartbeat`
- **Auth:** Bearer `capability_token` (scope `heartbeat`). **Limit:** `1 KiB`.
- **Request:** `{"current_stage": "validating" | "converting"}`.
- **Response `200`:** `{"lease_expires_at": "iso8601", "capability_token": "<refreshed>"}`.
- **Errors:** `401`, `403`, `409 LEASE_LOST`, `503 DB_UNAVAILABLE`.

### 5.3. `GET /internal/v1/ingestion/attempts/{attempt_id}/raw`
- **Auth:** Bearer `capability_token` (scope `raw:read`).
- **Response `200`:** `application/octet-stream` streaming (`Content-Length`, `X-Content-SHA256`, `Cache-Control: no-store`).
- **Errors:** `401`, `403`, `404 RAW_OBJECT_MISSING`, `409 LEASE_LOST`, `422 RAW_INTEGRITY_MISMATCH`, `503 STORAGE_READ_FAILED`.
- **TX:** read-check закрывается **до** `StorageBackend.open_read(..., expected_sha256=...)`.

### 5.4. `POST /internal/v1/ingestion/attempts/{attempt_id}/status`
- **Auth:** Bearer `capability_token` (scope `status:write`). **Limit:** `1 KiB`.
- **Request:** `{"target_status": "converting"}`.
- **Response `200`:** `{"status": "converting"}` (идемпотентно при повторе под тем же `lease_token`).
- **Errors:** `401`, `403`, `409 LEASE_LOST` | `INVALID_VERSION_STATE_TRANSITION`.
- **Логи:** `validation_completed`.

### 5.5. `PUT /internal/v1/ingestion/attempts/{attempt_id}/parquet`
- **Auth:** Bearer `capability_token` (scope `parquet:write`; **не выдаётся** для Parquet zero-copy).
- **Limit:** `DEFAULT_MAX_PARQUET_OUTPUT_BYTES` (`512 MiB`), обязательные `Content-Length` и `X-Content-SHA256`.
- **Response `200`:** `{"artifact_id": "uuid", "parquet_sha256": "hex64", "parquet_file_size_bytes": 12345}`.
- **Errors:** `401`, `403`, `409 LEASE_LOST`, `413 PROCESSING_OUTPUT_TOO_LARGE`, `422 INTEGRITY_MISMATCH`, `503 STORAGE_WRITE_FAILED`.
- **TX A → Storage → TX B:** `INSERT dataset_ingestion_artifacts(status='staging', storage_key=parquet_key, attempt_lease_token=lease_token)` **до** `put_object()`; при потере lease в TX B (или невалидном статусе версии) строка атомарно переводится в `pending_delete` с `last_error_code='LEASE_LOST'` и **коммитится до** возврата `409 LEASE_LOST` (исключение не откатывает очистку).
- **Транзакционный контракт `claim_attempt()`:** все изменения состояния (переход в `failed` при `ATTEMPT_LIMIT_EXCEEDED`/`GENERATION_LIMIT_EXCEEDED`, создание отсутствующего retry-события `OutboxEvent(available_at=ingestion_next_attempt_at)` при `409 BACKOFF_ACTIVE`) фиксируются (`COMMIT`) **до** маппинга внутреннего результата `_ClaimTxOutcome` в HTTP-исключение (`409`). При ошибке БД до коммита выполняется полный откат.

### 5.6. `POST /internal/v1/ingestion/attempts/{attempt_id}/complete` (Durable Idempotent Completion!)
- **Auth:** Bearer `capability_token` (scope `complete`). **Limit:** `1 MiB` (`schema_json`, `allow_nan=False`, без примеров строк).
- **Request:** `{row_count, column_count, schema_json, parser_name, parser_version, schema_contract_version, converted_to_parquet, artifact_id, parquet_sha256, parquet_file_size_bytes, stats}`.
- **Минимальные durable поля на `dataset_versions` (миграция `0011`):**
  - `ingestion_completed_attempt_id UUID NULL`
  - `ingestion_completed_lease_token UUID NULL`
  - *(Сырые `capability_token` в БД НЕ хранятся! Повтор работает пока не истёк `exp <= 60s`; после `exp` воркер/PEL обращается к `claim`, получая `200 already_terminal`.)*
  - `CHECK`: оба `ingestion_completed_*` либо `NULL`, либо оба `NOT NULL` (обратная совместимость для старых `ready`-строк до `0011`).
- **Строгий порядок валидации внутри `SELECT ... FOR UPDATE` на `dataset_versions`:**
  1. Сначала криптопроверка capability token (подпись, `kid`, `iss`, `aud`, `scope`, `nbf`/`exp`, `claims.attempt_id == path.attempt_id`).
  2. **Replay check ПЕРЕД active-lease check** — если `version.status IN ('processed', 'profiling', 'ready')`:
     - Проверить `version.ingestion_completed_attempt_id == claims.attempt_id` (`409 ATTEMPT_MISMATCH` при несовпадении).
     - Проверить `version.ingestion_completed_lease_token == claims.lease_token` (`409 LEASE_LOST` при несовпадении).
     - Сверить неизменяемый digest/поля: `parquet_sha256`, `parquet_file_size_bytes`, `row_count`, `col_count`, `parser_name`, `parser_version`, `schema_contract_version`, канонический `schema_json` и (для `converted_to_parquet=true`) соответствие `artifact_id` коммиченному артефакту. При расхождении → **`409 COMPLETION_PAYLOAD_MISMATCH`**.
     - Если всё совпало → **`200 OK {"status": version.status, "completed_at": version.ingestion_completed_at, "idempotent_replay": true}`** (без мутации БД и без дубликата в `audit_events`!).
  3. **Terminal failure check:** если `version.status == 'failed'` → **`409 VERSION_ALREADY_FAILED`**.
  4. **Active-lease check** (только для нетерминальных `validating`/`converting`): проверить `ingestion_lease_owner == claims.lease_token` AND `ingestion_lease_expires_at > clock_timestamp()` (иначе **`409 LEASE_LOST`**).
  5. Атомарно записать `parquet_*`, `row_count`, `col_count`, `schema_json`, `parser_*`, `status='processed'`, **`ingestion_completed_attempt_id=claims.attempt_id`**, **`ingestion_completed_lease_token=claims.lease_token`**, `ingestion_completed_at=clock_timestamp()`, **очистить** `ingestion_lease_owner=NULL`, `ingestion_lease_expires_at=NULL`, `ingestion_next_attempt_at=NULL`, обновить `dataset_ingestion_artifacts` (`committed` / `pending_delete`), записать `AuditService.record_event("dataset.ingestion.completed")` → **`200 OK {"status": "processed", "completed_at": ..., "idempotent_replay": false}`**.

**Таблица точного поведения `POST /attempts/{attempt_id}/complete`:**

| Ситуация | HTTP статус | Код / ответ | Мутация БД |
|---|---|---|---|
| Первое валидное завершение | `200 OK` | `{"status":"processed","idempotent_replay":false}` | Да + audit |
| Точный повтор успешного завершения (после потери HTTP-ответа, до `exp`) | `200 OK` | `{"status":"processed","idempotent_replay":true}` | Нет |
| Повтор от другого `attempt_id` | `409 Conflict` | `ATTEMPT_MISMATCH` | Нет |
| Повтор с устаревшим `lease_token` | `409 Conflict` | `LEASE_LOST` | Нет |
| Завершение после старта более новой попытки | `409 Conflict` | `LEASE_LOST` | Нет |
| Завершение после терминального `failed` | `409 Conflict` | `VERSION_ALREADY_FAILED` | Нет |
| Повтор с несовпадающими метаданными/артефактом | `409 Conflict` | `COMPLETION_PAYLOAD_MISMATCH` | Нет |

### 5.7. `POST /internal/v1/ingestion/attempts/{attempt_id}/fail`
- **Auth:** Bearer `capability_token` (scope `fail`). **Limit:** `2 KiB`.
- **Request:** `{"error_code": "<allowlist>", "retryable": bool, "stage": "download"|"validate"|"convert"|"upload_parquet"|"internal"}`.
- **Allowlist `error_code`:** 18 кодов `ProcessingErrorCode` + `RAW_INTEGRITY_MISMATCH`, `RAW_OBJECT_MISSING`, `STORAGE_READ_FAILED`, `STORAGE_WRITE_FAILED`, `PROCESSING_TIMEOUT`, `WORKER_SHUTDOWN`, `API_UNAVAILABLE`, `ATTEMPT_LIMIT_EXCEEDED`, `GENERATION_LIMIT_EXCEEDED`, `PROCESSING_INTERNAL_ERROR`. Сервер принудительно выставляет `retryable=false` для всех `is_user_error=True`.
- **Атомарная TX (протокол из [docs/49](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) §4):** переводит `staging`-артефакты попытки в `pending_delete`; при исчерпании `max_attempts`/`max_total_generations` или `not retryable` переводит в терминальный `failed` + audit; иначе вычисляет `retry_at = clock_timestamp() + backoff`, увеличивает `ingestion_generation_count`, ставит `ingestion_next_attempt_at = retry_at`, очищает lease и вставляет `OutboxEventEnvelope(..., available_at=retry_at)` в той же TX!
- **Responses:** `200 {"status": "failed", "is_terminal": true, "next_attempt_at": null}` | `200 {"status": "retry_scheduled", "is_terminal": false, "next_attempt_at": "...", "generation": N}` | `409 LEASE_LOST`.
