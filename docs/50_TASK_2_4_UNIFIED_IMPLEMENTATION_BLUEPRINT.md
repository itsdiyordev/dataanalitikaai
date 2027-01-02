# Единый чертёж реализации пайплайна инжестинга датасетов (`TASK 2.4`)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md` |
| **Задача** | `TASK 2.4.0 — Architecture Remediation & Unified Implementation Blueprint` |
| **Тип документа** | **DESIGN-ONLY MASTER BLUEPRINT** (код, миграции, зависимости, Docker и CI НЕ изменялись) |
| **Статус** | `PROPOSED — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `bf1c9838ef6e0065d527454053bc440511f293a6` (миграция `0010_upload_recovery_attempts`) |
| **Нормативные детали** | [47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md](./47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md), [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md), [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) |
| **Режим будущей реализации** | **ОДНА мастер-задача (`TASK 2.4`)** с внутренними этапами выполнения (без 6 отдельных промптов) |

> [!IMPORTANT]
> Этот документ консолидирует бывшие `TASK 2.4.1`–`2.4.6` в **один согласованный объём поставки**. Никакой код ещё не написан. Перед запуском мастер-промпта реализации владелец проекта должен явно утвердить решения `ING-DEC-01`–`ING-DEC-06`. Решения `OD-006`, `OD-008` (XLSX) и `OD-014` (RLS) остаются **`OPEN`**.

---

## 1. Финальная архитектура и ответственность компонентов

Сохраняется **модульный монолит** (`apps/api`) и изоляция процессов (`outbox_dispatcher`, `taskiq_worker`, будущий `analytics_worker`). Новые микросервисы не добавляются.

- **`apps/api` — Upload API (`DatasetUploadService`):** в существующей TX3 атомарно создаёт `dataset_versions(status='uploaded')`, завершает `upload_idempotency_keys` и вызывает `OutboxProducer.append_event()` (`dataset.ingestion.requested` v1.0, `generation=1`).
- **`apps/api` — Dataset Registry (`DatasetRegistryService` / `DatasetRepository`):** хранит неизменяемые raw-метаданные, управляет статусами (включая `processed`), защищает терминальные `READY`/`FAILED` и `processed`-артефакты от перезаписи.
- **`apps/api` — Internal Ingestion Control & Artifact API (`/internal/v1/ingestion/*`):** единственный шлюз воркера к PostgreSQL, `StorageBackend`, `dataset_ingestion_artifacts`, `OutboxProducer` (для durable retry) и `AuditService`.
- **`apps/api` — Ingestion Recovery & Orphan Reaper:** периодическая задача в `apps/api`, восстанавливающая просроченные `ingestion_lease_expires_at`, зависшие `uploaded` (защита от потери Redis AOF) и безопасно удаляющая `pending_delete` артефакты с проверкой всех ссылок.
- **`workers/outbox_dispatcher`:** под ограниченной ролью `ada_outbox_dispatcher` переносит `dataset.ingestion.requested` из `outbox_events` в Redis Streams по статическому allowlist `EVENT_TYPE_ROUTES`, уважает `dead_lettered_at` и `max_attempts`.
- **`workers/taskiq_worker`:** полностью изолированный от PG и `StorageBackend` процесс с локальной зависимостью на `packages/tabular_processing` (`pyarrow==27.0.0`). Выполняет задачу `datasets.ingest_version`, соблюдая единый протокол `XACK` и self-fencing при потере `heartbeat`.
- **`packages/tabular_processing`:** без изменений границ и зависимостей (только `pyarrow==27.0.0`, чистый `BinaryIO`).

---

## 2. Реестр решений `ING-DEC-01` – `ING-DEC-06` (все `RECOMMENDED / PROPOSED`)

| ID | Рекомендованное решение | Статус | Ключевое требование |
|---|---|---|---|
| **ING-DEC-01** | Ввести статус **`processed`** (`uploaded → validating → converting → processed`, далее в будущей `TASK 2.5`: `processed → profiling → ready`) | `PROPOSED` | `profile_json`/`quality_report_json`/`quality_score` строго `NULL`; никаких заглушек |
| **ING-DEC-02** | **Option A:** Scoped Internal Ingestion API (`/internal/v1/ingestion/*`) | `PROPOSED` | 0 PG creds, 0 SQLAlchemy, 0 FS mount, 0 `JWT_SIGNING_KEY` в `taskiq_worker` |
| **ING-DEC-03** | **Zero-copy** для загруженного `.parquet` (`parquet_storage_key = raw_storage_key`) | `PROPOSED` | Raw `sha256`/`file_size_bytes` неизменны; ref-check обоих полей и staging перед `delete_object()` |
| **ING-DEC-04** | Аддитивные `max_attempts` и `dead_lettered_at` в `outbox_events` | `PROPOSED` | Обновить `infra/postgres/01_create_outbox_dispatcher_role.sql`: `GRANT UPDATE (..., dead_lettered_at)`, **БЕЗ** `UPDATE` на `max_attempts`; лимит `ingestion_generation_count` |
| **ING-DEC-05** | **HMAC-SHA256** (service signature + nonce на `claim`; capability token с `kid`/`aud`/`scopes`/`exp`/`lease_token` на `/attempts/{id}/*`) | `PROPOSED` | Сетевая изоляция обязательна; отдельный keyring, НЕ `JWT_SIGNING_KEY` |
| **ING-DEC-06** | `max_attempts=3`, `processing_timeout=180s`, `lease_ttl=60s`, `heartbeat=15s`, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000` | `PROPOSED` | Математически проверено: `15 <= 60/4`, `180+15+10=205 < 300`, 12 продлений за задачу |

> **Зависимость с baseline документации:** после явного утверждения `ING-DEC-01` владельцем проекта синхронизировать `FR-014` в `docs/02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md` и `AC-FR-014` в `docs/07_ACCEPTANCE_CRITERIA.md`.

---

## 3. Спецификация миграций БД (аддитивная миграция `0011_dataset_ingestion_pipeline`)

Ревизия `0011_dataset_ingestion_pipeline` (после `0010_upload_recovery_attempts`), **без переименования или удаления** существующих колонок.

### 3.1. Изменения `public.dataset_versions`
- Новые колонки:
  - `parquet_file_size_bytes BIGINT NULL` (`CHECK >= 0`)
  - `parquet_sha256 VARCHAR(64) NULL` (`CHECK hex64`)
  - `parser_name VARCHAR(64) NULL`
  - `parser_version VARCHAR(32) NULL`
  - `schema_contract_version INTEGER NULL` (`CHECK > 0`)
  - `ingestion_attempt_count INTEGER NOT NULL DEFAULT 0` (`CHECK >= 0`)
  - `ingestion_generation_count INTEGER NOT NULL DEFAULT 1` (`CHECK >= 1`)
  - `ingestion_lease_owner UUID NULL`
  - `ingestion_lease_expires_at TIMESTAMPTZ NULL` (`CHECK`: оба lease-поля NULL или оба NOT NULL)
  - `ingestion_next_attempt_at TIMESTAMPTZ NULL`
  - `ingestion_started_at TIMESTAMPTZ NULL`
  - `ingestion_completed_at TIMESTAMPTZ NULL`
  - `ingestion_updated_at TIMESTAMPTZ NULL`
  - `ingestion_last_error_code VARCHAR(64) NULL`
- Обновить CHECK `ck_dataset_versions_status_allowlist`: добавить `'processed'`.
- Новые индексы:
  - `ix_dataset_versions_ingestion_lease_expiry` `(ingestion_lease_expires_at) WHERE ingestion_lease_owner IS NOT NULL`
  - `ix_dataset_versions_status_updated` `(status, ingestion_updated_at)`
  - `ix_dataset_versions_uploaded_recovery` `(created_at) WHERE status = 'uploaded' AND ingestion_lease_owner IS NULL`

### 3.2. Новая таблица `public.dataset_ingestion_artifacts`
Точная схема зафиксирована в [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) (раздел 3.2): `id`, `dataset_version_id` (`FK ON DELETE SET NULL`), `workspace_id`, `storage_key` (`UNIQUE`), `artifact_kind`, `attempt_lease_token`, `status` (`staging` | `committed` | `pending_delete` | `deleted`), `sha256`, `size_bytes`, `delete_attempt_count`, `last_error_code`, `created_at`, `updated_at`, индексы `ix_ingestion_artifacts_cleanup` и `ix_ingestion_artifacts_version`.

### 3.3. Изменения `public.outbox_events` + роль `ada_outbox_dispatcher`
- Добавить `max_attempts INTEGER NOT NULL DEFAULT 20` (`CHECK max_attempts >= 1`) и `dead_lettered_at TIMESTAMPTZ NULL`.
- Пересоздать частичные индексы `ix_outbox_events_pending_dispatch` и `ix_outbox_events_lease_recovery` с условием `AND dead_lettered_at IS NULL`.
- Добавить индекс `ix_outbox_events_dead_lettered` `(dead_lettered_at) WHERE dead_lettered_at IS NOT NULL`.
- Обновить `infra/postgres/01_create_outbox_dispatcher_role.sql`: добавить **`dead_lettered_at`** в `GRANT UPDATE (...)`; **`max_attempts` оставить без права `UPDATE`**.

### 3.4. Безопасность `OutboxProducer`
Добавить опциональный параметр `available_at: datetime | None = None` в `OutboxEventEnvelope` / `OutboxProducer.append_event()` (по умолчанию `created_at`), чтобы `POST /fail` мог атомарно ставить будущий `next_attempt_at` при transient retry без ломающих изменений существующих вызывателей.

---

## 4. Контракты событий и Internal API

Все точные JSON Schema, заголовки, коды ошибок и лимиты приведены в [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md):
- Новый файл `packages/contracts/schemas/dataset_ingestion_requested.v1.json` + пример в `packages/contracts/examples/`.
- `EVENT_TYPE_ROUTES` в `workers/outbox_dispatcher/src/outbox_dispatcher/routing.py`: добавить `("dataset.ingestion.requested", "1.0"): "datasets.ingest_version"`.
- 7 эндпоинтов `/internal/v1/ingestion/`:
  - `POST /attempts/claim`
  - `POST /attempts/{attempt_id}/heartbeat`
  - `GET /attempts/{attempt_id}/raw`
  - `POST /attempts/{attempt_id}/status`
  - `PUT /attempts/{attempt_id}/parquet`
  - `POST /attempts/{attempt_id}/complete`
  - `POST /attempts/{attempt_id}/fail`

---

## 5. Модель безопасности Internal API

- Сетевая изоляция: префикс `/internal/v1/ingestion/*` запрещён на публичном ingress, без CORS, без пользовательских JWT.
- Service auth на `claim`: `X-Internal-Key-Id`, `X-Internal-Timestamp` (`±30s`), `X-Internal-Nonce` (Redis `SET NX EX 60`), `X-Internal-Signature` (`v1=<hex HMAC-SHA256>`, `hmac.compare_digest`).
- Capability token на 6 остальных эндпоинтов: `v1.<b64url(hdr)>.<b64url(claims)>.<b64url(sig)>`, обязательные claims `iss`, `aud`, `jti`, `attempt_id`, `workspace_id`, `dataset_id`, `dataset_version_id`, `lease_token`, `scopes`, `iat`, `nbf`, `exp` (`±5s` skew, строгое `clock_timestamp()` в PG).
- Ротация ключей через `kid` и `INGESTION_HMAC_KEYS_JSON` (active + previous), строго **отдельно** от `JWT_SIGNING_KEY` и `AUTH_RATE_LIMIT_HMAC_KEY`.
- Запрет произвольных `storage_key` / путей ФС из Redis или от воркера.
- Токены, подписи, `raw_storage_key` и сырые строки **никогда** не пишутся в логи, ошибки или Result Backend.

---

## 6. План интеграции воркера (`workers/taskiq_worker`)

1. Новый модуль `src/taskiq_worker/ingestion/`:
   - `client.py` — async `httpx` streaming клиент Internal API (подпись `claim` с nonce, Bearer capability token, обновление токена на каждом `heartbeat`, ограниченные таймауты и retry на `503` для `complete`/`fail`).
   - `temp_store.py` — изолированный приватный `tmp`-каталог с жёсткой квотой `INGESTION_MAX_TEMP_BYTES`, seekable-файлами (для `inspect_and_validate_parquet` и `ParquetWriter`), гарантированное удаление в `finally` и при старте воркера (stale temp cleanup).
   - `runner.py` — оркестрация `claim → download → validate/convert (в asyncio.to_thread с asyncio.wait_for 180s) → status → upload parquet (только CSV) → complete | fail` + параллельный `heartbeat_loop` (`15s`) с немедленной отменой при `409 LEASE_LOST` или потере связи до истечения safety margin.
   - `tasks/ingestion.py` — `@broker.task(task_name="datasets.ingest_version")` с валидацией `TransportEnvelopeV1` и `dataset.ingestion.requested` v1.0 payload, строгими правилами `XACK` из таблицы 2.1 `docs/49` и обезличенным summary-ответом.
2. Запрет регрессий: `platform.ping` и `platform.transport_probe` сохраняются без изменений.
3. Конфигурация `WorkerSettings`: новые поля `INGESTION_API_BASE_URL`, `INGESTION_SERVICE_KEY`, `INGESTION_SERVICE_KEY_ID`, `INGESTION_PROCESSING_TIMEOUT_SECONDS=180`, `INGESTION_HEARTBEAT_INTERVAL_SECONDS=15`, `INGESTION_LEASE_TTL_SECONDS=60` (для cross-field валидации с `REDIS_PENDING_IDLE_TIMEOUT_MS`), `INGESTION_SHUTDOWN_GRACE_SECONDS=15`, `INGESTION_TEMP_DIR`, `INGESTION_MAX_TEMP_BYTES`.

---

## 7. Жизненный цикл хранения и артефактов

- Raw-файл (`raw_storage_key`, `file_size_bytes`, `sha256`): **никогда** не модифицируется и не удаляется при сбое инжестинга (`ADR-008`).
- CSV: создаёт новый UUID-ключ в `dataset_ingestion_artifacts(status='staging')` **до** `put_object()`; при `complete` становится `committed` и записывается в `dataset_versions.parquet_storage_key`/`parquet_sha256`/`parquet_file_size_bytes`; все предыдущие `staging`-артефакты версии → `pending_delete`.
- Parquet (zero-copy `ING-DEC-03`): `parquet_storage_key = raw_storage_key`, `parquet_sha256 = sha256`, `parquet_file_size_bytes = file_size_bytes`, `converted_to_parquet = false`.
- Очистка `pending_delete`: **только** `Reaper`, строго вне транзакции, с проверкой отсутствия ссылок в `dataset_versions.raw_storage_key`, `dataset_versions.parquet_storage_key` и `dataset_ingestion_artifacts(staging|committed)`.
- Удаление датасета: в одной TX переводит все уникальные ключи (`raw`, `parquet`, `artifacts`) в `pending_delete` (`FK ON DELETE SET NULL` сохраняет запись после удаления).

---

## 8. Единый протокол повторов и восстановления

Реализуется **строго** по таблице решений из раздела 2 [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md):
- PostgreSQL — единственный планировщик бизнес-повторов (`next_attempt_at` + новый `OutboxEvent(generation+1)` в одной TX с `POST /fail`).
- Redis PEL (`XAUTOCLAIM`, `300s`) — исключительно аварийная страховка до `XACK`.
- `Reaper` — страхует истёкшие `ingestion_lease_expires_at`, зависшие `uploaded` (потеря Redis AOF) и `pending_delete`.
- `max_total_generations` (default `10`) гарантирует отсутствие бесконечных циклов между `Reaper`, `Outbox` и `Worker`.

---

## 9. Наблюдаемость и аудит

- **9 обязательных событий/метрик** (safe metadata only, без сырых данных/путей/ключей/токенов):
  `ingestion_started`, `validation_completed`, `conversion_completed`, `ingestion_failed`, `processing_duration`, `processing_input_bytes`, `processing_output_bytes`, `retry_count`, `queue_wait_duration`.
- **Новые `AuditAction` (`modules/audit/schemas.py`):**
  - `dataset.ingestion.requested` (`allowed`, TX3 Upload API)
  - `dataset.ingestion.completed` (`allowed`, `POST /complete`)
  - `dataset.ingestion.failed` (`failed`, терминальный `POST /fail` / `ATTEMPT_LIMIT_EXCEEDED` / `GENERATION_LIMIT_EXCEEDED`)
  - `dataset.ingestion.dead_lettered` *(опционально для operator ops)*
- **Обязательное правило `audit/schemas.py`:** передавать ID версии в `resource_type="dataset_version"`, `resource_id=str(version_id)` — **не** добавлять ключи с подстроками `"dataset"` или `"token"` в `metadata`.

---

## 10. Влияние на Docker и зависимости

| Пакет | Изменение | Примечание |
|---|---|---|
| `packages/tabular_processing` | **Без изменений** | Только `pyarrow==27.0.0` |
| `workers/taskiq_worker` | Добавить локальную path-зависимость на `../../packages/tabular_processing` (`pyarrow==27.0.0`) + `httpx` | Обновить `workers/taskiq_worker/uv.lock`; проверить AST-изоляцию (no `sqlalchemy`/`psycopg`/`fastapi`/`autonomous_data_analyst`). Рост Docker-образа ~100–150 МБ из-за `pyarrow` wheel. |
| `workers/outbox_dispatcher` | **Без новых зависимостей** | Только `routing.py`, `repository.py`/`runner.py` (учёт `dead_lettered_at`, `max_attempts`) |
| `apps/api` | **Без новых runtime-зависимостей** | `hmac`, `hashlib`, `base64`, `tempfile` из stdlib |
| `apps/web` | **Без изменений** | — |
| `infra/postgres/01_create_outbox_dispatcher_role.sql` | Добавить `dead_lettered_at` в `GRANT UPDATE` | `max_attempts` остаётся без `UPDATE` |
| `.env.example` / `apps/api/.env.example` / `workers/taskiq_worker/.env.example` | Добавить non-secret placeholders для `INGESTION_*` | Никаких реальных секретов |

---

## 11. Стратегия CI и E2E тестирования (Linux `ubuntu-24.04`)

В `.github/workflows/ci.yml`:
1. **`compose-validate`:** расширить проверку JSON Schema на `dataset_ingestion_requested.v1.json` и его example.
2. **`api`:** прогоняет миграцию `0011` (`upgrade → downgrade → upgrade`), unit + PG integration тесты Internal API, HMAC, `dataset_ingestion_artifacts`, `Reaper`, `UploadService` TX3 Outbox atomicity, `processed` lifecycle, `audit_events`.
3. **`taskiq-worker`:** проверяет AST-границы (запрет `sqlalchemy`/`psycopg`/`fastapi`/`autonomous_data_analyst`), `ruff`, `mypy --strict`, тесты `datasets.ingest_version`, temp-cleanup, self-fencing, `SIGTERM`.
4. **`outbox-dispatcher`:** проверяет RBAC `ada_outbox_dispatcher` (может ставить `dead_lettered_at`, **НЕ** может менять `max_attempts`), dead-letter на transient exhaustion и invalid payload, маршрутизацию `dataset.ingestion.requested`.
5. **Сквозной E2E тест (в рамках `outbox-dispatcher` или нового 9-го обязательного job'а `ingestion-e2e`):** реальные **PostgreSQL 18.7 + Redis 8.12.2 + FastAPI (`uvicorn` subprocess) + `outbox_dispatcher` subprocess + `taskiq_worker` subprocess + `LocalFilesystemStorageBackend`**:
   - Полный CSV upload → `processed`, Parquet сохранён, `raw` цел, `schema_json`/`row_count`/`col_count`/`audit_events` проверены.
   - Полный Parquet upload → `processed`, zero-copy `parquet_storage_key == raw_storage_key`, `audit_events` проверены.
   - Включён в `ci-required`!

---

## 12. Матрица тестов безопасности

| № | Сценарий безопасности | Ожидаемый результат |
|---|---|---|
| **S-01** | Пользовательский JWT на `/internal/v1/ingestion/*` | `401 INTERNAL_AUTH_INVALID` |
| **S-02** | Подпись с неверным `kid` / подменённый body / `timestamp` вне `±30s` | `401` (без утечки деталей проверки) |
| **S-03** | Повтор `X-Internal-Nonce` в `claim` | `401/403 INTERNAL_AUTH_REPLAY` |
| **S-04** | Ротация ключей (`k1` → `k2`): старый активный токен `k1` валиден до `exp`, новый подписывается `k2` | `200` до `exp`, `401` после удаления `k1` |
| **S-05** | `capability_token` от `attempt_A` на `/attempts/{attempt_B}/*` или чужой `workspace_id`/`dataset_version_id` | `403` |
| **S-06** | `capability_token` со scope без `parquet:write` (zero-copy `.parquet`) на `PUT /parquet` | `403` |
| **S-07** | Истёкший `capability_token` или устаревший `lease_token` | `401` / `409 LEASE_LOST` |
| **S-08** | Попытка подмены `raw_storage_key` / `../` пути через Redis payload или тело запроса | Отклоняется схемой `additionalProperties: false` / `UNSUPPORTED_EVENT_TYPE` |
| **S-09** | `ada_outbox_dispatcher` пытается `UPDATE outbox_events SET max_attempts = 999` | PostgreSQL `InsufficientPrivilege` |
| **S-10** | Утечка секретов, `capability_token`, `raw_storage_key`, сырых строк в логах, ошибках, `audit_events`, Result Backend | 0 совпадений (автоматическая проверка caplog + inspect Redis keys) |
| **S-11** | CSV bomb / malformed UTF-8 / unterminated quote / Parquet decompression bomb | Терминальный `failed` с sanitized `ProcessingErrorCode`, temp-файлы удалены |
| **S-12** | Cross-workspace `dataset_id`/`dataset_version_id` в `claim` | `404` (без раскрытия существования) |

---

## 13. Матрица тестов внедрения отказов (Failure Injection)

Все тесты выполняются на **реальных** PG + Redis + `StorageBackend` (без моков критических слоёв!):
- **F-01:** Redis остановлен до TX3 → commit успешен → Redis запущен → dispatcher публикует → `processed`.
- **F-02:** Dispatcher убит после `XADD`, до `mark_published` → повторная публикация → дубль погашен `already_terminal`.
- **F-03:** Два воркера получают дублирующее сообщение одновременно → ровно один получает `claimed`, второй `LEASE_BUSY` и `XACK`; параллельной обработки нет.
- **F-04:** Воркер убит (`SIGKILL`) в середине CSV-конвертации → истекает lease → `Reaper`/`XAUTOCLAIM` → попытка №2 → `processed`.
- **F-05:** Воркер убит после `PUT /parquet` (`K1`), до `POST /complete` → попытка №2 пишет `K2` → `complete` переводит `K1 → pending_delete` → `Reaper` удаляет `K1`, `K2` цел и читается.
- **F-06:** `StorageBackend.delete_object()` временно падает → `K1` остаётся `pending_delete` → после восстановления удаляется.
- **F-07:** PG временно недоступен на `heartbeat` → воркер делает self-fencing и отменяет парсинг до истечения `lease_ttl`.
- **F-08:** Устаревший воркер вызывает `complete`/`parquet`/`fail` с `T1` после захвата `T2` → `409 LEASE_LOST`, состояние и артефакт `T2` не тронуты.
- **F-09:** `dataset` удалён до `claim` и во время обработки → `already_terminal` + `XACK`; все ключи (`raw`, `parquet`, `staging`) переведены в `pending_delete` и удалены (включая zero-copy `raw == parquet`).
- **F-10:** Превышение `processing_timeout` / `SIGTERM` → чистка temp, best-effort `POST /fail (retryable=true)` → durable retry `OutboxEvent(gen+1)` → `processed` (или `failed` после `max_attempts=3`).
- **F-11:** Потеря свежего сообщения в Redis (симуляция потери AOF) → `Reaper` находит зависший `uploaded` → `recovery_requeue (gen+1)` → `processed`.
- **F-12:** Зацикливание сбоев → срабатывает `max_attempts=3` (или `max_total_generations=10` / outbox `max_attempts=20`) → терминальный `failed` / `dead_lettered_at`, бесконечных повторов нет.

---

## 14. Граф зависимостей и внутренний порядок реализации (ОДНА мастер-задача)

```mermaid
flowchart LR
    S1["Stage 1: Migration 0011 + Role SQL + Contracts JSON + DatasetRegistry"] --> S2["Stage 2: OutboxProducer available_at + Upload TX3 + Dispatcher DLQ/Routing"]
    S1 --> S3["Stage 3: Internal Ingestion API + HMAC + Artifacts + Audit + Reaper"]
    S2 --> S4["Stage 4: Taskiq Worker (tabular_processing + httpx + XACK protocol)"]
    S3 --> S4
    S4 --> S5["Stage 5: Full Integration, Security & Failure-Injection Tests + Linux CI E2E"]
    S5 --> S6["Stage 6: Docs Sync, Quality Checks, Commit & Review Archive"]
```

**Контракт автономного выполнения для будущего Master Implementation Prompt (один промпт!):**
Будущий агент обязан выполнить **весь** объём `Stage 1 → Stage 6` **за один запуск**, без запроса отдельных промптов на каждый этап:
- После каждого внутреннего этапа запускать профильные тесты (`ruff`, `mypy`, `pytest`, `alembic`) и исправлять регрессии до перехода к следующему этапу.
- Сохранять полную обратную совместимость `TASK 1.x`–`2.3.2`.
- Обновлять документацию по факту реализации (`docs/50+`, `README.md`, `docs/13_CHANGELOG.md`).
- Останавливаться **только** при реальном архитектурном конфликте, необходимости деструктивного решения, отсутствии обязательных секретов/доступов или неустранимом сбое.
- **Никогда** не ослаблять проверки безопасности, лимиты или критерии приёмки ради зелёных тестов.

---

## 15. Измеримые критерии приёмки (Quality Gates — без mock-only проверок!)

| Категория тестов | Критерий приёмки |
|---|---|
| **Unit** | 100% зелёные для новых HMAC, state machine, config cross-validators, error allowlist, `XACK`-решений, temp quota |
| **Database migration** | Реальный PostgreSQL 18.7: `upgrade head → downgrade -1 → upgrade head` (включая реальные строки `uploaded`/`ready`/`failed` и `pending_delete`) |
| **PostgreSQL integration** | `FOR UPDATE`, `ingestion_lease_owner`, `dataset_ingestion_artifacts`, `ON DELETE SET NULL`, `ada_outbox_dispatcher` RBAC (не может менять `max_attempts`) |
| **Redis Streams integration** | Реальный Redis 8.12.2: `XREADGROUP`, `XAUTOCLAIM`, `XACK`-протокол, nonce replay `SET NX` |
| **Outbox duplicate delivery** | Атомарность TX3 (откат `DatasetVersion` при `DuplicateOutboxEventError`), дублирующий `claim` → `already_terminal`/`LEASE_BUSY` |
| **Lease fencing** | Все 6 `/attempts/{id}/*` возвращают `409 LEASE_LOST` на устаревший `lease_token` |
| **HMAC authentication** | Пройдены `S-01`–`S-07` включая ротацию `kid` и `hmac.compare_digest` |
| **Cross-workspace authorization** | Пройден `S-12` (404, нулевая утечка метаданных чужого workspace) |
| **Artifact integrity** | SHA-256 и размер проверяются на `GET /raw`, `PUT /parquet`, `POST /complete`; zero-copy сохраняет raw `sha256`/`file_size_bytes` |
| **Orphan cleanup** | `F-05`, `F-06`, `F-09` и zero-copy ref-check проходят на реальном `LocalFilesystemStorageBackend` |
| **Worker crash / restart** | `F-04`, `F-05`, `F-10` (реальный subprocess + `SIGKILL`/`SIGTERM`) |
| **Retry & dead-letter** | `F-12`, проверка `outbox_events.dead_lettered_at`, `ingestion_generation_count`, durable `next_attempt_at` + `XACK` |
| **E2E CSV ingestion** | Реальный стек (API + PG + Redis + Dispatcher + Worker + Storage) → `processed`, Parquet валиден, `raw` цел |
| **E2E Parquet ingestion** | Реальный стек → `processed`, zero-copy (`raw_storage_key == parquet_storage_key`), `audit_events` записан |
| **Linux CI verification** | Все обязательные job'ы GitHub Actions на `ubuntu-24.04` (вкл. `ci-required`, `ruff`, `mypy --strict`, AST-изоляция, E2E) = `success` |

---

## 16. Безопасность миграции и план отката (Rollback)

1. **Порядок раскатки (zero-downtime friendly):**
   1) Применить миграцию `0011` и обновить `01_create_outbox_dispatcher_role.sql` (аддитивно, старый код продолжает работать).
   2) Задеплоить `apps/api` (с отключённым флагом `INGESTION_DISPATCH_ENABLED` или сразу включённым для новых загрузок) + `outbox_dispatcher` (новый route).
   3) Задеплоить `workers/taskiq_worker` (с `INGESTION_*` и локальной `tabular_processing`).
   4) Включить/проверить `Reaper`.
2. **Откат:**
   - При откате воркера/API остановить `taskiq_worker` и `Reaper` — новые `dataset_versions` безопасно останутся в `uploaded` вместе с durable `outbox_events` и не потеряются.
   - `alembic downgrade 0010_upload_recovery_attempts` разрешён **только** при отсутствии строк `status='processed'` и неразрешённых `staging`/`pending_delete` в `dataset_ingestion_artifacts` (иначе `downgrade()` обязан завершиться явным отказом с инструкцией оператору, по аналогии с `0010`).

---

## 17. Требования к операционному runbook (поставляется в `TASK 2.4`)

В рамках финального этапа реализации `TASK 2.4` обновить/создать краткий runbook с:
1. SQL-запросом диагностики `outbox_events WHERE dead_lettered_at IS NOT NULL` (без `payload`).
2. SQL-запросом зависших `dataset_versions` (`status IN ('uploaded','validating','converting')`) и `dataset_ingestion_artifacts` (`status IN ('staging','pending_delete')`).
3. Процедурой безопасной ротации `INGESTION_HMAC_KEYS_JSON` (`add k2 → switch active_kid → drain TTL → remove k1`).
4. Процедурой ручного перезапуска dead-lettered события (увеличение `generation`, проверка `max_total_generations`, аудит действия).
5. Диагностикой `RAW_INTEGRITY_MISMATCH` и `COMPENSATION_DELETE_FAILED` / `delete_attempt_count`.
