# Архитектура асинхронного пайплайна инжестинга датасетов (TASK 2.4.0 — Final Baseline)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md` |
| **Задача** | `TASK 2.4.0 — Final Architecture Remediation` |
| **Тип задачи** | **DESIGN-ONLY** (код, миграции, зависимости, lockfile, Docker и CI НЕ изменялись) |
| **Статус** | **`APPROVED & IMPLEMENTED` (TASK 2.4)** |
| **Базовый коммит (`main`)** | `dc8e4c0335ab1d77de5d7b86d30dbb2485760094` |
| **Текущая голова миграций** | `0011_dataset_ingestion_pipeline` |
| **Связанные документы** | [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md), [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md), [50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md), [51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md](./51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md) |
| **Связанные ADR / требования** | `ADR-003` (`OD-003`), `ADR-005` (`OD-007`), `ADR-008`, `FR-011`–`FR-014`, `FR-083`, `FR-092`, `SEC-019` |
| **Открытые решения (не тронуты)** | `OD-006` (`OPEN`), `OD-008` (`OPEN` — XLSX), `OD-014` (`OPEN` — PostgreSQL RLS) |

> [!NOTE]
> Все шесть решений **`ING-DEC-01`–`ING-DEC-06`** явно утверждены Project Owner (**`APPROVED`**, 2027-01-02) и реализованы в рамках **`TASK 2.4`**. Открытые решения `OD-006`, `OD-008` и `OD-014` остаются **`OPEN`**.

---

## 1. Подтверждённое состояние baseline (`b6e1c47`)

| Категория | Компоненты и проверенные факты |
|---|---|
| **Уже реализовано** | `Dataset`/`DatasetVersion` ORM, `DatasetRepository`, `DatasetRegistryService` (`0007`); `DatasetUploadService` (`0008`–`0010`, TX3 с `create_version()` + `mark_completed()`); `StorageBackend` / `LocalFilesystemStorageBackend`; `OutboxEvent`, `OutboxEventEnvelope` (нет `available_at` / `next_attempt_at`), `OutboxProducer` (`producer.py:72` жёстко ставит `next_attempt_at = event.created_at`); `outbox_dispatcher` под ролью `ada_outbox_dispatcher` (`infra/postgres/01_create_outbox_dispatcher_role.sql`: колоночный `UPDATE` строго на 7 полей доставки); `ReliableRedisStreamBroker` (`taskiq_worker`, `XAUTOCLAIM` с пагинацией, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000`); `packages/tabular_processing/` (`pyarrow==27.0.0`); `modules/audit/` (`0006`, роль `ada_audit_writer`, `_FORBIDDEN_METADATA_KEY_FRAGMENTS` запрещает `"dataset"` и `"token"` в ключах `metadata`); `bootstrap/config.py` (подпись пользовательских JWT — `JWT_SIGNING_KEY`). |
| **Предлагается в единой реализации `TASK 2.4`** | Расширение `OutboxEventEnvelope`/`OutboxProducer` каноническим параметром `available_at`; публикация `dataset.ingestion.requested` (`v1.0`) из `UploadService` TX3; расширение `EVENT_TYPE_ROUTES` и DLQ-колонок `outbox_events` (`max_attempts`, `dead_lettered_at` + обновление `01_create_outbox_dispatcher_role.sql`); аддитивная миграция `0011` (`parquet_*`, `parser_*`, `ingestion_*`, `ingestion_completed_attempt_id`, `ingestion_completed_lease_token`, статус `'processed'`, таблица `dataset_ingestion_artifacts`); Internal Ingestion API (`/internal/v1/ingestion/*`) с унифицированным сервисным HMAC и отдельным ключом capability-токенов; **fail-closed** Redis replay protection; атомарный `Reaper` и протокол генераций; задача `datasets.ingest_version` в `taskiq_worker` с `tabular_processing`; события наблюдаемости, аудит и Linux CI E2E. |
| **Вне рамок `TASK 2.4`** | XLSX (`OD-008`), Data Profiling, Data Quality scoring, production `Analytics Worker` / DuckDB SQL (`SEC-028`), Frontend UI, LLM/AI, S3-адаптер, PostgreSQL RLS (`OD-014`), Python sandbox (`OD-006`). |

---

## 2. Целевая архитектура сквозного пайплайна

Сохраняется **модульный монолит** (`apps/api`) и существующее разделение процессов (`outbox_dispatcher`, `taskiq_worker`, будущий `analytics_worker`). Новые микросервисы не вводятся.

```mermaid
flowchart TD
    Client["Клиент (HTTP Multipart Upload)"] --> API["apps/api: Upload API (DatasetUploadService)"]

    subgraph PG["PostgreSQL 18.7 (единая система записи)"]
        DV[("dataset_versions (raw/parquet meta, lease, completed identity)")]
        ART[("dataset_ingestion_artifacts (staging / committed / pending_delete)")]
        IDEM[("upload_idempotency_keys")]
        OB[("outbox_events (next_attempt_at, max_attempts, dead_lettered_at)")]
        AUD[("audit_events (append-only hash chain)")]
    end

    API -->|"put_object(raw_key) до TX3"| Store[("StorageBackend (opaque UUID keys)")]
    API -->|"TX3 atomically (available_at=created_at)"| DV
    API -->|"TX3 atomically"| IDEM
    API -->|"TX3 atomically"| OB

    DISP["workers/outbox_dispatcher (ada_outbox_dispatcher)"] -->|"FOR UPDATE SKIP LOCKED"| OB
    DISP -->|"broker.kick() (JSON-only)"| Redis[("Redis 8.12.2 (Streams + fail-closed nonce store)")]
    Redis -->|"XREADGROUP / XAUTOCLAIM (crash recovery only)"| Worker["workers/taskiq_worker (datasets.ingest_version)"]

    subgraph WorkerIso["Изолированный воркер (0 PG creds, 0 FS mount, 0 cap-signing key)"]
        Worker --> Tab["packages/tabular_processing (pyarrow==27.0.0)"]
        Worker --> Tmp["Приватный bounded temp-файл (auto-cleanup)"]
    end

    Worker -->|"Service HMAC + fresh nonce (claim) / Capability Token (ops)"| InternalAPI["apps/api: Internal Ingestion API (/internal/v1/ingestion/*)"]
    InternalAPI -->|"SET NX EX 90 (fail-closed)"| Redis
    InternalAPI -->|"read raw / atomic put_object parquet"| Store
    InternalAPI -->|"fenced SQL TX (lock order)"| DV
    InternalAPI -->|"staging & delete lifecycle"| ART
    InternalAPI -->|"atomic retry (available_at)"| OB
    InternalAPI -->|"append-only"| AUD

    Reaper["apps/api: Ingestion Recovery & Orphan Reaper"] -->|"FOR UPDATE SKIP LOCKED"| DV
    Reaper --> ART
    Reaper -->|"recovery_requeue (available_at=now)"| OB
    Reaper -->|"ref-checked delete_object"| Store
```

---

## 3. Матрица ответственности компонентов

| Компонент | Владеет | Запрещено |
|---|---|---|
| **`apps/api` — Upload API (`DatasetUploadService`)** | Приём CSV/Parquet, валидация заголовков, запись raw-объекта, TX3 (`DatasetVersion` + `mark_completed` + `OutboxProducer.append_event(available_at=None)`). | Парсить CSV в HTTP-запросе; обращаться к Redis для запуска задачи; проглатывать `DuplicateOutboxEventError`. |
| **`apps/api` — `OutboxProducer`** | Вставка `OutboxEventEnvelope` (опциональный `available_at`, по умолчанию `created_at` → пишется в `outbox_events.next_attempt_at`) в caller-owned `AsyncSession`. | Вызывать `commit()`/`rollback()`; публиковать в Redis; вводить второй синоним параметра планирования. |
| **`apps/api` — Dataset Registry (`DatasetRegistryService`)** | `WorkspaceContext`-изоляция, `ALLOWED_VERSION_TRANSITIONS`, `FOR UPDATE`-блокировки, неизменяемость `raw_*` и терминальных версий. | Перезаписывать `file_size_bytes`/`sha256` сырого файла или сбрасывать `ingestion_completed_*`. |
| **`apps/api` — Internal Ingestion API** | Service HMAC-верификация + **fail-closed** Redis nonce check (`claim`), выпуск/проверка **отдельно подписанного** capability token, durable completion replay, стриминг `raw`/`parquet`, `dataset_ingestion_artifacts`, атомарный `fail` (`ingestion_next_attempt_at` + `OutboxEvent(available_at)`), `audit_events`. | Принимать пользовательские JWT; принимать `storage_key`/пути ФС из запроса; обходить Redis nonce check через PG fallback; держать открытую TX при стриминге. |
| **`apps/api` — Ingestion Reaper** | Атомарное обнаружение истёкших аренд и потерянных событий (`FOR UPDATE SKIP LOCKED`), перепостановка `recovery_requeue` (с учётом `ingestion_generation_count`), ref-checked очистка `pending_delete`. | Удалять объект, на который ссылается любой `raw_storage_key`/`parquet_storage_key`/active artifact; менять терминальные версии. |
| **`workers/outbox_dispatcher`** | `claim_batch` (`WHERE published_at IS NULL AND dead_lettered_at IS NULL AND next_attempt_at <= clock_timestamp()`), `renew_lease`, `mark_published`, `release_for_retry`, `dead_lettered_at`, allowlist `EVENT_TYPE_ROUTES`. | Обновлять `max_attempts`, читать `dataset_versions`/`StorageBackend`, динамически импортировать имена задач. |
| **Redis 8 (`ada:taskiq:stream` + nonce store)** | Транспорт `OutboxTransportEnvelope` v1, PEL crash recovery (`XAUTOCLAIM`), **fail-closed** хранилище nonce (`ada:internal_nonce:{kid}:{nonce}`). | Быть основным планировщиком бизнес-повторов или подменять PG state. |
| **`workers/taskiq_worker`** | Валидация `TransportEnvelopeV1`, генерация fresh nonce/timestamp/HMAC для каждого `claim`, локальные приватные temp-файлы с атомарным резервированием и динамическим ростом квоты через `QuotaEnforcedBinaryWriter` (`INGESTION_MAX_TEMP_BYTES` + `shutil.disk_usage`), отслеживаемый жизненный цикл фонового I/O (`BackgroundFileOperation`: файл и резерв удерживаются до фактического завершения потока), `tabular_processing`, heartbeat + self-fencing, строгий `XACK`-протокол. | Иметь `DATABASE_URL`, SQLAlchemy, `autonomous_data_analyst`, FS mount хранилища, `JWT_SIGNING_KEY`, `INGESTION_CAPABILITY_*` ключи. |
| **`packages/tabular_processing`** | Детерминированный парсинг/валидация CSV и Parquet через `BinaryIO`, `ProcessingLimits`, канонический `schema_json`, `ProcessingErrorCode`. | Зависеть от каких-либо сетевых/фреймворк/БД-библиотек (только `pyarrow==27.0.0`). |
| **`StorageBackend` (`apps/api`)** | Непрозрачные UUID-ключи, потоковый I/O, инкрементальный SHA-256, `os.link()`, межпроцессная очистка tmp. | Знать о таблицах БД, воркерах или ролях пользователей. |

---

## 4. Реестр решений `ING-DEC-01` – `ING-DEC-06` (**`APPROVED`**)

> Все решения явно утверждены Project Owner в `TASK 2.4` (см. также [15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md) §7).

| ID | Утверждённое решение | Статус | Ключевые инварианты и влияние |
|---|---|---|---|
| **ING-DEC-01** | Новый нетерминальный статус **`processed`** (`uploaded → validating → converting → processed`; будущая `TASK 2.5`: `processed → profiling → ready`) | **`APPROVED`** | `profile_json`/`quality_report_json`/`quality_score` строго `NULL`. Затрагивает `ck_dataset_versions_status_allowlist`, `enums.py`, `repository.py:331`, `service.py:293`. `set_current_version()` сохраняет требование `READY`. Синхронизированы `FR-014`/`AC-FR-014`. |
| **ING-DEC-02** | **Option A:** Scoped Internal Ingestion API (`/internal/v1/ingestion/*`) | **`APPROVED`** | 0 PG creds, 0 SQLAlchemy, 0 FS mount, 0 `JWT_SIGNING_KEY`, 0 `INGESTION_CAPABILITY_*` в `taskiq_worker`. |
| **ING-DEC-03** | **Zero-copy** для загруженного `.parquet` (`parquet_storage_key = raw_storage_key`) | **`APPROVED`** | Raw `sha256`/`file_size_bytes` неизменны; ref-check по `raw_storage_key`, `parquet_storage_key` и `dataset_ingestion_artifacts` перед `delete_object()`. При `failed` raw сохраняется. |
| **ING-DEC-04** | Аддитивные `max_attempts` и `dead_lettered_at` в `outbox_events` | **`APPROVED`** | Обновлён `01_create_outbox_dispatcher_role.sql`: добавлен `dead_lettered_at` в `GRANT UPDATE`, **запрещён** `UPDATE` на `max_attempts`. Частичные индексы с `AND dead_lettered_at IS NULL`. Потолок `ingestion_generation_count` в `dataset_versions`. |
| **ING-DEC-05** | Разделённые **HMAC-SHA256** домены: service auth (`INGESTION_HMAC_*`) + capability tokens (`INGESTION_CAPABILITY_*`, API-only) + **fail-closed** Redis replay protection | **`APPROVED`** | Строгая сетевая изоляция `/internal/v1/ingestion/*` обязательна; подробная спецификация — в [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md) (раздел 4). |
| **ING-DEC-06** | `INGESTION_MAX_ATTEMPTS=3`, `INGESTION_MAX_TOTAL_GENERATIONS=10`, `INGESTION_PROCESSING_TIMEOUT_SECONDS=180`, `INGESTION_LEASE_TTL_SECONDS=60`, `INGESTION_HEARTBEAT_INTERVAL_SECONDS=15`, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000` | **`APPROVED`** | Математически проверено: `15 <= 60/4`, `60 > 15 + 10`, `180 + 15 + 10 = 205 < 300` (запас `95s`), `12` продлений за задачу. |

### Владение унифицированной конфигурацией (канонические имена)

| Процесс | Переменные окружения |
|---|---|
| **`apps/api`** | `INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_KEYRING_JSON`, `INGESTION_CAPABILITY_ACTIVE_KEY_ID`, `INGESTION_CAPABILITY_KEYRING_JSON`, `INGESTION_MAX_ATTEMPTS`, `INGESTION_MAX_TOTAL_GENERATIONS`, `INGESTION_LEASE_TTL_SECONDS`, `INGESTION_BACKOFF_*`, `INGESTION_REAPER_*` |
| **`workers/outbox_dispatcher`** | Существующие `OUTBOX_*` (читает `max_attempts` из БД; **не** получает HMAC-ключи) |
| **`workers/taskiq_worker`** | `INGESTION_API_BASE_URL`, `INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_ACTIVE_KEY`, `INGESTION_PROCESSING_TIMEOUT_SECONDS`, `INGESTION_HEARTBEAT_INTERVAL_SECONDS`, `INGESTION_LEASE_TTL_SECONDS`, `INGESTION_SHUTDOWN_GRACE_SECONDS`, `INGESTION_TEMP_DIR`, `INGESTION_MAX_TEMP_BYTES`, существующий `REDIS_PENDING_IDLE_TIMEOUT_MS` |

---

## 5. Предлагаемые изменения требований (требуют утверждения Project Owner)

Базовые файлы `docs/02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md` и `docs/07_ACCEPTANCE_CRITERIA.md` **не изменялись**. Ниже — точные предложения, которые будут применены только после явного одобрения `ING-DEC-01`:

| ID | Текущая формулировка (baseline) | Предлагаемое изменение | Причина и влияние | Требует апрува Owner? |
|---|---|---|---|---|
| **`FR-014`** (`docs/02:112`) | `...с фиксацией статусов (Uploaded → Validating → Converting → Profiling → Ready / Failed).` | `...с фиксацией статусов (Uploaded → Validating → Converting → Processed → Profiling → Ready / Failed).` (при этом `Processed` означает завершение парсинга/конвертации без profiling) | Исключает фиктивный profiling и зависший статус `Profiling` в `TASK 2.4` (`ING-DEC-01`). | **ДА** |
| **`AC-FR-014`** (`docs/07:38`) | `...Then статус проходит Validating → Converting → Profiling → Ready, и создается нормализованный Parquet...` | `...Then статус проходит Validating → Converting → Processed (после реализации Profiling: → Profiling → Ready), и создается нормализованный Parquet...` | Синхронизация критерия приёмки с `FR-014` и поэтапной поставкой M1. | **ДА** |
| **`FR-092` / `AC-FR-092`** (`docs/02:327`, `docs/07:168`) | `...помещение окончательно упавших задач в dead-letter/таблицу failed_jobs...` | Без изменения смысла: зафиксировать, что для Outbox-уровня dead-letter реализуется колонками `dead_lettered_at`/`max_attempts` в `outbox_events` (`ING-DEC-04`), а для ingestion-уровня — терминальным `dataset_versions.status='failed'` + `error_code`. | Уточнение реализации существующего требования; текст `FR-092` менять не требуется. | Подтверждается в рамках `ING-DEC-04` |

---

## 6. Нормативные ссылки

- Контракты событий, **3 разделённых домена HMAC**, **fail-closed** replay protection, **idempotent `POST /complete`**, канонический `available_at` и спецификация 7 эндпоинтов: [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md).
- Единый 3-уровневый протокол retry/`XACK`, **атомарный протокол `POST /fail` + `Reaper` + `BACKOFF_ACTIVE` + `generation`**, `dataset_ingestion_artifacts`, 10 сценариев отказа и порядок блокировок: [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md).
- Единый чертёж реализации `TASK 2.4` (единый Master Implementation Prompt, матрицы тестов и критерии приёмки): [50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md).
