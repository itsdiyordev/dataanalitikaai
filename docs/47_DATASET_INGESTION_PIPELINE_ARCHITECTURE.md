# Архитектура асинхронного пайплайна инжестинга датасетов (TASK 2.4.0 — Remediated)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md` |
| **Задача** | `TASK 2.4.0 — Architecture Remediation & Unified Implementation Blueprint` |
| **Тип задачи** | **DESIGN-ONLY** (код, миграции, зависимости, lockfile, Docker и CI НЕ изменялись) |
| **Статус** | `REMEDIATED DESIGN — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `bf1c9838ef6e0065d527454053bc440511f293a6` (после `3c52e36`) |
| **Текущая голова миграций** | `0010_upload_recovery_attempts` |
| **Связанные документы** | [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md), [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md), [50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md) |
| **Связанные ADR / требования** | `ADR-003` (`OD-003`), `ADR-005` (`OD-007`), `ADR-008`, `FR-011`–`FR-014`, `FR-083`, `FR-092`, `SEC-019` |
| **Открытые решения (не тронуты)** | `OD-006` (`OPEN`), `OD-008` (`OPEN` — XLSX), `OD-014` (`OPEN` — PostgreSQL RLS) |

> [!IMPORTANT]
> Данный документ остаётся **проектным дизайном** (`DESIGN-ONLY`). Ни одно решение `ING-DEC-01`–`ING-DEC-06` не помечается как `APPROVED` до явного подтверждения владельцем проекта. Реализация `TASK 2.4` консолидирована в единый чертёж [50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md) и ещё **не начата**.

---

## 1. Разграничение: существующее vs предлагаемое vs ограничения

| Категория | Компоненты и факты (подтверждены чтением исходников на `bf1c983`) |
|---|---|
| **Уже реализовано в коде** | `Dataset`/`DatasetVersion` ORM, `DatasetRepository`, `DatasetRegistryService` (`apps/api/src/autonomous_data_analyst/modules/datasets/`, миграция `0007`); `DatasetUploadService` с durable attempts, lease heartbeat, `pending_object_key`, компенсационным удалением и `create_datasets_router()` с только двумя upload-эндпоинтами (`0008`–`0010`); `StorageBackend` и `LocalFilesystemStorageBackend`; `OutboxEvent`, `OutboxEventEnvelope`, `OutboxProducer` (`0001`); `outbox_dispatcher` с ролью `ada_outbox_dispatcher` (`infra/postgres/01_create_outbox_dispatcher_role.sql` — колоночный `UPDATE` строго на 7 полей доставки!), `FOR UPDATE SKIP LOCKED`, fencing, `renew_lease`, `TaskiqRedisPublisher` (`AsyncRetry(0)`), `EVENT_TYPE_ROUTES`; `ReliableRedisStreamBroker` (`workers/taskiq_worker/`, `XAUTOCLAIM` с пагинацией, `consumer_id="0"`); библиотека `packages/tabular_processing/` (`pyarrow==27.0.0`); `modules/audit/` (`0006`, роль `ada_audit_writer`); настройки `apps/api/src/autonomous_data_analyst/bootstrap/config.py` (переменная подписи пользовательских JWT — `JWT_SIGNING_KEY`, не `JWT_SECRET_KEY`). |
| **Предлагается в единой реализации `TASK 2.4`** | Вставка `dataset.ingestion.requested` (`v1.0`) в `UploadService` TX3; расширение `EVENT_TYPE_ROUTES` и DLQ-полей `outbox_events` (`max_attempts`, `dead_lettered_at` + обновление `01_create_outbox_dispatcher_role.sql`); аддитивная миграция `0011` (`parquet_file_size_bytes`, `parquet_sha256`, lease/attempt/timing/parser колонки, статус `'processed'`, таблица `dataset_ingestion_artifacts`); Internal Ingestion Control & Artifact API (`/internal/v1/ingestion/*`) с HMAC-SHA256 capability-токенами; задача `datasets.ingest_version` в `workers/taskiq_worker` с локальной зависимостью на `packages/tabular_processing`; единый PG-driven протокол повторов и `reaper` очистки orphan-артефактов; события наблюдаемости и аудит; Linux CI E2E. |
| **Вне рамок `TASK 2.4`** | XLSX (`OD-008` `OPEN`), Data Profiling (`profile_json`), Data Quality (`quality_report_json`, `quality_score`), production `Analytics Worker` / DuckDB SQL (`SEC-028`), Frontend UI, LLM/AI, S3-адаптер, PostgreSQL RLS (`OD-014` `OPEN`), Python sandbox (`OD-006` `OPEN`). |
| **Подтверждённые ограничения baseline** | 1) Одна пара `file_size_bytes`/`sha256` в `dataset_versions` занята сырым файлом. 2) `ALLOWED_VERSION_TRANSITIONS` (`0007`, `enums.py`, `repository.py:331`) не содержит `processed`. 3) `taskiq_worker` полностью изолирован от PG, `StorageBackend` и `tabular_processing`. 4) В `outbox_events` нет `max_attempts`/`dead_lettered_at`. 5) В `01_create_outbox_dispatcher_role.sql` у `ada_outbox_dispatcher` нет права `UPDATE` на будущие колонки. 6) В `audit/schemas.py` нет `AuditAction` для датасетов, а `_FORBIDDEN_METADATA_KEY_FRAGMENTS` запрещает подстроки `"dataset"` и `"token"` в ключах `metadata`. |

---

## 2. Целевая архитектура сквозного пайплайна

Сохраняется **модульный монолит** (`apps/api`) и существующее разделение процессов (`outbox_dispatcher`, `taskiq_worker`, будущий `analytics_worker`). Новые микросервисы **не** вводятся.

```mermaid
flowchart TD
    Client["Клиент (HTTP Multipart Upload)"] --> API["apps/api: Upload API (DatasetUploadService)"]

    subgraph PG["PostgreSQL 18.7 (единая система записи)"]
        DV[("dataset_versions (status, raw/parquet meta, lease)")]
        ART[("dataset_ingestion_artifacts (staging / committed / pending_delete)")]
        IDEM[("upload_idempotency_keys")]
        OB[("outbox_events (max_attempts, dead_lettered_at)")]
        AUD[("audit_events (append-only hash chain)")]
    end

    API -->|"put_object(raw_key) до TX3"| Store[("StorageBackend (opaque UUID keys)")]
    API -->|"TX3 atomically"| DV
    API -->|"TX3 atomically"| IDEM
    API -->|"TX3 atomically"| OB

    DISP["workers/outbox_dispatcher (роль ada_outbox_dispatcher)"] -->|"FOR UPDATE SKIP LOCKED"| OB
    DISP -->|"broker.kick() (JSON-only)"| Redis[("Redis 8.12.2 Streams (ada:taskiq:stream)")]
    Redis -->|"XREADGROUP / XAUTOCLAIM (crash recovery only)"| Worker["workers/taskiq_worker (datasets.ingest_version)"]

    subgraph WorkerIso["Изолированный воркер (0 PG creds, 0 FS mount, 0 JWT_SIGNING_KEY)"]
        Worker --> Tab["packages/tabular_processing (pyarrow==27.0.0)"]
        Worker --> Tmp["Локальный bounded temp-файл (auto-cleanup)"]
    end

    Worker -->|"HMAC Service Key (claim) / Capability Token (ops)"| InternalAPI["apps/api: Internal Ingestion API (/internal/v1/ingestion/*)"]
    InternalAPI -->|"read raw / atomic put_object parquet"| Store
    InternalAPI -->|"fenced SQL TX"| DV
    InternalAPI -->|"staging & delete lifecycle"| ART
    InternalAPI -->|"retry / requeue TX"| OB
    InternalAPI -->|"append-only"| AUD

    Reaper["apps/api: Ingestion Recovery & Orphan Reaper"] -->|"expired leases, stuck uploaded, pending_delete"| DV
    Reaper --> ART
    Reaper --> OB
    Reaper -->|"safe ref-checked delete_object"| Store
```

---

## 3. Матрица ответственности компонентов

| Компонент | Владеет | Запрещено |
|---|---|---|
| **`apps/api` — Upload API (`DatasetUploadService`)** | Приём CSV/Parquet, валидация заголовков, запись raw-объекта, TX3 (`DatasetVersion` + `mark_completed` + `OutboxProducer.append_event`). | Парсить CSV в HTTP-запросе; обращаться к Redis для запуска задачи; проглатывать `DuplicateOutboxEventError`. |
| **`apps/api` — `OutboxProducer`** | Вставка `OutboxEventEnvelope` в caller-owned `AsyncSession` с `ON CONFLICT DO NOTHING` и исключением при дубликате. | Вызывать `commit()`/`rollback()`; публиковать в Redis; класть байты/пути/секреты в `payload`. |
| **`apps/api` — Dataset Registry (`DatasetRegistryService`)** | `WorkspaceContext`-изоляция, `ALLOWED_VERSION_TRANSITIONS`, `FOR UPDATE`-блокировки, неизменяемость `raw_*` и терминальных версий. | Принимать произвольные `error_code` или перезаписывать `file_size_bytes`/`sha256` сырого файла. |
| **`apps/api` — Internal Ingestion API** | HMAC service auth на `claim`, выпуск/проверка `capability_token`, стриминг `raw`/`parquet`, фиксация `dataset_ingestion_artifacts`, fenced-переходы, запись retry-`OutboxEvent` в одной TX с `fail`, запись `audit_events`. | Принимать пользовательские JWT; принимать ключи хранения/пути ФС из запроса; держать открытую TX во время стриминга. |
| **`apps/api` — Ingestion Reaper** | Обнаружение истёкших `ingestion_lease_expires_at`, перепостановка зависших `uploaded` (при потере Redis AOF), безопасное удаление `pending_delete` после проверки всех ссылок. | Удалять объект, на который ссылается любой `raw_storage_key` или `parquet_storage_key`; удалять при ошибке DB/Storage. |
| **`workers/outbox_dispatcher`** | `claim_batch` / `renew_lease` / `mark_published` / `release_for_retry` / dead-letter под ролью `ada_outbox_dispatcher`, статический allowlist `EVENT_TYPE_ROUTES`. | Обновлять `max_attempts`, читать `dataset_versions`/`StorageBackend`, динамически импортировать имена задач. |
| **Redis 8 Streams (`ada:taskiq:stream`)** | Транспорт `OutboxTransportEnvelope` v1 и PEL crash recovery (`XAUTOCLAIM`). | Быть основным планировщиком бизнес-повторов или хранить состояние задач/данные пользователей. |
| **`workers/taskiq_worker`** | Валидация `TransportEnvelopeV1`, вызов Internal API, локальный bounded temp-файл, запуск `tabular_processing`, heartbeat с self-fencing, отправка `parquet`/`complete`/`fail`, точное соблюдение правил `XACK`. | Иметь `DATABASE_URL`, SQLAlchemy, `autonomous_data_analyst`, FS mount хранилища, `JWT_SIGNING_KEY`, LLM-ключи. |
| **`packages/tabular_processing`** | Детерминированный парсинг/валидация CSV и Parquet через `BinaryIO`, `ProcessingLimits`, канонический `schema_json`, `ProcessingErrorCode`. | Зависеть от каких-либо сетевых/фреймворк/БД-библиотек (только `pyarrow==27.0.0`). |
| **`StorageBackend` (`apps/api`)** | Непрозрачные UUID-ключи, потоковый I/O, инкрементальный SHA-256, `os.link()`, межпроцессная очистка tmp. | Знать о таблицах БД, воркерах или ролях пользователей. |

---

## 4. Финальный рекомендованный реестр решений `ING-DEC-01` – `ING-DEC-06`

> [!NOTE]
> Все шесть решений имеют статус **`RECOMMENDED (PROPOSED)`** — ожидают явного утверждения Project Owner.

### `ING-DEC-01` — Жизненный цикл датасета (`processed`)
- **Рекомендуемое решение:** ввести промежуточный нетерминальный статус **`processed`**.
- **Целевой жизненный цикл:**
  - В `TASK 2.4`: `uploaded → validating → converting → processed` (и из любого нетерминального состояния `→ failed`).
  - В будущей `TASK 2.5` (Profiling): `processed → profiling → ready` (и `profiling → failed`).
  - Терминальные состояния в `TASK 2.4`: только `failed` (и исторически `ready`, если версия уже переведена будущим Profiler).
- **Точный смысл `processed`:** файл прошёл потоковую валидацию/конвертацию `tabular_processing`, нормализованный Parquet существует и подтверждён контрольной суммой, точные `row_count`, `col_count`, `schema_json`, `parser_name`, `parser_version`, `schema_contract_version` зафиксированы, а `profile_json`, `quality_report_json` и `quality_score` остаются строго **`NULL`** (никакого фиктивного профилирования).
- **Доступность для будущих SQL-запросов:** датасет в статусе `processed` **технически готов** к read-only инспекции схемы и будущим DuckDB-запросам (`SEC-028`), но UI обязан явно показывать `profiling_status = not_run` (вычисляется по `profile_json IS NULL`), а не выдавать его за «полностью спрофилированный `ready`». `set_current_version()` в `TASK 2.4` сохраняет существующее правило `READY` (не ослабляется молча) — при необходимости автопродвижения для M1 без profiling это должно быть отдельным явным решением Phase 2.
- **Проверенные точки изменения в коде:**
  1. PG CHECK `ck_dataset_versions_status_allowlist` в `0007_create_dataset_registry.py` → расширить в аддитивной миграции `0011` (`'uploaded', 'validating', 'converting', 'processed', 'profiling', 'ready', 'failed'`).
  2. `DatasetVersionStatus` и `ALLOWED_VERSION_TRANSITIONS` (`apps/api/.../modules/datasets/enums.py`).
  3. `DatasetRepository.update_version_processing_state()` (`repository.py:331`) — терминальные `READY` и `FAILED` остаются неизменяемыми; `processed` допускает переход только в `profiling` или `failed` (и **не** допускает перезапись `parquet_storage_key`, `parquet_sha256`, `parquet_file_size_bytes`, `row_count`, `col_count`, `schema_json`, `raw_*`!).
  4. `DatasetRegistryService.transition_version_status()` (`service.py:293`) — при переходе в `processed` проверять наличие `parquet_storage_key`, `parquet_sha256`, `parquet_file_size_bytes`, `row_count`, `col_count`, `schema_json`, `parser_name`, `parser_version`, `schema_contract_version`.
  5. Обратная совместимость: существующие строки `'uploaded'`, `'ready'`, `'failed'` не меняются; старые тесты `TASK 2.1`–`2.2` обновляются только там, где проверялся прямой переход `converting → profiling` (теперь `converting → processed → profiling → ready` — согласовать `docs/02` `FR-014` и `docs/07` `AC-FR-014` после апрува Owner).
- **Последствия:** нулевые заглушки; честное отображение готовности системы; минимальная аддитивная миграция CHECK.

### `ING-DEC-02` — Доступ изолированного воркера (Option A)
- **Рекомендуемое решение:** **Option A — Scoped Internal Ingestion Control & Artifact API** в `apps/api` (`/internal/v1/ingestion/*`).
- **Жёсткие запреты для `workers/taskiq_worker`:**
  - NO PostgreSQL credentials (`DATABASE_URL`, `OUTBOX_DATABASE_URL`).
  - NO `sqlalchemy`, `psycopg`, `fastapi`, `autonomous_data_analyst`.
  - NO прямой mount директории `StorageBackend` (`STORAGE_LOCAL_ROOT`).
  - NO `JWT_SIGNING_KEY` и `AUTH_RATE_LIMIT_HMAC_KEY`.
  - NO неограниченный доступ к ФС (только изолированный приватный `tmp`-каталог с квотой и очисткой в `finally`).
- **Последствия:** прозрачная миграция на `S3StorageBackend` (в будущем API сможет возвращать presigned URL без смены контракта воркера); двойной потоковый проход байтов через HTTP компенсируется стримингом и лимитом конкурентности.

### `ING-DEC-03` — Zero-copy для загруженного Parquet
- **Рекомендуемое решение:** **zero-copy** — для успешно провалидированного загруженного `.parquet` допустимо `parquet_storage_key = raw_storage_key`, `parquet_sha256 = sha256`, `parquet_file_size_bytes = file_size_bytes` (`converted_to_parquet = false`).
- **Обязательные требования:**
  1. Исходные колонки `file_size_bytes` и `sha256` (сырой файл) **никогда** не перезаписываются.
  2. `dataset_versions` имеет раздельные уникальные частичные индексы `uq_dataset_versions_raw_storage_key` и `uq_dataset_versions_parquet_storage_key` (`0007_create_dataset_registry.py`), поэтому совпадение значения между двумя разными колонками одной строки допустимо на уровне PostgreSQL.
  3. **Запрещено** удалять любой объект `K`, если существует хотя бы одна строка `dataset_versions` с `raw_storage_key = K` ИЛИ `parquet_storage_key = K`, ИЛИ активная (`status = 'staging'`) запись в `dataset_ingestion_artifacts` с `storage_key = K`.
  4. При неудачном инжестинге `.parquet` (`status = 'failed'`): raw-объект **сохраняется** (неразрушающий принцип `ADR-008`), `parquet_storage_key` остаётся `NULL`.
  5. При удалении датасета: `raw_storage_key`, `parquet_storage_key` (дедуплицированные как `set`!) и все строки `dataset_ingestion_artifacts` переводятся в `pending_delete` до удаления записи либо сохраняются с `dataset_version_id = NULL` (`ON DELETE SET NULL`), затем reaper безопасно удаляет каждый уникальный ключ **один раз**.
  6. Обязательные тесты на одинаковый `raw_storage_key == parquet_storage_key` (в т. ч. попытка очистки и удаление датасета).

### `ING-DEC-04` — Outbox Dead-Letter (аддитивные колонки в `outbox_events`)
- **Рекомендуемое решение:** аддитивные колонки `max_attempts INTEGER NOT NULL DEFAULT 20` и `dead_lettered_at TIMESTAMPTZ NULL` в `public.outbox_events`.
- **Критическое требование совместимости с ролью `ada_outbox_dispatcher` (`infra/postgres/01_create_outbox_dispatcher_role.sql`):**
  - В скрипте роли сейчас колоночный `GRANT UPDATE` выдан строго на 7 колонок (`attempt_count`, `next_attempt_at`, `published_at`, `lease_owner`, `lease_expires_at`, `last_error_code`, `last_error_at`).
  - Необходимо добавить **`dead_lettered_at`** в `GRANT UPDATE (...)` для `ada_outbox_dispatcher`, а **`max_attempts` оставить БЕЗ права `UPDATE`** (диспетчер не может сам себе повышать лимит попыток!).
  - Обновить частичные индексы `ix_outbox_events_pending_dispatch` и `ix_outbox_events_lease_recovery`, добавив `AND dead_lettered_at IS NULL`, и добавить индекс `ix_outbox_events_dead_lettered` (`WHERE dead_lettered_at IS NOT NULL`).
- **Семантика `attempt_count`:** инкрементируется на `+1` атомарно внутри `claim_batch()` (существующее поведение `repository.py:67`), то есть каждая попытка публикации (включая прерванные падением) расходует 1 попытку.
- **Какие ошибки расходуют попытки:**
  - *Транзиентные* (`PUBLISH_CONNECTION_ERROR`, `PUBLISH_TIMEOUT`, `PUBLISH_BROKER_ERROR`, `PUBLISH_AMBIGUOUS_OUTCOME`, `UNKNOWN_DISPATCH_ERROR`, падение lease): расходуют 1 попытку; при `attempt_count >= max_attempts` вместо `release_for_retry` выставляется `dead_lettered_at = clock_timestamp()` + `last_error_code`.
  - *Постоянно невалидные* (`UNSUPPORTED_EVENT_TYPE`, `PUBLISH_VALIDATION_ERROR`, `PUBLISH_SERIALIZATION_ERROR`): **немедленный dead-letter** на первой же попытке (повтор бессмыслен без деплоя исправления).
- **Обнаружение операторами:** SQL-запрос / будущий ops-метод по `ix_outbox_events_dead_lettered` (выводит только `id`, `event_type`, `aggregate_id`, `attempt_count`, `last_error_code`, `last_error_at`, `dead_lettered_at`, `correlation_id` — **без** `payload` по умолчанию!).
- **Авторизация и защита от бесконечных циклов генерации при восстановлении:**
  - Ручная перепостановка dead-lettered события допускается только привилегированным оператором/администратором (не диспетчером и не обычным пользователем) и создаёт **новое** событие с `generation + 1` и новым `idempotency_key` (старая dead-letter строка сохраняется для аудита).
  - На `dataset_versions` вводится потолок **`ingestion_generation_count`** (например, `<= 10` автоматических `recovery_requeue` / retry-генераций). При достижении потолка версия переходит в терминальный `failed` (`GENERATION_LIMIT_EXCEEDED`), что **математически исключает** бесконечные циклы генераций между `Reaper`, `Outbox` и `Worker`.

### `ING-DEC-05` — Аутентификация Internal API (HMAC-SHA256 capability tokens)
- **Рекомендуемое решение:** двухуровневая HMAC-SHA256 схема (service key + per-attempt capability token) **в дополнение к** сетевой изоляции. Подробная спецификация формата токена, claim'ов, `kid`, ротации, replay-защиты и ingress-ограничений приведена в [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md) (раздел 5).
- **Жёсткое правило:** подписанный токен **не** заменяет сетевые ограничения доступа — `/internal/v1/ingestion/*` обязан быть недоступен из публичного reverse-proxy/ingress.

### `ING-DEC-06` — Начальные операционные лимиты и их математическая проверка
- **Рекомендуемый baseline:**
  - `INGESTION_MAX_ATTEMPTS = 3` (попыток выполнения воркером на одну версию).
  - `INGESTION_PROCESSING_TIMEOUT_SECONDS = 180` (макс. wall-clock время одной попытки в воркере).
  - `INGESTION_LEASE_TTL_SECONDS = 60` (срок аренды в PG по `clock_timestamp()`).
  - `INGESTION_HEARTBEAT_INTERVAL_SECONDS = 15` (интервал продления lease из воркера).
  - `REDIS_PENDING_IDLE_TIMEOUT_MS = 300_000` (300 сек — существующий дефолт `worker/settings.py:72`).
- **Математическая валидация (обязательные инварианты валидаторов Pydantic):**
  1. `heartbeat_interval (15s) <= lease_ttl (60s) / 4` → до **3 пропусков подряд** (45 сек) до истечения аренды.
  2. `lease_ttl (60s) > db_statement_timeout (15s) + HTTP_timeout (10s)` → минимум `35s` запаса при медленном DB-ответе.
  3. `processing_timeout (180s) + shutdown_grace (15s) + fail_http_timeout (10s) = 205s < REDIS_PENDING_IDLE_TIMEOUT (300s)` → **`95s` чистого запаса** до срабатывания `XAUTOCLAIM` (исключает преждевременный перехват живой задачи!).
  4. Число продлений heartbeat за 180-секундную задачу: `180 / 15 = 12` продлений (пока воркер жив, lease никогда не истекает).
  5. `outbox_max_attempts (20)` с backoff `5s..900s` покрывает многочасовой простой Redis, но гарантированно останавливается (в отличие от бесконечного цикла).
  6. `max_total_generations (10)` строго `>= max_attempts (3) + запас на crash recovery (7)`.
- **Владение конфигурацией:** `apps/api` (`INGESTION_INTERNAL_*`, `INGESTION_MAX_ATTEMPTS`, `INGESTION_LEASE_TTL_SECONDS`, `INGESTION_MAX_TOTAL_GENERATIONS`, `INGESTION_BACKOFF_*`), `workers/outbox_dispatcher` (существующие `OUTBOX_*` + чтение `max_attempts` из строки БД), `workers/taskiq_worker` (`INGESTION_API_BASE_URL`, `INGESTION_SERVICE_KEY`, `INGESTION_SERVICE_KEY_ID`, `INGESTION_PROCESSING_TIMEOUT_SECONDS`, `INGESTION_HEARTBEAT_INTERVAL_SECONDS`, `INGESTION_SHUTDOWN_GRACE_SECONDS`, `INGESTION_TEMP_DIR`, `INGESTION_MAX_TEMP_BYTES`, существующий `REDIS_PENDING_IDLE_TIMEOUT_MS`).

---

## 5. Ключевые находки кода, учтённые в ремедиации

1. `infra/postgres/01_create_outbox_dispatcher_role.sql` ограничивает `UPDATE` 7 колонками — учтено в `ING-DEC-04` (`dead_lettered_at` в `GRANT UPDATE`, `max_attempts` без `UPDATE`).
2. `bootstrap/config.py` использует `JWT_SIGNING_KEY` (исправлено вместо неточного `JWT_SECRET_KEY`).
3. `apps/api/src/autonomous_data_analyst/modules/datasets/repository.py:331` жёстко проверяет `ALLOWED_VERSION_TRANSITIONS` и неизменяемость `READY`/`FAILED` — расширение на `'processed'` и защита immutable-полей явно описаны.
4. `packages/contracts/schemas/` требует синхронного обновления проверки в `.github/workflows/ci.yml` (`compose-validate`), когда добавятся новые JSON Schema.
5. `workers/taskiq_worker/pyproject.toml` потребует локальной зависимости на `packages/tabular_processing` (`pyarrow==27.0.0`) и `httpx`; `ci.yml` должен проверять, что `taskiq-worker` остаётся без `sqlalchemy`/`psycopg`/`fastapi`/`autonomous-data-analyst-api`.

---

## 6. Прочие документы

- Полный контракт событий, **HMAC capability tokens**, и **7 эндпоинтов Internal API**: [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md).
- Единый 3-уровневый протокол retry/ACK, таблица решений, единственная выбранная стратегия orphan-артефактов (`dataset_ingestion_artifacts`), 10 сценариев отказа и карта транзакций: [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md).
- **Единый план реализации (`TASK 2.4.1`–`2.4.6` как ОДНА задача):** [50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md).
