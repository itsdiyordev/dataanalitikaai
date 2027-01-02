# Единый чертёж реализации пайплайна инжестинга датасетов (`TASK 2.4`)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md` |
| **Задача** | `TASK 2.4.0 — Final Architecture Remediation` |
| **Тип документа** | **DESIGN-ONLY MASTER BLUEPRINT** (код, миграции, зависимости, lockfile, Docker и CI НЕ изменялись) |
| **Статус** | **`APPROVED & IMPLEMENTED` (TASK 2.4)** |
| **Базовый коммит (`main`)** | `dc8e4c0335ab1d77de5d7b86d30dbb2485760094` (миграция `0011_dataset_ingestion_pipeline`) |
| **Нормативные детали** | [47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md](./47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md), [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md), [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) |
| **Режим будущей реализации** | **ОДНА мастер-задача (`TASK 2.4`)** под один Master Implementation Prompt |

> [!NOTE]
> Все шесть решений **`ING-DEC-01`–`ING-DEC-06`** явно утверждены Project Owner (**`APPROVED`**, 2027-01-02) и реализованы в рамках **`TASK 2.4`**. Решения `OD-006`, `OD-008` (XLSX) и `OD-014` (RLS) остаются **`OPEN`**. Операционный runbook: [51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md](./51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md).

---

## 1. Финальная архитектура и ответственность

- Модульный монолит (`apps/api`) + изолированные процессы (`outbox_dispatcher`, `taskiq_worker`, будущий `analytics_worker`); новых микросервисов нет.
- `UploadService` TX3 атомарно создаёт `dataset_versions(status='uploaded')`, закрывает `upload_idempotency_keys` и вызывает `OutboxProducer.append_event(available_at=None)` (`dataset.ingestion.requested` v1.0, `generation=1`).
- `outbox_dispatcher` (`ada_outbox_dispatcher`) публикует события по allowlist `EVENT_TYPE_ROUTES`, уважая `next_attempt_at`, `max_attempts`, `dead_lettered_at`.
- `taskiq_worker` (0 PG creds, 0 SQLAlchemy, 0 FS mount, 0 `JWT_SIGNING_KEY`, 0 `INGESTION_CAPABILITY_*`) выполняет `datasets.ingest_version` с локальной зависимостью `packages/tabular_processing` (`pyarrow==27.0.0`).
- `/internal/v1/ingestion/*` — единственный шлюз воркера к PG, `StorageBackend`, `dataset_ingestion_artifacts`, `OutboxProducer` и `AuditService`.
- `Reaper` (`apps/api`) атомарно восстанавливает истёкшие аренды/потерянные события и удаляет `pending_delete` артефакты с ref-check.

---

## 2. Реестр решений `ING-DEC-01` – `ING-DEC-06` (**`APPROVED`**)

| ID | Решение | Статус | Ключевое требование |
|---|---|---|---|
| **ING-DEC-01** | Ввести статус **`processed`** (`uploaded → validating → converting → processed`; будущая `TASK 2.5`: `processed → profiling → ready`) | **`APPROVED`** | `profile_json`/`quality_report_json`/`quality_score` строго `NULL`; `FR-014`/`AC-FR-014` синхронизированы. |
| **ING-DEC-02** | **Option A:** Scoped Internal Ingestion API | **`APPROVED`** | Полная изоляция `taskiq_worker`. |
| **ING-DEC-03** | **Zero-copy** для загруженного `.parquet` | **`APPROVED`** | `parquet_storage_key = raw_storage_key`; неизменные raw `sha256`/`file_size_bytes`; ref-check до `delete_object()`. |
| **ING-DEC-04** | Аддитивные `max_attempts` и `dead_lettered_at` в `outbox_events` | **`APPROVED`** | `01_create_outbox_dispatcher_role.sql`: `GRANT UPDATE (..., dead_lettered_at)`, **БЕЗ** `UPDATE` на `max_attempts`. |
| **ING-DEC-05** | Разделённые **HMAC-SHA256** домены (`INGESTION_HMAC_*` + API-only `INGESTION_CAPABILITY_*`) + **fail-closed** Redis replay protection | **`APPROVED`** | Сетевая изоляция обязательна; без fallback на PG при сбое Redis. |
| **ING-DEC-06** | `max_attempts=3`, `max_total_generations=10`, `processing_timeout=180s`, `lease_ttl=60s`, `heartbeat=15s`, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000` | **`APPROVED`** | `15 <= 60/4`, `60 > 15+10`, `180+15+10=205 < 300`, `12` продлений за задачу. |

---

## 3. Спецификация миграции БД (`0011_dataset_ingestion_pipeline`)

### 3.1. `public.dataset_versions` (аддитивно)
- `parquet_file_size_bytes BIGINT NULL` (`CHECK >= 0`)
- `parquet_sha256 VARCHAR(64) NULL` (`CHECK hex64`)
- `parser_name VARCHAR(64) NULL`, `parser_version VARCHAR(32) NULL`, `schema_contract_version INTEGER NULL` (`CHECK > 0`)
- `ingestion_attempt_count INTEGER NOT NULL DEFAULT 0` (`CHECK >= 0`)
- `ingestion_generation_count INTEGER NOT NULL DEFAULT 1` (`CHECK >= 1`)
- `ingestion_lease_owner UUID NULL`, `ingestion_lease_expires_at TIMESTAMPTZ NULL` (`CHECK`: оба NULL или оба NOT NULL)
- **`ingestion_completed_attempt_id UUID NULL`, `ingestion_completed_lease_token UUID NULL`** (`CHECK`: оба NULL или оба NOT NULL — **durable completion replay**, без хранения сырого токена!)
- `ingestion_next_attempt_at TIMESTAMPTZ NULL` *(бизнес-таймстемп следующего разрешённого запуска)*
- `ingestion_started_at`, `ingestion_completed_at`, `ingestion_updated_at` (`TIMESTAMPTZ NULL`)
- `ingestion_last_error_code VARCHAR(64) NULL`
- Обновить CHECK `ck_dataset_versions_status_allowlist`: добавить `'processed'`.
- Индексы: `ix_dataset_versions_ingestion_lease_expiry`, `ix_dataset_versions_status_updated`, `ix_dataset_versions_uploaded_recovery`.

### 3.2. Новая таблица `public.dataset_ingestion_artifacts`
Схема из [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) §5 (`id`, `dataset_version_id` `FK ON DELETE SET NULL`, `workspace_id`, `storage_key` `UNIQUE`, `artifact_kind`, `attempt_lease_token`, `status`, `sha256`, `size_bytes`, `delete_attempt_count`, `last_error_code`, `created_at`, `updated_at`).

### 3.3. `public.outbox_events` + роль `ada_outbox_dispatcher`
- `max_attempts INTEGER NOT NULL DEFAULT 20` (`CHECK >= 1`) и `dead_lettered_at TIMESTAMPTZ NULL`.
- Пересоздать `ix_outbox_events_pending_dispatch` и `ix_outbox_events_lease_recovery` с `AND dead_lettered_at IS NULL`; добавить `ix_outbox_events_dead_lettered`.
- `infra/postgres/01_create_outbox_dispatcher_role.sql`: добавить `dead_lettered_at` в `GRANT UPDATE (...)`; **`max_attempts` без `UPDATE`**.

### 3.4. `OutboxEventEnvelope` и `OutboxProducer`
Добавить **один** канонический опциональный параметр `available_at: datetime | None = None` (нормализация UTC; в `OutboxProducer.append_event()` пишется в `outbox_events.next_attempt_at`, по умолчанию `event.created_at`). `next_attempt_at` в `OutboxEventEnvelope` **не** добавляется.

---

## 4. Контракты API, безопасности и планирования

Полная нормативная спецификация — [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md):
- `packages/contracts/schemas/dataset_ingestion_requested.v1.json` + example.
- `EVENT_TYPE_ROUTES`: `("dataset.ingestion.requested", "1.0"): "datasets.ingest_version"`.
- **Унифицированный HMAC:**
  - API: `INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_KEYRING_JSON` (service auth) + `INGESTION_CAPABILITY_ACTIVE_KEY_ID`, `INGESTION_CAPABILITY_KEYRING_JSON` (capability tokens, API-only).
  - Worker: `INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_ACTIVE_KEY` (только service auth).
- **Fail-closed replay protection** на `claim`: UUID v4 nonce + `X-Internal-Timestamp` (`±30s`) + Redis `SET ada:internal_nonce:{kid}:{nonce} "1" NX EX 90` (`403 INTERNAL_AUTH_REPLAY` на дубль, `503 REPLAY_PROTECTION_UNAVAILABLE` при сбое Redis, **без** `XACK`).
- **7 эндпоинтов `/internal/v1/ingestion/`:** `claim`, `heartbeat`, `raw`, `status`, `parquet`, `complete` (**durable replay check перед active-lease check**), `fail` (атомарный retry с `available_at`).

---

## 5. План интеграции воркера (`workers/taskiq_worker`)

- `src/taskiq_worker/ingestion/client.py` — async `httpx` streaming клиент: свежий UUID v4 nonce + timestamp + HMAC-подпись на каждый `claim` (вкл. повторы после сетевого сбоя), Bearer capability token (обновляется на каждом `heartbeat`), 3x повтор `complete` до истечения `exp` (durable replay).
- `src/taskiq_worker/ingestion/temp_store.py` — приватный `tmp` с разделённым учётом `reserved_bytes`/`written_bytes`/`available_quota`, атомарным резервированием и динамическим ростом (`TempReservation.grow()`, `QuotaEnforcedBinaryWriter` для всех записей `.raw` и `.parquet` до обращения к ОС), привязкой владельца (`owner` → `PermissionError`), проверкой `shutil.disk_usage` против неиспользованного резерва + прироста, идемпотентным `release()`, очисткой в `finally` и при старте.
- **Жизненный цикл фонового I/O (`runner.py`):** все три вызова `asyncio.to_thread()` (`csv_to_parquet`, `hash_parquet`, `validate_parquet`) обёрнуты в `BackgroundFileOperation` + `_run_tracked_thread_op()` + `_drain_background_op()`. При `CancelledError` (включая повторную отмену) или `TimeoutError` файл и резервация **никогда** не освобождаются и дескриптор **не** закрывается, пока фоновый поток не завершится окончательно (`op.task.done()`); `bg_io_escalation_seconds` (`2.0s`) используется **только** для логирования `worker_bg_io_cleanup_pending` и выставления `cleanup_pending=True`.
- **Уточнения ремедиации `TASK 2.4`:** `claim_attempt()` и `stage_parquet_artifact()` TX B используют внутренние результаты и выполняют `COMMIT` до возбуждения HTTP-исключений; `IngestionReaper` включает bounded discovery orphan `staging`-артефактов (`dataset_version_id IS NULL` после `ON DELETE SET NULL`), `RETURNING id` в финальном `UPDATE ... WHERE status = 'pending_delete'` (строгий единичный логический переход при двух идемпотентных физических вызовах `delete_object()`) и идемпотентную обработку уже отсутствующих объектов (`ALREADY_MISSING`).
- `src/taskiq_worker/ingestion/runner.py` — `claim → download → tabular_processing (asyncio.wait_for 180s) → status → parquet (только CSV) → complete | fail` + `heartbeat_loop (15s)` с self-fencing при `409 LEASE_LOST` или потере связи.
- `src/taskiq_worker/ingestion/tasks/ingestion.py` — `@broker.task(task_name="datasets.ingest_version")`, строгие правила `XACK` из [docs/49](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) §2.1, обезличенный summary-ответ.
- Диагностические `platform.ping` и `platform.transport_probe` сохраняются без изменений.

---

## 6. Жизненный цикл хранения, повторов и наблюдаемости

- **Storage & Artifacts:** raw неизменен (`ADR-008`); CSV использует `dataset_ingestion_artifacts`; Parquet использует zero-copy (`ING-DEC-03`); удаление — только `Reaper` с ref-check по обеим колонкам и `staging|committed` (`ON DELETE SET NULL`).
- **Атомарный протокол повторов и `Reaper`:** канонический порядок блокировок `datasets → dataset_versions (FOR UPDATE / SKIP LOCKED) → dataset_ingestion_artifacts → outbox_events`; `POST /fail` атомарно обновляет `ingestion_next_attempt_at` и вставляет `OutboxEvent(available_at=retry_at)`; `BACKOFF_ACTIVE` гарантирует наличие pending-события; `skipped_stale_generation` отбрасывает старые генерации.
- **9 событий/метрик:** `ingestion_started`, `validation_completed`, `conversion_completed`, `ingestion_failed`, `processing_duration`, `processing_input_bytes`, `processing_output_bytes`, `retry_count`, `queue_wait_duration` (+ `internal_auth_claims_total{kid}`).
- **Аудит (`modules/audit`):** `dataset.ingestion.requested`, `dataset.ingestion.completed`, `dataset.ingestion.failed` (`resource_type="dataset_version"`, `resource_id=str(version_id)`, **без** ключей с `"dataset"`/`"token"` в `metadata`).

---

## 7. Влияние на зависимости, Docker и CI

| Пакет | Изменение |
|---|---|
| `packages/tabular_processing` | Без изменений (`pyarrow==27.0.0`) |
| `workers/taskiq_worker` | Path-зависимость `../../packages/tabular_processing` + `httpx`, обновление `uv.lock`; AST-проверка изоляции; рост образа ~100–150 МБ |
| `workers/outbox_dispatcher` | Без новых зависимостей (`routing.py`, учёт `dead_lettered_at` / `max_attempts`) |
| `apps/api` / `apps/web` | Без новых runtime-зависимостей (`apps/web` не меняется) |
| `infra/postgres/01_create_outbox_dispatcher_role.sql` | Добавить `dead_lettered_at` в `GRANT UPDATE` (`max_attempts` без `UPDATE`) |
| `.env.example` шаблоны | Non-secret placeholders для канонических `INGESTION_*` переменных |
| `.github/workflows/ci.yml` | Проверка `dataset_ingestion_requested.v1.json`, AST-границы `taskiq-worker`, полный E2E (`API + PG + Redis + Dispatcher + Worker + Storage`) в `ci-required` |

---

## 8. Расширенная матрица будущих тестов (со стабильными ID)

### 8.1. Completion Idempotency (`CI-IDEM-*`)
| ID | Сценарий | Ожидаемый результат |
|---|---|---|
| `CI-IDEM-01` | Первое валидное завершение `POST /complete` | `200 OK`, `status='processed'`, `idempotent_replay=false`, `ingestion_completed_*` записаны, `lease=NULL`, audit записан |
| `CI-IDEM-02` | Точный повтор успешного `POST /complete` (до `exp`) | `200 OK`, `status='processed'`, `idempotent_replay=true`, без мутации БД и без дубля в `audit_events` |
| `CI-IDEM-03` | Повтор от другого `attempt_id` | `409 ATTEMPT_MISMATCH`, без мутации |
| `CI-IDEM-04` | Повтор с устаревшим `lease_token` | `409 LEASE_LOST`, без мутации |
| `CI-IDEM-05` | Попытка `complete` после старта более новой попытки | `409 LEASE_LOST`, состояние новой попытки не тронуто |
| `CI-IDEM-06` | Попытка `complete` после терминального `failed` | `409 VERSION_ALREADY_FAILED`, без мутации |
| `CI-IDEM-07` | Точный `attempt_id` + `lease_token`, но несовпадающие метаданные/артефакт | `409 COMPLETION_PAYLOAD_MISMATCH`, без мутации |

### 8.2. HMAC Configuration & Rotation (`SEC-HMAC-*`)
| ID | Сценарий | Ожидаемый результат |
|---|---|---|
| `SEC-HMAC-01` | Корректный активный ключ (`INGESTION_HMAC_ACTIVE_KEY_ID` / `KEYRING`) | `200 claimed` |
| `SEC-HMAC-02` | Неизвестный `kid` | `401 INTERNAL_AUTH_INVALID` (без раскрытия списка ключей) |
| `SEC-HMAC-03` | Отсутствие `active_kid` в keyring / короткий ключ (`<32` байт) / совпадение с `JWT_SIGNING_KEY` | Fail-fast ошибка при старте API/Worker |
| `SEC-HMAC-04` | Предыдущий ключ `k1` во время grace period ротации (`k1` + `k2` в API) | `200 claimed` |
| `SEC-HMAC-05` | Предыдущий ключ `k1` после удаления из keyring API | `401 INTERNAL_AUTH_INVALID` |
| `SEC-HMAC-06` | Несовпадение секрета API и Worker для одного `kid` | `401 INTERNAL_AUTH_INVALID` + счётчик ошибок |
| `SEC-HMAC-07` | Пользовательский JWT на `/internal/v1/ingestion/*` | `401 INTERNAL_AUTH_INVALID` |
| `SEC-HMAC-08` | Попытка подписать capability token сервисным `INGESTION_HMAC_*` ключом | `401 INTERNAL_AUTH_INVALID` (разные keyring!) |
| `SEC-HMAC-09` | Чужой `attempt_id`/`workspace_id` или отсутствующий scope (`parquet:write` при zero-copy) | `403` |
| `SEC-HMAC-10` | Утечка секретов, токенов, `raw_storage_key`, сырых строк в логах / Redis Result Backend | 0 совпадений |

### 8.3. Fail-Closed Replay Protection (`SEC-REP-*`)
| ID | Сценарий | Ожидаемый результат |
|---|---|---|
| `SEC-REP-01` | Новый UUID v4 nonce + свежий timestamp | `SET NX EX 90` = `True` → запрос допущен |
| `SEC-REP-02` | Дубликат nonce в пределах TTL 90s | `403 INTERNAL_AUTH_REPLAY`, без вызова `FOR UPDATE` |
| `SEC-REP-03` | Истёкший timestamp (`< now - 30s`) | `401 INTERNAL_AUTH_INVALID` |
| `SEC-REP-04` | Timestamp в будущем (`> now + 30s`) | `401 INTERNAL_AUTH_INVALID` |
| `SEC-REP-05` | Redis недоступен (connection refused / client `None`) | **`503 REPLAY_PROTECTION_UNAVAILABLE`**, без fallback на PG, **без `XACK`** |
| `SEC-REP-06` | Redis timeout на `SET NX EX 90` | **`503 REPLAY_PROTECTION_UNAVAILABLE`**, **без `XACK`** |
| `SEC-REP-07` | Легитимный повтор `claim` после сетевого сбоя с новым nonce/timestamp/sig | Принят replay-проверкой и обработан идемпотентно через PG |

### 8.4. Outbox Scheduling (`SCH-*`)
| ID | Сценарий | Ожидаемый результат |
|---|---|---|
| `SCH-01` | `available_at` не передан (`None`) | `outbox_events.next_attempt_at == created_at`, доступен сразу |
| `SCH-02` | Передан будущий `available_at` (+30s) | `outbox_events.next_attempt_at == available_at`, `claim_batch` не выбирает раньше времени |
| `SCH-03` | `available_at` в не-UTC таймзоне (напр. `+05:00`) | Нормализован к UTC (`astimezone(UTC)`) |
| `SCH-04` | Отложенное retry-событие публикуется ровно при наступлении `next_attempt_at <= clock_timestamp()` | Успешный `broker.kick()` без удержания lease во время ожидания |
| `SCH-05` | Попытка повторной вставки того же `idempotency_key` | `DuplicateOutboxEventError`, транзакция откатывается |

### 8.5. Reaper, Concurrency & Recovery (`CONC-*` и `FI-*`)
| ID | Сценарий | Ожидаемый результат |
|---|---|---|
| `CONC-01` | Гонка `Reaper` и `POST /fail` на одной версии (барьерный тест на PG) | Ровно 1 новое событие `OutboxEvent`; проигравший получает `SKIP LOCKED` или `409 LEASE_LOST` |
| `CONC-02` | Гонка двух экземпляров `Reaper` на одной версии | `SKIP LOCKED` → ровно 1 `recovery_requeue` генерация |
| `CONC-03` | Попытка создать дублирующую генерацию `outbox_events` | Предотвращается `FOR UPDATE` + `uq_outbox_events_idempotency_key` |
| `CONC-04` | Достижение `ingestion_generation_count == max_total_generations` | Терминальный `failed` (`GENERATION_LIMIT_EXCEEDED`), новых событий нет |
| `CONC-05` | Версия в терминальном `failed` / `processed` / `ready` | `Reaper` полностью игнорирует |
| `CONC-06` | Активная непросроченная аренда (`ingestion_lease_expires_at > now`) | `Reaper` не трогает версию и не чистит её `staging`-артефакты |
| `CONC-07` | Потерянное сообщение в Redis (симуляция потери AOF после `published_at`) | После grace `300s` `Reaper` создаёт `recovery_requeue (gen+1)` → `processed` |
| `CONC-08` | Откат TX в `POST /fail` / `Reaper` | `status`, `ingestion_generation_count`, `outbox_events` откатываются целиком |
| `CONC-09` | Повтор `Reaper` после отката TX | Безопасно создаёт ровно 1 генерацию |
| `CONC-10` | Устаревшая генерация (`payload.generation < dv.ingestion_generation_count`) пытается сделать `claim` | `200 skipped_stale_generation` → `XACK`, новая попытка не затронута |
| `FI-01`–`FI-12` | Все 10 сценариев отказа из `docs/49` §6 + `SIGKILL` после `PUT /parquet` + `StorageBackend.delete_object` outage + zero-copy удаление датасета + RBAC `ada_outbox_dispatcher` (`max_attempts` forbidden) + cross-workspace `404` | Полная проходимость на реальных PG 18.7, Redis 8.12.2 и `LocalFilesystemStorageBackend` |

---

## 9. Граф зависимостей и контракт одного мастер-промпта

```mermaid
flowchart LR
    S1["Stage 1: Migration 0011 + Role SQL + Contracts JSON + Outbox available_at + DatasetRegistry"] --> S2["Stage 2: Upload TX3 + Dispatcher DLQ/Routing"]
    S1 --> S3["Stage 3: Internal Ingestion API + Split HMAC + Fail-Closed Nonce + Artifacts + Audit + Reaper"]
    S2 --> S4["Stage 4: Taskiq Worker (tabular_processing + httpx + XACK protocol)"]
    S3 --> S4
    S4 --> S5["Stage 5: Real PG/Redis/Storage Tests (CI-IDEM, SEC-HMAC, SEC-REP, SCH, CONC, FI) + Linux CI E2E"]
    S5 --> S6["Stage 6: Docs Sync, Runbook, Quality Checks, Commit & Review Archive"]
```

**Единый объём поставки:** будущий Master Implementation Prompt запускает **всю** `TASK 2.4` (`Stage 1 → Stage 6`) за один проход, с автономным прогоном профильных тестов после каждого внутреннего этапа, без запроса отдельных промптов от Project Owner, и останавливается только при реальном архитектурном конфликте, деструктивном решении или неразрешимом сбое.

---

## 10. Безопасность миграции, rollback и операционный runbook

- **Порядок раскатки:** `0011` + `01_create_outbox_dispatcher_role.sql` → `apps/api` (с новыми `INGESTION_HMAC_*` и `INGESTION_CAPABILITY_*`) + `outbox_dispatcher` → `taskiq_worker` (с `INGESTION_HMAC_ACTIVE_*`) → включение `Reaper`.
- **Откат:** остановить `taskiq_worker` и `Reaper` (новые `dataset_versions` останутся в `uploaded` вместе с durable `outbox_events`). `alembic downgrade 0010_upload_recovery_attempts` разрешён **только** при отсутствии строк `status='processed'` и неразрешённых `staging`/`pending_delete` в `dataset_ingestion_artifacts`.
- **Runbook (создаётся в `Stage 6`):** SQL для `dead_lettered_at`, зависших `dataset_versions` и `dataset_ingestion_artifacts`, процедура ротации `INGESTION_HMAC_KEYRING_JSON` и `INGESTION_CAPABILITY_KEYRING_JSON`, ручная перепостановка dead-letter с проверкой `max_total_generations`, диагностика `RAW_INTEGRITY_MISMATCH` и `REPLAY_PROTECTION_UNAVAILABLE`.
