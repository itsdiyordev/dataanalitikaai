# Архитектура асинхронного пайплайна инжестинга датасетов (TASK 2.4.0)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md` |
| **Задача** | `TASK 2.4.0 — Dataset Ingestion Pipeline Architecture & Integration Design` |
| **Тип задачи** | **DESIGN-ONLY** (код, миграции, зависимости и runtime-конфиги НЕ изменялись) |
| **Статус** | `PROPOSED — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `3c52e364fbf006896ba77ef1537e2d8803bdf51f` (tree `ca91d3a4fc7185bec27c354faa88aa3ecdf09644`) |
| **Текущая голова миграций** | `0010_upload_recovery_attempts` |
| **Связанные документы** | [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md), [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) |
| **Связанные ADR / решения** | `ADR-003` (`OD-003` — Taskiq + Redis), `ADR-005` (`OD-007` — `StorageBackend`), `ADR-008` (неизменяемые версии датасетов), `FR-011`–`FR-014`, `SEC-019` |
| **Открытые решения (не тронуты)** | `OD-006` (`OPEN`), `OD-008` (`OPEN` — XLSX), `OD-014` (`OPEN` — PostgreSQL RLS) |

> [!IMPORTANT]
> Данный документ является **проектным дизайном** (`TASK 2.4.0`). Ни один компонент пайплайна инжестинга ещё не реализован, `File Analyst MVP` ещё **не** функционален. До начала `TASK 2.4.1` требуется независимое ревью и явное подтверждение владельцем проекта решений из раздела 9.

---

## 1. Разграничение: существующее vs предлагаемое vs ограничения

| Категория | Компоненты и факты (подтверждены чтением кода на `3c52e36`) |
|---|---|
| **Уже реализовано в репозитории** | `Dataset`/`DatasetVersion` ORM и `DatasetRegistryService` (`apps/api/src/autonomous_data_analyst/modules/datasets/`, миграция `0007`); потоковый `DatasetUploadService` с durable attempts, lease heartbeat, `pending_object_key` и компенсационным удалением (`0008`–`0010`); `StorageBackend` и `LocalFilesystemStorageBackend` (`apps/api/src/autonomous_data_analyst/infrastructure/storage/`); `OutboxEvent`, `OutboxEventEnvelope`, `OutboxProducer` (`apps/api/src/autonomous_data_analyst/infrastructure/outbox/`, миграция `0001`); `outbox_dispatcher` (`workers/outbox_dispatcher/`, `FOR UPDATE SKIP LOCKED`, fencing, `renew_lease`, `TaskiqRedisPublisher`, `EVENT_TYPE_ROUTES`); `ReliableRedisStreamBroker` (`workers/taskiq_worker/`, `XAUTOCLAIM` с пагинацией, `consumer_id="0"`); библиотека `packages/tabular_processing/` (`pyarrow==27.0.0`, потоковая конвертация CSV→Parquet и полная валидация Parquet); базовый hash-chain аудит `modules/audit/` (`0006`). |
| **Предлагается в TASK 2.4.x** | Публикация `dataset.ingestion.requested` (`v1.0`) из `UploadService` TX3 через `OutboxProducer.append_event()`; расширение `EVENT_TYPE_ROUTES` в `outbox_dispatcher`; добавление изолированного Internal Ingestion Control & Artifact API (`/internal/v1/ingestion/...`) в `apps/api`; добавление задачи `datasets.ingest_version` в `workers/taskiq_worker` с локальной зависимостью на `packages/tabular_processing`; аддитивная миграция БД для раздельных метаданных Parquet и execution lease/fencing; политика очистки orphan-артефактов и ограниченных повторов; события наблюдаемости и интеграция с `AuditService`. |
| **Вне рамок TASK 2.4 (не реализуется)** | XLSX-парсинг (`OD-008` `OPEN`), Data Profiling (`profile_json`), Data Quality (`quality_report_json`, `quality_score`), production `Analytics Worker` / DuckDB SQL (`SEC-028`), Dataset Management UI, LLM/AI, S3-адаптер, PostgreSQL RLS (`OD-014`), Python sandbox (`OD-006`). |
| **Подтверждённые ограничения текущего кода** | 1) В `dataset_versions` сейчас **одна** пара колонок `file_size_bytes` и `sha256`, занятая метаданными **сырого** файла (TASK 2.2). 2) Машина состояний требует `converting -> profiling -> ready`, но Profiler ещё не реализован. 3) `taskiq_worker` не имеет доступа ни к PostgreSQL, ни к `StorageBackend`, ни к `tabular_processing`. 4) В `outbox_events` нет лимита попыток и DLQ-состояния. 5) `AuditAction` ещё не включает события датасетов, а `_FORBIDDEN_METADATA_KEY_FRAGMENTS` запрещает подстроки `"dataset"` и `"token"` в ключах `metadata`. |

---

## 2. Целевая архитектура сквозного пайплайна

Принцип: сохраняем **модульный монолит** (`apps/api`) и существующую изоляцию процессов (`outbox_dispatcher`, `taskiq_worker`, будущий `analytics_worker`). Новые микросервисы **не** вводятся.

```mermaid
flowchart TD
    Client["Клиент (HTTP Multipart Upload)"] --> API["apps/api: Upload API (DatasetUploadService)"]

    subgraph PG_TX3["PostgreSQL (единая транзакция TX3)"]
        DV[("dataset_versions (status='uploaded')")]
        IDEM[("upload_idempotency_keys (status='completed')")]
        OB[("outbox_events (dataset.ingestion.requested v1.0)")]
    end

    API -->|"put_object() до TX3"| Storage[("StorageBackend (raw + parquet)")]
    API -->|"TX3 atomically"| PG_TX3

    DISP["workers/outbox_dispatcher (роль ada_outbox_dispatcher)"] -->|"FOR UPDATE SKIP LOCKED"| OB
    DISP -->|"broker.kick() (JSON-only)"| Redis[("Redis 8 Streams (ada:taskiq:stream)")]
    Redis -->|"XREADGROUP / XAUTOCLAIM"| Worker["workers/taskiq_worker (datasets.ingest_version)"]

    subgraph WorkerLib["Изолированный воркер (БЕЗ PG creds и БЕЗ FS mount)"]
        Worker --> Tab["packages/tabular_processing (pyarrow==27.0.0)"]
        Worker --> TempBuf["Ограниченный локальный temp-файл (read/write, auto-cleanup)"]
    end

    Worker -->|"POST claim / heartbeat / status / complete / fail (capability token)"| InternalAPI["apps/api: Internal Ingestion API (/internal/v1/ingestion/*)"]
    Worker -->|"GET /raw (streaming)"| InternalAPI
    Worker -->|"PUT /parquet (streaming)"| InternalAPI
    InternalAPI -->|"read / atomic put_object"| Storage
    InternalAPI -->|"fenced SQL TX"| DV
    InternalAPI -->|"append-only"| Audit[("audit_events (modules/audit)")]
```

### Ключевые инварианты архитектуры
1. **PostgreSQL — единственный авторитетный источник состояния.** Redis Streams и Taskiq Result Backend являются **транспортом**, не источником истины.
2. **Семантика доставки и выполнения — `at-least-once`, не `exactly-once`.** Безопасность повторной доставки обеспечивается идемпотентностью `OutboxEvent`, детерминированными состояниями и строгим **lease-token fencing**.
3. **Изоляция `taskiq_worker` сохраняется полностью:** воркер **не** получает PostgreSQL credentials, SQLAlchemy ORM, FastAPI internals, JWT-секреты пользователей, LLM-ключи и неограниченный доступ к директории хранилища `apps/api`.
4. **Неразрушающее хранение (`ADR-008`):** `raw_storage_key` и контрольные суммы исходного файла никогда не перезаписываются при конвертации CSV в Parquet.
5. **Никаких фиктивных метаданных:** `profile_json`, `quality_report_json` и `quality_score` **не** заполняются заглушками.

---

## 3. Матрица ответственности компонентов

| Компонент | Владеет | НЕ имеет права делать |
|---|---|---|
| **`apps/api` — Upload API (`DatasetUploadService`)** | Потоковый приём CSV/Parquet, валидация заголовков, запись raw-объекта, TX3 (`DatasetVersion` + `mark_completed` + `OutboxProducer.append_event`). | Запускать парсинг/конвертацию CSV в HTTP-запросе; обращаться к Redis Streams для запуска задачи; проглатывать `DuplicateOutboxEventError`. |
| **`apps/api` — `OutboxProducer`** | Вставка неизменяемого `OutboxEventEnvelope` в caller-owned `AsyncSession` с `ON CONFLICT DO NOTHING` и исключением при дубликате. | Вызывать `commit()`/`rollback()`; публиковать в Redis; хранить байты файлов или секреты в `payload`. |
| **`apps/api` — Dataset Registry (`DatasetRegistryService`)** | Проверка ownership (`WorkspaceContext`), валидация переходов `ALLOWED_VERSION_TRANSITIONS`, `FOR UPDATE`-блокировки, запрет мутации `READY`/`FAILED`. | Принимать невалидированные `error_code` или произвольные SQL-строки; перезаписывать `raw_sha256` / `raw_file_size_bytes`. |
| **`apps/api` — Internal Ingestion API** *(новое, TASK 2.4)* | Выдача/проверка короткоживущих capability-токенов попытки, стриминг `raw` из `StorageBackend`, атомарная запись `parquet` в `StorageBackend`, fenced `claim`/`heartbeat`/`status`/`complete`/`fail`, запись `audit_events`. | Принимать пользовательские JWT вместо service/capability токена; доверять путям ФС от воркера; выполнять парсинг CSV/Parquet в процессе API. |
| **`workers/outbox_dispatcher`** | Короткие TX claim/lease/renew/mark_published/release_for_retry с ролью `ada_outbox_dispatcher`, статический allowlist `EVENT_TYPE_ROUTES`, консервативная классификация исходов Redis. | Читать `dataset_versions` или `StorageBackend`; выполнять бизнес-логику; динамически импортировать имена задач из БД. |
| **Redis 8 Streams (`ada:taskiq:stream`)** | Транспортная доставка `OutboxTransportEnvelope` v1, consumer group `ada_taskiq_workers`, PEL для восстановления `XAUTOCLAIM`. | Хранить авторитетный статус `dataset_versions`, байты файлов, raw-пути или длинные секреты. |
| **`workers/taskiq_worker`** | Валидация `TransportEnvelopeV1`, вызов Internal API `claim`, локальная буферизация во временном файле с квотой, запуск `tabular_processing`, периодический `heartbeat`, загрузка результата `PUT /parquet`, вызов `complete`/`fail`. | Подключаться к PostgreSQL; импортировать `autonomous_data_analyst`; монтировать общий каталог `StorageBackend` (при выборе Option A); возвращать сырые строки в Result Backend. |
| **`packages/tabular_processing`** | Детерминированный парсинг/валидация CSV и Parquet через `BinaryIO`, ресурсные лимиты (`ProcessingLimits`), канонический `schema_json`, безопасные `ProcessingErrorCode`. | Зависеть от FastAPI, SQLAlchemy, Redis, Taskiq, `StorageBackend` или сетевых вызовов. |
| **`StorageBackend` (`apps/api`)** | Непрозрачные UUID-ключи (`StorageObjectKey`), потоковое чтение/запись, инкрементальный SHA-256, атомарная публикация (`os.link`), межпроцессная очистка tmp-файлов. | Знать о `dataset_id`, `workspace_id`, ролях пользователей или статусах задач. |
| **Будущий Profiling / `Analytics Worker`** *(OUT OF SCOPE)* | Построение `profile_json`, `quality_report_json`, выполнение DuckDB SQL (`SEC-028`). | Не проектируется и не подменяется заглушкой в TASK 2.4. |

---

## 4. Критические находки аудита репозитория

### 4.1. Коллизия `file_size_bytes` и `sha256` в `dataset_versions`
**Факт из кода (`modules/datasets/models.py`, `upload_service.py`):**
Сейчас таблица `dataset_versions` хранит **одну** пару колонок:
- `file_size_bytes` (BigInteger, nullable)
- `sha256` (String(64), nullable)

В `UploadService` (TX3, строки 1531–1542) туда записываются размер и SHA-256 **исходного загруженного файла**. Более того, `UploadService._reconcile_locked_record()` сверяет `committed.sha256 == rec.expected_sha256` и `committed.file_size_bytes == rec.expected_size_bytes`!

**Проблема:** если при конвертации CSV → Parquet перезаписать `file_size_bytes` и `sha256` метаданными Parquet:
1. Будет утрачена контрольная сумма исходного файла (нарушение `ADR-008`).
2. Сломается сверка целостности в `UploadService.reconcile_reservation()`.

**Решение (предложение):** аддитивно добавить отдельные колонки `parquet_file_size_bytes` и `parquet_sha256`, оставив существующие `file_size_bytes` и `sha256` **неизменно** за исходным загруженным файлом (без поломки TASK 2.2 и существующих тестов!). Для `READY` проверять `parquet_storage_key`, `parquet_sha256`, `parquet_file_size_bytes`, `row_count`, `col_count`.

### 4.2. Разрыв машины состояний `DatasetVersionStatus` и отсутствие Data Profiling
**Факт из кода (`modules/datasets/enums.py`, `service.py`):**
```
uploaded -> validating -> converting -> profiling -> ready | failed
```
- `ALLOWED_VERSION_TRANSITIONS` **запрещает** переход `converting -> ready`.
- `service.py` для перехода в `READY` требует **только** 5 полей: `parquet_storage_key`, `sha256`, `file_size_bytes`, `row_count`, `col_count` — `profile_json` кодом не требуется.
- `packages/tabular_processing` **не** строит `profile_json`, `quality_report_json`, `quality_score`.

**Сравнение вариантов (требуется решение Project Owner — `ING-DEC-01`):**

| Вариант | Поведение после успешной валидации/конвертации | Плюсы | Минусы |
|---|---|---|---|
| **Option 1 — Добавить промежуточный статус `processed` (или `parsed`)** *(Рекомендуется)* | `uploaded -> validating -> converting -> processed` (дальше в будущей TASK 2.5: `processed -> profiling -> ready`). | Честно отражает реальное состояние; не врёт, что profiling идёт или завершён; не требует фиктивного `profile_json`. | Требует обновления `ck_dataset_versions_status_allowlist`, `DatasetVersionStatus` и `ALLOWED_VERSION_TRANSITIONS` (+ согласования с `FR-014`). |
| **Option 2 — Остановиться на `profiling` в ожидании будущего Profiler** | `uploaded -> validating -> converting -> profiling` и пауза до TASK 2.5. | Нулевая миграция enum/CHECK. | Вводит в заблуждение пользователей и мониторинг: выглядит как зависший profiling, пока Profiler вообще не существует; нельзя отличить «ожидает profiling» от «зависший воркер». |
| **Option 3 — Переводить в `READY` с `profile_json = NULL`** | `uploaded -> validating -> converting -> profiling -> ready` (с явным `profiling_status = 'not_started'` или отдельным флагом). | Версия сразу `ready` для будущих SQL-запросов без ожидания Profiler; `service.py` уже допускает `profile_json = NULL`. | Проходит через `profiling`, не выполняя профилирования; смешивает «данные готовы к схема/SQL» и «профилирование выполнено». |

**Рекомендация архитектора:** **Option 1 (`processed`)** как наиболее честная и детерминированная модель; при этом переход `uploaded -> validating -> converting -> processed` выполняется даже для Parquet (либо для Parquet шаг `converting` остаётся быстрым шагом валидации/нормализации — отразить в телеметрии `converted_to_parquet=false`). Альтернатива, если важно не менять `FR-014` enum: явно задокументировать **Option 3** с отдельным полем `profiling_status = 'pending'`.

### 4.3. Граница доступа изолированного `taskiq_worker` к `StorageBackend` и состоянию БД
**Факт из кода:** `taskiq_worker` не имеет `DATABASE_URL`, не импортирует `autonomous_data_analyst` и не имеет адаптера `StorageBackend`.

| Вариант | Описание | Плюсы | Минусы / Вердикт |
|---|---|---|---|
| **Option A — Scoped Internal Ingestion Control & Artifact API в `apps/api`** *(Рекомендуется)* | Короткоживущие подписанные capability-токены попытки; воркер скачивает `raw` через streaming HTTP GET, запускает `tabular_processing` на ограниченном локальном temp-файле, загружает `parquet` через streaming HTTP PUT, отправляет `claim`/`heartbeat`/`status`/`complete`/`fail` по HTTP. | **Полная** сохранность границ изоляции (0 PG creds, 0 FS mount, 0 пользовательских JWT); **прозрачный переход на S3** без переделки воркера; работает в отдельном контейнере/хосте; единая точка `StorageBackend`, fencing и `audit_events`. | Двойной проход байтов файла (до 100 MiB raw + до 512 MiB Parquet) через HTTP-поток FastAPI (управляется streaming + backpressure + лимитом конкурентности). |
| **Option B — Общие volume (RO raw + RW staging parquet) + Internal Control API** | Состояние БД — через HTTP, а файлы читаются/пишутся напрямую на shared volume. | Меньше HTTP-трафика для больших файлов. | Жёсткая привязка к локальной ФС; нарушает абстракцию `StorageBackend`; риск path traversal / symlink-атак и утечки чужих workspace-объектов (воркер видит весь volume); ломается при миграции на S3. **Не рекомендуется.** |
| **Option C — Выделенная PG-роль для воркера + прямой доступ к `dataset_versions`** | Воркер обновляет БД напрямую. | На один HTTP-слой меньше. | **ОТКЛОНЕНО:** прямо нарушает утверждённый инвариант репозитория (Taskiq Worker НЕ должен получать PostgreSQL credentials). |

> **Примечание для будущего масштабирования (Phase 4+/S3):** при переходе на `S3StorageBackend` Internal API сможет выдавать воркеру короткоживущие **presigned GET/PUT URL** (с теми же `attempt_id`, TTL и SHA-256) вместо проксирования байтов через `apps/api`, не меняя контракт воркера.

### 4.4. Точка вставки Outbox в `UploadService` TX3
**Факт из кода (`upload_service.py` строки 1506–1570):**
TX3 сейчас выполняет:
1. `get_by_id_for_update()` на `upload_idempotency_keys` (проверка `reservation_token` и `status == 'in_progress'`).
2. При необходимости `create_dataset()`.
3. `create_version()` (статус `uploaded`, `raw_storage_key`, `file_size_bytes`, `sha256`).
4. `mark_completed()` (очищает `pending_object_key = NULL`).
5. `await session.commit()` (под флагом `commit_attempted = True`).

**Точная точка интеграции:** вызов `await self._outbox.append_event(session, ingestion_event)` должен происходить **строго между шагом 3 (`create_version`) и шагом 5 (`session.commit()`)**, внутри той же транзакции!
- Если `OutboxProducer.append_event()` бросит `DuplicateOutboxEventError` или `OutboxPersistenceError` **до** `commit_attempted = True`, транзакция откатывается и выполняется существующая компенсация `StorageBackend.delete_object()`.
- Если сбой произойдёт **во время** `session.commit()` (`commit_attempted = True`), существующая логика `_verify_commit_outcome_after_exception()` проверит наличие `DatasetVersion` в БД — благодаря атомарности TX3, `OutboxEvent` либо закоммитился вместе с `DatasetVersion`, либо оба отсутствуют!

### 4.5. Политика для загруженного Parquet (`raw_storage_key` vs `parquet_storage_key`)
**Факт из кода:** `dataset_versions` имеет раздельные уникальные частичные индексы:
- `uq_dataset_versions_raw_storage_key` (`WHERE raw_storage_key IS NOT NULL`)
- `uq_dataset_versions_parquet_storage_key` (`WHERE parquet_storage_key IS NOT NULL`)

**Сравнение (решение `ING-DEC-03`):**
- **Вариант 1 (Рекомендуется):** для загруженного `.parquet` сохранять отдельный нормализованный/верифицированный объект не требуется — но во избежание связывания жизненного цикла удаления `raw` и `parquet` в будущем, либо (a) копировать проверенный объект в новый `parquet_storage_key` (доп. место до 100 MiB, полная независимость объектов), либо (b) ссылаться на тот же UUID-ключ (`parquet_storage_key = raw_storage_key`, `parquet_sha256 = sha256`, `parquet_file_size_bytes = file_size_bytes`), **чётко** зафиксировав в правилах удаления проверку, что оба поля не ссылаются на объект перед `delete_object()`.
- В текущей архитектуре **Option (b) (zero-copy для валидированного Parquet)** наиболее экономичен по диску и CPU, но требует обязательной защиты ref-check при очистке orphan-артефактов (см. [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md)).

### 4.6. Прочие находки
1. **`outbox_events` без порога повторов / DLQ:** в `workers/outbox_dispatcher/src/outbox_dispatcher/runner.py` и `repository.py` нет `max_attempts` и терминального статуса (`failed`/`dead_letter`). Сбойное событие будет повторяться бесконечно с задержкой до `OUTBOX_RETRY_MAX_SECONDS` (`900s`). Подробный план — в `docs/49`.
2. **Ограничения `AuditAction` и `metadata` (`modules/audit/schemas.py`):** сейчас в `AuditAction` есть только `auth.*` и `workspace.access.denied`. Также `_FORBIDDEN_METADATA_KEY_FRAGMENTS` запрещает подстроки `"dataset"` и `"token"` в ключах `metadata` — идентификатор версии должен передаваться через `resource_type="dataset_version"` и `resource_id=str(version_id)`, а не внутри `metadata`.
3. **Требование `seek()` в `inspect_and_validate_parquet()`:** при чтении из HTTP GET потока воркер **не** может передать `httpx` stream напрямую в `inspect_and_validate_parquet()` — нужен ограниченный локальный временный файл (`tempfile.TemporaryFile` / `SpooledTemporaryFile` с жёстким лимитом `max_input_bytes`) с гарантированным удалением в `finally`. Для CSV-конвертации выходной Parquet также временно пишется в ограниченный seekable temp-файл (требование `ParquetWriter` / расчёта SHA-256 и размера до отправки) с последующим стримингом `PUT /parquet` и немедленным удалением.
4. **Таймаут Redis `XAUTOCLAIM` vs время обработки:** `worker/settings.py` задаёт `REDIS_PENDING_IDLE_TIMEOUT_MS = 300_000` (5 минут). Максимальный wall-clock бюджет обработки одного файла в воркере обязан быть строго **меньше** этого значения (либо нужен явный heartbeat/keepalive задачи), иначе другой воркер преждевременно заберёт активное сообщение из PEL и создаст параллельный дубль (fencing защитит БД, но будет лишняя нагрузка на CPU/диск).

---

## 5. Анализ границ безопасности (`TB-0` – `TB-5`)

| Граница | Механизмы защиты |
|---|---|
| **`TB-0 → TB-1` (Клиент → Upload API)** | Существующие `UploadAdmissionMiddleware`, `max_body_size`, `WorkspaceContext`, валидация расширения/MIME/сигнатур. Воркер не доступен извне вообще. |
| **`TB-1 ↔ TB-2` (`apps/api` ↔ Internal Ingestion API / `taskiq_worker`)** | Выделенный префикс `/internal/v1/ingestion/...` **не** публикуется через внешний reverse-proxy (сетевая изоляция + отдельная аутентификация). Два уровня проверки: (1) **service auth** (`X-Internal-Service-Key` или Ed25519/HMAC JWT с отдельным секретом, НЕ `JWT_SECRET_KEY` пользователей!) для вызова `POST /attempts/claim`; (2) **capability token попытки**, выдаваемый при `claim`, короткоживущий (TTL ≤ `lease_ttl`), подписанный HMAC-SHA256, привязанный к `(attempt_id, dataset_version_id, workspace_id, lease_token, scope)` — действует только на `heartbeat`/`raw`/`status`/`parquet`/`complete`/`fail` для **своей** версии. |
| **`TB-2` (Изоляция `taskiq_worker` и `tabular_processing`)** | Нет PostgreSQL credentials, нет SQLAlchemy/FastAPI импортов, нет `StorageBackend` root path, нет пользовательских JWT, нет LLM-ключей. Парсер работает с жёсткими `ProcessingLimits` (размер входа, строк, колонок, полей, глубина схемы, Thrift string/container limits, `max_parquet_output_bytes`, `page_checksum_verification=True`). Temp-директория воркера — приватная, с квотой, файлы удаляются в `finally`. |
| **`TB-3` (`outbox_dispatcher` → Redis Streams)** | Статический allowlist `EVENT_TYPE_ROUTES`, только JSON (запрещён pickle), `OutboxTransportEnvelope` ≤ 64 KiB (без байтов, путей ФС и секретов), `AsyncRetry(0)`. `taskiq_worker` возвращает в Result Backend только компактный status-словарь без данных пользователя. |
| **Логи, ошибки и аудит** | В БД (`dataset_versions.error_code`) попадают только коды из конечного allowlist (`ProcessingErrorCode` + ограниченный набор системных кодов). Сырые значения строк, пути ФС, ключи хранения, JWT и стек-трейсы PyArrow **запрещено** писать в ответы API, Redis Result Backend и `audit_events`. |

### Рекомендуемая аутентификация Internal API (`ING-DEC-05`)
- **Вариант A (Рекомендуется для MVP/Phase 2):** симметричный `INGESTION_INTERNAL_AUTH_SECRET` (минимум 32 байта, отдельный env для `apps/api` и `taskiq_worker`, **никогда** не общий с пользовательским `JWT_SECRET_KEY`, `outbox_dispatcher` его **не** получает) + подписанные HMAC-SHA256 `capability_token` на каждую попытку (`attempt_id`, `dataset_version_id`, `workspace_id`, `lease_token`, `exp`). Сравнение через `hmac.compare_digest()`.
- **Вариант B (Phase 4+):** mTLS или асимметричные Ed25519-подписи (`apps/api` держит публичный ключ воркера, либо mTLS на уровне сети).

---

## 6. Оценка влияния на базу данных и миграции

> **Никакие миграции в TASK 2.4.0 не создавались.** Ниже — минимально необходимый аддитивный план для `TASK 2.4.1` (после `0010_upload_recovery_attempts`).

### 6.1. Предлагаемые аддитивные изменения `dataset_versions` (миграция `0011`)

| Колонка | Тип | Nullable | Назначение |
|---|---|---|---|
| `parquet_file_size_bytes` | `BIGINT` (`>= 0`) | `YES` | Размер нормализованного Parquet-артефакта (не перезаписывает raw `file_size_bytes`). |
| `parquet_sha256` | `VARCHAR(64)` (hex64) | `YES` | SHA-256 нормализованного Parquet-артефакта (не перезаписывает raw `sha256`). |
| `pending_parquet_storage_key` | `VARCHAR(512)` | `YES` | Временная фиксация UUID-ключа **до** вызова `StorageBackend.put_object()` для безопасной очистки orphan-артефактов (частичный UNIQUE-индекс `WHERE NOT NULL`). |
| `parser_name` | `VARCHAR(64)` | `YES` | Имя парсера (например, `tabular_processing.pyarrow`). |
| `parser_version` | `VARCHAR(32)` | `YES` | Версия парсера (например, `27.0.0`). |
| `schema_contract_version` | `INTEGER` (`> 0`) | `YES` | Версия канонического контракта `schema_json` (`SCHEMA_CONTRACT_VERSION = 1`). |
| `ingestion_attempt_count` | `INTEGER` (`>= 0`, default `0`) | `NO` | Число начатых попыток обработки воркером (для лимита повторов и метрики `retry_count`). |
| `ingestion_lease_owner` | `UUID` | `YES` | Уникальный fencing-токен текущей попытки воркера (`CHECK`: оба lease-поля NULL или оба NOT NULL). |
| `ingestion_lease_expires_at` | `TIMESTAMPTZ` | `YES` | Серверное время истечения аренды (`clock_timestamp()`). |
| `ingestion_next_attempt_at` | `TIMESTAMPTZ` | `YES` | Когда допустима следующая попытка после transient-сбоя (backoff). |
| `ingestion_started_at` | `TIMESTAMPTZ` | `YES` | Время старта первой успешной `claim`-попытки (для `queue_wait_duration`). |
| `ingestion_completed_at` | `TIMESTAMPTZ` | `YES` | Время завершения (`processed`/`ready` или `failed`, для `processing_duration`). |
| `ingestion_updated_at` | `TIMESTAMPTZ` | `YES` | Время последнего обновления состояния/heartbeat. |
| `ingestion_last_error_code` | `VARCHAR(64)` | `YES` | Последний sanitized код ошибки (при transient-повторе; `error_code` — финальный терминальный код). |
| `profiling_status` *(если Option 3 в `ING-DEC-01`)* | `VARCHAR(32)` | `NO` (default `'not_started'`) | Явный индикатор, что profiling ещё не выполнялся. |

**Индексы:**
- `ix_dataset_versions_ingestion_lease_expiry` on `(ingestion_lease_expires_at) WHERE ingestion_lease_owner IS NOT NULL` (для поиска зависших попыток/очистки orphan).
- `uq_dataset_versions_pending_parquet_key` UNIQUE on `(pending_parquet_storage_key) WHERE pending_parquet_storage_key IS NOT NULL`.
- `ix_dataset_versions_status_updated` on `(status, ingestion_updated_at)` (для операционной диагностики зависших версий).

**Опциональная проверка `ck_dataset_versions_status_allowlist`:** при выборе **Option 1 (`ING-DEC-01`)** расширить список допустимых статусов значением `'processed'`. При **Option 3** ограничение CHECK не меняется.

**Политика `downgrade()`:** аддитивное удаление новых колонок/индексов допустимо только при отсутствии неразрешённых `pending_parquet_storage_key` (по аналогии с защитой в `0010_upload_recovery_attempts`).

### 6.2. Влияние на `outbox_events` (`ING-DEC-04`)
Для устранения бесконечных повторов в `outbox_dispatcher` рекомендуется отдельная аддитивная миграция (либо часть `0011`/`TASK 2.4.2`):
- Добавить `max_attempts INTEGER NOT NULL DEFAULT 20` и `dead_lettered_at TIMESTAMPTZ NULL` (с `CHECK` + обновлением claim-запроса `WHERE published_at IS NULL AND dead_lettered_at IS NULL`), либо таблицу `outbox_dead_letters` (подробнее в [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md)).

### 6.3. Обратная совместимость `DatasetVersion` и `UploadService`
- Существующие `raw_storage_key`, `file_size_bytes`, `sha256` **не переименовываются** и **не меняют смысл**.
- `UploadResponse` остаётся прежним для совместимости с клиентами TASK 2.2 (`status="uploaded"` сразу после 201 Created).

---

## 7. Оценка влияния на зависимости и упаковку

| Пакет | Изменения в TASK 2.4.x | Влияние на границы |
|---|---|---|
| `packages/tabular_processing` | **Без новых runtime-зависимостей** (`pyarrow==27.0.0` остаётся единственной). Возможны мелкие утилиты (например, экспортировать `ProcessingErrorCode` / сериализуемый DTO, если потребуется). | Полная изоляция сохраняется. |
| `workers/taskiq_worker` | Добавить: (1) локальную editable/path зависимость на `packages/tabular_processing` (подтянет `pyarrow==27.0.0`), (2) `httpx` (async streaming client для Internal API), (3) `pydantic` (уже транзитивно через `pydantic-settings`). **Не** добавлять `sqlalchemy`, `psycopg`, `fastapi`, `autonomous_data_analyst`, `duckdb`. | Требуется обновить `workers/taskiq_worker/uv.lock`, Docker build context (если собирается образ воркера) и CI job `taskiq-worker` (чтобы видеть `packages/tabular_processing/`). **Риск:** размер Docker-образа воркера вырастет из-за `pyarrow==27.0.0` (~100–150 МБ wheel). |
| `workers/outbox_dispatcher` | **Без новых зависимостей.** Только расширение `EVENT_TYPE_ROUTES` в `routing.py` (и, при одобрении `ING-DEC-04`, учёт `dead_lettered_at` в `repository.py`). | Минимальное изменение. |
| `apps/api` | **Без новых runtime-зависимостей** (`httpx` уже в dev; для Internal API достаточно FastAPI + `hmac`/`hashlib` из stdlib!). | Нулевой рост зависимостей API. |
| `apps/web` | **Без изменений.** | — |

---

## 8. Наблюдаемость, события и метрики

Все логи структурные JSON, без сырых данных, путей ФС, ключей хранения и секретов. Корреляция сквозная через `correlation_id` / `trace_id`, `outbox_event_id`, `dataset_version_id`, `workspace_id`, `attempt_id`.

| Имя события / метрики | Тип | Где эмиттится | Ключевые поля (safe metadata only) |
|---|---|---|---|
| `ingestion_started` | Событие (INFO) + Counter | `apps/api` (`POST /claim`) и `taskiq_worker` | `workspace_id`, `dataset_version_id`, `outbox_event_id`, `attempt_id`, `attempt_number`, `file_format`, `correlation_id` |
| `validation_completed` | Событие (INFO) + Counter | `apps/api` (`POST /status` или `/complete`) и `taskiq_worker` | `dataset_version_id`, `attempt_id`, `file_format`, `row_count`, `column_count`, `validation_duration_ms`, `correlation_id` |
| `conversion_completed` | Событие (INFO) + Counter | `apps/api` (`PUT /parquet` / `/complete`) и `taskiq_worker` | `dataset_version_id`, `attempt_id`, `converted_to_parquet`, `output_bytes`, `parquet_version`, `compression`, `correlation_id` |
| `ingestion_failed` | Событие (WARNING/ERROR) + Counter | `apps/api` (`POST /fail` или timeout reaper) | `dataset_version_id`, `attempt_id`, `error_code`, `retryable`, `is_terminal`, `attempt_number`, `correlation_id` |
| `processing_duration` | Histogram (ms/s) | `taskiq_worker` + `apps/api` (`completed_at - started_at`) | labels: `file_format`, `outcome` (`processed`/`failed`/`retry`), `converted` |
| `processing_input_bytes` | Histogram / Counter | `apps/api` (`GET /raw`) + `taskiq_worker` | labels: `file_format` (значение = `input_bytes`) |
| `processing_output_bytes` | Histogram / Counter | `apps/api` (`PUT /parquet`) + `taskiq_worker` | labels: `file_format`, `converted` (значение = `output_bytes`) |
| `retry_count` | Counter / Histogram | `apps/api` (`claim`) + `outbox_dispatcher` | labels: `layer` (`outbox`/`worker`), `error_code` |
| `queue_wait_duration` | Histogram (ms/s) | `apps/api` (`claim_at - outbox.created_at`) | labels: `file_format`, `attempt_number` |

### Интеграция с `AuditService` (`modules/audit`, `FR-083`, `SEC-019`)
Предлагаемые новые значения `AuditAction` (добавить в TASK 2.4.3+):
- `dataset.ingestion.requested` (`allowed`, `resource_type="dataset_version"`, `resource_id=str(version_id)`) — в TX3 вместе с Outbox.
- `dataset.ingestion.completed` (`allowed`, `resource_type="dataset_version"`, `resource_id=str(version_id)`).
- `dataset.ingestion.failed` (`failed`, `resource_type="dataset_version"`, `resource_id=str(version_id)`, `metadata={"error_code": ..., "attempt_count": ...}`).
**Важно:** не передавать ключи с подстроками `"dataset"` или `"token"` в `metadata` (ограничение `_FORBIDDEN_METADATA_KEY_FRAGMENTS` в `audit/schemas.py`).

---

## 9. Решения, требующие утверждения Project Owner

| ID | Решение | Рекомендация | Блокирует |
|---|---|---|---|
| **ING-DEC-01** | Модель статуса после успешной конвертации без Profiling (`processed` vs `profiling` vs `ready` + `profiling_status`) | **Option 1 (`processed`)** — честно отражает отсутствие Profiling до TASK 2.5 | `TASK 2.4.1` (миграция) |
| **ING-DEC-02** | Граница доступа `taskiq_worker` к файлам и состоянию (Option A Internal HTTP API vs Option B shared volume) | **Option A** (Scoped Internal Ingestion Control & Artifact API) | `TASK 2.4.3` |
| **ING-DEC-03** | Политика `parquet_storage_key` для уже загруженного `.parquet` (zero-copy с ref-check vs отдельная копия) | **Zero-copy** (`parquet_storage_key = raw_storage_key`) + строгий ref-check при очистке | `TASK 2.4.3` / `2.4.4` |
| **ING-DEC-04** | Ограничение бесконечных повторов в `outbox_events` (`max_attempts` + `dead_lettered_at` vs отдельная таблица DLQ) | **Аддитивные колонки `max_attempts` + `dead_lettered_at`** в `outbox_events` | `TASK 2.4.2` |
| **ING-DEC-05** | Механизм аутентификации Internal API (`INGESTION_INTERNAL_AUTH_SECRET` + HMAC capability tokens vs mTLS/Ed25519) | **HMAC-SHA256 + отдельный service secret** для Phase 2 (миграция на mTLS/Ed25519 в Phase 4) | `TASK 2.4.3` |
| **ING-DEC-06** | Численные лимиты попыток и таймаутов по умолчанию (`worker_max_attempts=3`, `processing_timeout_s=180`, `lease_ttl_s=60`, `heartbeat_s=15`, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000`) | Принять как стартовый baseline (пересмотр по load-тестам Phase 4) | `TASK 2.4.3` / `2.4.4` |

Открытые решения верхнего уровня **`OD-006`**, **`OD-008` (XLSX)** и **`OD-014` (RLS)** данным документом **не** изменяются и остаются `OPEN`.

---

## 10. План поэтапной реализации (`TASK 2.4.1` – `TASK 2.4.6`)

| Этап | Название | Содержимое и изменяемые зоны | Зависит от | Критерии приёмки / проверки |
|---|---|---|---|---|
| **TASK 2.4.1** | **Ingestion Schema & Contracts Foundation** | Аддитивная миграция `0011` (`parquet_file_size_bytes`, `parquet_sha256`, `pending_parquet_storage_key`, lease/attempt/timing/parser колонки, выбранный статус `ING-DEC-01`); JSON Schema контрактов в `packages/contracts/schemas/` (`dataset_ingestion_requested.v1.json` и internal control DTOs); обновление `DatasetRegistryService` + `schemas.py` для раздельных raw/parquet метаданных и fenced-операций. | Approval `ING-DEC-01`, `ING-DEC-03` | `alembic upgrade/downgrade/upgrade` с реальными данными; unit + PG integration тесты на immutability raw metadata и `UNIQUE` индексы; старые тесты TASK 2.1–2.2 зелёные. |
| **TASK 2.4.2** | **Upload TX3 Outbox Producer & Dispatcher Routing** | Вставка `OutboxProducer.append_event()` (`dataset.ingestion.requested` v1.0) внутрь `UploadService` TX3; расширение `EVENT_TYPE_ROUTES` в `outbox_dispatcher/routing.py`; опционально `dead_lettered_at` / `max_attempts` (`ING-DEC-04`); audit `dataset.ingestion.requested`. | `TASK 2.4.1`, approval `ING-DEC-04` | Атомарность TX3 (откат `DatasetVersion` при `DuplicateOutboxEventError` и `OutboxPersistenceError`); dispatcher маршрутизирует и сериализует envelope; запрет произвольных `event_type`. |
| **TASK 2.4.3** | **Internal Ingestion Control & Artifact API** | Новый роутер/сервис в `apps/api` (`/internal/v1/ingestion/*`), service auth + HMAC capability tokens (`ING-DEC-05`), streaming `GET /raw`, streaming `PUT /parquet` с фиксацией `pending_parquet_storage_key` **до** `put_object()`, fenced `claim`/`heartbeat`/`status`/`complete`/`fail`, sanitized error allowlist, `audit_events`. | `TASK 2.4.1`, approval `ING-DEC-02`, `ING-DEC-05` | Тесты авторизации (отказ user JWT, чужого `attempt_id`, истёкшего токена), concurrent claim, stale lease token → `409 LEASE_LOST`, checksum mismatch, запрет перезаписи `READY`/`FAILED`, отсутствие утечки путей/сырых данных. |
| **TASK 2.4.4** | **Taskiq Ingestion Worker Integration** | Подключение `packages/tabular_processing` в `workers/taskiq_worker`; реализация `datasets.ingest_version` (streaming download → bounded temp file → `tabular_processing` → streaming `PUT /parquet` → `complete`/`fail`); heartbeat-цикл с отменой при потере lease; `wall-clock timeout` + graceful `SIGTERM`; классификация retryable vs non-retryable; обновление `ci.yml` для сборки `taskiq-worker`. | `TASK 2.4.2`, `TASK 2.4.3`, approval `ING-DEC-06` | Unit + worker тесты (no PG imports AST check, no FS mount); CSV→Parquet и Parquet validation; обработка `ProcessingErrorCode`, `TimeoutError`, потери lease во время работы; Result Backend содержит только metadata summary. |
| **TASK 2.4.5** | **Orphan Artifact Cleanup & Recovery Reaper** | Периодическая / вызываемая задача сверки истёкших `ingestion_lease_expires_at` и `pending_parquet_storage_key` (по паттерну `UploadService.reconcile_attempt()`): проверка, что ключ не используется ни в `parquet_storage_key`, ни в `raw_storage_key`; перевод зависших попыток в `failed` (при исчерпании `max_attempts`) или перепостановка нового `OutboxEvent` с `generation + 1`. | `TASK 2.4.3`, `TASK 2.4.4` | Integration тесты на все 10 сценариев отказа из `docs/49`: Redis down, Dispatcher crash, duplicate delivery, worker crash mid-CSV, worker crash after `PUT /parquet`, PG down, storage down, stale worker, deleted version, timeout. |
| **TASK 2.4.6** | **Full Linux CI E2E & Operational Verification** | Полный E2E тест в GitHub Actions (`Upload API → PG TX3 → Outbox Dispatcher → Redis Streams → Taskiq Worker → Internal API → Storage → PG final state`), проверка всех 9 событий/метрик, security-аудит логов и документации, подготовка к `TASK 2.5` (Data Profiling & Quality). | `TASK 2.4.1`–`2.4.5` | Все обязательные CI job'ы `ubuntu-24.04` зелёные; проверена воспроизводимость и отсутствие регрессий TASK 1.x–2.3.x. |
