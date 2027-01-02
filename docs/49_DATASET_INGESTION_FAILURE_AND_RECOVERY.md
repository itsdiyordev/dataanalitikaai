# Единый протокол повторов, восстановления и управления orphan-артефактами (TASK 2.4.0 — Remediated)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md` |
| **Задача** | `TASK 2.4.0 — Architecture Remediation & Unified Implementation Blueprint` |
| **Тип задачи** | **DESIGN-ONLY** (код, миграции и конфиги НЕ изменялись) |
| **Статус** | `REMEDIATED DESIGN — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `bf1c9838ef6e0065d527454053bc440511f293a6` |

---

## 1. Фундаментальный инвариант надёжности

Пайплайн работает со строго **`at-least-once`** семантикой (2PC между PG, Redis, HTTP и Storage невозможен).

**Главный инвариант (закрывает разрыв между тремя слоями повторов):**
> **PostgreSQL — единственный планировщик бизнес-повторов.**
> Redis PEL (`XAUTOCLAIM`) — **только** аварийный механизм восстановления при падении процесса воркера **до** `XACK`, а **не** таймер backoff.
> Воркер **НИКОГДА** не делает `XACK` для нетерминальной версии, пока в PostgreSQL не подтверждён либо (а) терминальный исход, либо (б) durable `OutboxEvent` следующей генерации, либо (в) живая аренда другого воркера (страхуемая `Reaper`).

---

## 2. Единый 3-уровневый протокол повторов и `XACK`

| Слой | Владелец | Роль | Параметры (baseline `ING-DEC-06`) |
|---|---|---|---|
| **Layer 1: Outbox → Redis** | `workers/outbox_dispatcher` | Доставка события в Redis Streams и задержка отложенных retry (`next_attempt_at`) | `base=5s`, `max=900s`, `jitter=±20%`, `lease=60s`, `renew=15s`, `max_attempts=20`, далее `dead_lettered_at` |
| **Layer 2: Redis PEL** | `ReliableRedisStreamBroker` (`XAUTOCLAIM`) | Восстановление сообщения только если воркер упал до `XACK` | `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000` (строго > `180s + 15s + 10s = 205s`), `recovery_interval=2s`, `lock_timeout=30s` |
| **Layer 3: Выполнение инжестинга** | `apps/api` (Internal API + Reaper) + `taskiq_worker` | Ограничение попыток, backoff, fencing, перевод в `failed` и публикация новой генерации в `outbox_events` | `max_attempts=3`, `max_total_generations=10`, `lease_ttl=60s`, `heartbeat=15s`, `processing_timeout=180s`, backoff `15s → 60s → 240s` (±20%) |

### 2.1. Таблица решений: состояние, `XACK` и планирование следующей попытки

| Ситуация / ответ Internal API | Кто планирует повтор | Что пишется в PG (`next_attempt_at` / `outbox_events`) | Действие воркера с Redis (`XACK`) |
|---|---|---|---|
| **`200 claimed` → `POST /complete` (`200 processed`)** | Никто (успех) | `status='processed'`, `parquet_*`, `artifact=committed`, audit | **`XACK`** |
| **`200 claimed` → `POST /fail` (non-retryable / лимит исчерпан)** | Никто (терминал) | `status='failed'`, `error_code`, `staging→pending_delete`, audit | **`XACK`** |
| **`200 claimed` → `POST /fail` (retryable, лимит НЕ исчерпан)** | **`apps/api` в той же TX** | `status='uploaded'`, `ingestion_next_attempt_at=T`, `generation+=1`, **INSERT `outbox_events(gen, next_attempt_at=T)`** | **`XACK`** *(безопасно: `gen` уже durable в PG!)* |
| **`200 already_terminal`** (`processed`/`profiling`/`ready`/`failed`/`deleted`) | Никто | Без изменений | **`XACK`** |
| **`409 LEASE_BUSY`** (другой живой воркер держит аренду) | **`Reaper`** (если живой воркер умрёт) + собственный PEL живого воркера | Без изменений (аренда активна) | **`XACK`** *(только при работающем `Reaper` в составе `TASK 2.4`; дубль не нужен в PEL!)* |
| **`409 BACKOFF_ACTIVE`** (пришёл дубль при активном `ingestion_next_attempt_at > now`) | Уже запланирован в `outbox_events` | Сервер проверяет наличие неопубликованного `outbox_events` для `dataset_version_id`; если отсутствует — **атомарно вставляет** `gen+1` с `next_attempt_at=ingestion_next_attempt_at`! | **`XACK`** *(только после `retry_event_scheduled=true` в ответе!)* |
| **`409 ATTEMPT_LIMIT_EXCEEDED`** | Никто (терминал) | `status='failed'`, `error_code='ATTEMPT_LIMIT_EXCEEDED'`, audit | **`XACK`** |
| **`409 LEASE_LOST`** в ходе `heartbeat`/`status`/`parquet`/`complete`/`fail` | Новый владелец lease либо `Reaper` | Без перезаписи новой попытки; temp-файлы удалены | **`XACK`** |
| **Сетевой сбой / `503` на `POST /attempts/claim`** | Redis PEL (`XAUTOCLAIM`) | Ничего (PG/API недоступны) | **НЕ `XACK`** *(остаётся в PEL!)* |
| **Сетевой сбой / `503` на `POST /complete` или `POST /fail` после работы** | Ограниченный in-process retry (3x с тем же `lease_token`) → иначе `XAUTOCLAIM` / `Reaper` | Если `complete` успел закоммититься — повтор вернёт `200 idempotent_replay` | `XACK` только при `200`/`409 LEASE_LOST`; иначе **НЕ `XACK`** |
| **Воркер упал / `SIGKILL` / `SIGTERM` без ответа от `/fail`** | Redis PEL (`XAUTOCLAIM` через `300s`) **И** PG `Reaper` (после `lease_ttl=60s` + grace) | `Reaper` проверяет `ingestion_lease_expires_at <= now` и создаёт `gen+1` (или `failed` при лимите) | Не отправлено (упал) |
| **Битый JSON / poison message (`TransportEnvelopeV1` невалиден)** | Никто (невалидное сообщение) | Без изменений; warning без payload | **`XACK`** |

> [!TIP]
> **Доказательство отсутствия «застрявших» версий:**
> Каждая нетерминальная версия (`uploaded`, `validating`, `converting`) находится ровно в одном из 3 состояний:
> 1. Есть неопубликованная (или ещё не обработанная) строка в `outbox_events` (`dead_lettered_at IS NULL`) → доставит `outbox_dispatcher`.
> 2. Есть живая аренда (`ingestion_lease_expires_at > clock_timestamp()`) → завершит воркер или истечёт аренда.
> 3. Нет живой аренды и нет активного события (например, потеря Redis AOF в окне 1 сек или dead-letter) → **подберёт `Reaper`** (создаст `recovery_requeue` с `generation + 1`, пока `ingestion_generation_count < max_total_generations`, иначе терминально `failed`!).

**Небольшое уточнение к `OutboxProducer` (`TASK 2.4`):** чтобы `POST /fail` мог поставить отложенный retry с `next_attempt_at` в будущем, `OutboxEventEnvelope` / `OutboxProducer.append_event()` получает **опциональное** поле `available_at: datetime | None = None` (по умолчанию `created_at` — полная обратная совместимость со всеми существующими вызывателями!).

---

## 3. Единственная выбранная стратегия orphan Parquet-артефактов

Вместо двух альтернатив для `TASK 2.4` выбирается **одна** строгая стратегия: **таблица `dataset_ingestion_artifacts`**.

### 3.1. Обоснование (почему НЕ одна колонка `pending_parquet_storage_key`)
При одной колонке падение воркера №1 после `PUT /parquet` (`K1`) с последующим сбоем `StorageBackend.delete_object(K1)` блокирует попытку №2 (воркер №2 не может записать `K2`, не потеряв единственную ссылку на `K1`).

### 3.2. Схема `dataset_ingestion_artifacts` (миграция `0011`)

| Колонка | Тип | Ограничения / смысл |
|---|---|---|
| `id` | `UUID` PK | Идентификатор артефакта |
| `dataset_version_id` | `UUID` **NULL** | `FK -> dataset_versions.id ON DELETE SET NULL` *(сохраняет ключ для очистки даже после hard delete датасета!)* |
| `workspace_id` | `UUID` NOT NULL | Логический скоуп (без `CASCADE`, чтобы ключ не пропал) |
| `storage_key` | `VARCHAR(512)` UNIQUE NOT NULL | Непрозрачный UUID-ключ `StorageObjectKey` |
| `artifact_kind` | `VARCHAR(32)` NOT NULL | `CHECK IN ('parquet_normalized')` |
| `attempt_lease_token` | `UUID` NOT NULL | Fencing-токен создавшей попытки |
| `status` | `VARCHAR(32)` NOT NULL | `CHECK IN ('staging','committed','pending_delete','deleted')` |
| `sha256` | `VARCHAR(64)` NULL | Hex64 (заполняется после успешного `put_object`) |
| `size_bytes` | `BIGINT` NULL | `>= 0` (заполняется после успешного `put_object`) |
| `delete_attempt_count` | `INTEGER` NOT NULL DEFAULT `0` | Счётчик попыток очистки reaper'ом |
| `last_error_code` | `VARCHAR(64)` NULL | Код последней ошибки удаления |
| `created_at` / `updated_at` | `TIMESTAMPTZ` NOT NULL | `clock_timestamp()` / `now()` |

**Индексы:** `ix_ingestion_artifacts_cleanup` на `(status, updated_at) WHERE status IN ('staging', 'pending_delete')`, `ix_ingestion_artifacts_version` на `(dataset_version_id, status)`.

### 3.3. Поведение для всех 9 граничных случаев

| Сценарий | Последовательность TX и Storage | Результат |
|---|---|---|
| **Падение воркера до `put_object`** | TX A записала `K1 (staging)`. Процесс упал до `os.link()`. | При истечении lease `Reaper` переводит `K1 → pending_delete`, вызывает `storage.exists(K1)` (`False`) → `K1 = deleted`. |
| **Падение воркера после `put_object`** | `K1` уже в Storage (`staging`). TX B не успела или прошла. | Новый воркер пишет **новый** `K2 (staging)` (ссылка на `K1` не теряется!). При `complete` (`K2`) строка `K1` автоматически переводится в `pending_delete` и чистится reaper'ом. |
| **Падение воркера до `POST /complete`** | То же — `K1` сохраняется как `staging` до завершения попытки №2 или `failed`. | Никакой потери ссылки и никакой блокировки повторов. |
| **Истечение lease** | `Reaper` находит просроченные `staging`-артефакты (чей `dataset_versions.ingestion_lease_owner != attempt_lease_token` либо аренда истекла) и переводит в `pending_delete`. | Безопасная асинхронная очистка. |
| **Новая попытка воркера** | Создаёт свой UUID `K2`, никогда не перезаписывает строку `K1`. | Полная изоляция попыток. |
| **Сбой Storage при очистке** | `delete_object(K1)` падает → `Reaper` оставляет `status='pending_delete'`, увеличивает `delete_attempt_count`, пишет `last_error_code`. | Повтор на следующем цикле очистки. |
| **Удаление датасета (`soft` или `hard`)** | В **той же TX** удаления: `raw_storage_key`, `parquet_storage_key` (дедуплицированные!) и все `staging`/`committed` строки `dataset_ingestion_artifacts` ставятся в `pending_delete` (`dataset_version_id` становится `NULL` при `ON DELETE SET NULL`). | **Ни один** файл не теряется при `CASCADE DELETE`. |
| **Общий ключ raw/Parquet (`ING-DEC-03`)** | Перед `delete_object(K)` `Reaper` проверяет `NOT EXISTS (SELECT 1 FROM dataset_versions WHERE raw_storage_key = K OR parquet_storage_key = K)` и `NOT EXISTS (... dataset_ingestion_artifacts WHERE storage_key = K AND status IN ('staging','committed'))`. | Общий объект **никогда** не удаляется преждевременно и удаляется ровно один раз при удалении версии. |
| **Устаревший воркер пытается удалить артефакт** | У воркера **нет** `DELETE`-эндпоинта и **нет** FS-доступа! Удаление выполняет **только** `Reaper` по состоянию PG. | Архитектурно невозможно удалить файл новой попытки. |

---

## 4. Матрица 10 обязательных сценариев отказа

| № | Сценарий | Обнаружение | Восстановление | Потеря / дубль? |
|---|---|---|---|---|
| **1** | **Redis недоступен после PG TX3** | `broker.kick()` → `AMBIGUOUS_FAILURE` | `outbox_dispatcher` повторяет с backoff `5s..900s` (до `max_attempts=20`, затем `dead_lettered_at`). | Нет |
| **2** | **Падение dispatcher после `XADD`, до `mark_published`** | Истекает `outbox_events.lease_expires_at` | Повторная публикация с тем же `outbox_event_id`; дубль гасится `already_terminal`/`lease_busy`. | Нет |
| **3** | **Дублирующая доставка события** | `POST /attempts/claim` под `FOR UPDATE` | Таблица 2.1 (`already_terminal`, `lease_busy`, `backoff_active` → `XACK`). | Нет |
| **4** | **Падение воркера во время CSV** | Нет `heartbeat` → истекает `lease_ttl=60s` | `Reaper` (`recovery_requeue`) **и** `XAUTOCLAIM` (`300s`); новый `lease_token`, `attempt+1`. | Нет |
| **5** | **Падение воркера после `PUT /parquet`, до `complete`** | Нет `heartbeat` → истекает `lease_ttl=60s` | `K1` остаётся в `dataset_ingestion_artifacts`; новая попытка пишет `K2`; `K1 → pending_delete`. | Нет |
| **6** | **PG недоступен при переходе состояния** | HTTP `503`/timeout | На `claim`: не `XACK`; на `heartbeat`: self-fencing (отмена парсера до истечения lease); на `complete`: повтор с тем же токеном (`idempotent_replay`). | Нет |
| **7** | **Storage недоступен при чтении/записи** | `503 STORAGE_READ_FAILED` / `STORAGE_WRITE_FAILED` | `POST /fail (retryable=true)` → PG retry `OutboxEvent` с backoff; `pending_delete` ждёт возврата Storage. | Нет |
| **8** | **Устаревший воркер перезаписывает новую попытку** | `WHERE ingestion_lease_owner = :token` → 0 rows | `409 LEASE_LOST`; воркер чистит только свой temp-файл и делает `XACK`. | Нет |
| **9** | **Датасет/версия удалены или недоступны** | `404` или `datasets.status == 'deleted'` | `already_terminal` → `XACK`; `Reaper` удаляет ключи через `pending_delete`. | Нет |
| **10** | **Таймаут выполнения (`180s`) / `SIGTERM`** | `asyncio.wait_for` / shutdown handler | Очистка temp-файлов, best-effort `POST /fail (PROCESSING_TIMEOUT / WORKER_SHUTDOWN, retryable=true)` + `XACK`; иначе истечение lease + `Reaper`/`XAUTOCLAIM`. | Нет |

---

## 5. Карта владения транзакциями

| Операция | Владелец TX | Блокировки | Внешний I/O внутри TX | Длительность |
|---|---|---|---|---|
| **Upload Stage 3 (`TX3`)** | `DatasetUploadService` | `FOR UPDATE` на `upload_idempotency_keys`, `datasets`; `INSERT` `dataset_versions` + `outbox_events` | **НЕТ** | < 20 мс |
| **Outbox dispatcher ops** | `OutboxClaimRepository` | `FOR UPDATE SKIP LOCKED` на `outbox_events` | **НЕТ** | < 20 мс |
| **Internal `claim`** | Ingestion Service | `FOR UPDATE` на `dataset_versions` | **НЕТ** | < 15 мс |
| **Internal `heartbeat`** | Ingestion Service | Точечный `UPDATE` по `ingestion_lease_owner` | **НЕТ** | < 10 мс |
| **Internal `raw`** | Ingestion Service | Короткий read-check до стриминга | `open_read()` **вне TX** | TX < 10 мс |
| **Internal `status`** | Ingestion Service | `FOR UPDATE` на `dataset_versions` | **НЕТ** | < 10 мс |
| **Internal `parquet`** | Ingestion Service | TX A (`INSERT staging`); TX B (`sha256`/`size` или `pending_delete`) | `put_object()` **вне TX** | TX A/B < 15 мс |
| **Internal `complete`** | Ingestion Service | `FOR UPDATE` на `dataset_versions` + update `dataset_ingestion_artifacts` + `AuditService` | **НЕТ** | < 25 мс |
| **Internal `fail`** | Ingestion Service | `FOR UPDATE` на `dataset_versions` + `staging→pending_delete` + `OutboxProducer` (retry) / `AuditService` (terminal) | **НЕТ** | < 25 мс |
| **Reaper (leases, stuck `uploaded`, `pending_delete`)** | `apps/api` Reaper | `FOR UPDATE SKIP LOCKED` по 1 строке | `delete_object()` **вне TX** | TX < 20 мс |

---

## 6. Восстановление после рестартов

- **PostgreSQL:** пулы переподключаются; воркеры выполняют self-fencing при потере `heartbeat`; dispatcher возобновляет опрос.
- **Redis (AOF `everysec`):** в худшем случае потери последних 1 сек сообщений `Reaper` находит `dataset_versions` со `status='uploaded'`, без активной аренды и без неопубликованного `outbox_events` старше порога (например, 5 мин), и ставит `recovery_requeue` (`generation + 1`).
- **`outbox_dispatcher`:** `SIGTERM` останавливает новые batch; незавершённые lease истекают за `60s`.
- **`taskiq_worker`:** `SIGTERM` запускает graceful drain (`15s`), best-effort `POST /fail(WORKER_SHUTDOWN)` и очистку temp-файлов; иначе `Reaper`/`XAUTOCLAIM`.
- **`apps/api`:** все TX короткие; прерванный `PUT /parquet` восстанавливается через `dataset_ingestion_artifacts`.
