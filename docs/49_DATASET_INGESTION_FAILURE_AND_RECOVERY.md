# Протокол повторов, атомарный Reaper, генерации и orphan-артефакты (TASK 2.4.0 — Final Baseline)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md` |
| **Задача** | `TASK 2.4.0 — Final Architecture Remediation` |
| **Тип задачи** | Нормативная спецификация, реализованная в `TASK 2.4` |
| **Статус** | `APPROVED & IMPLEMENTED` (`ING-DEC-01`–`ING-DEC-06` утверждены; см. `docs/15` §7 и `docs/51`) |
| **Базовый коммит (`main`)** | `dc8e4c0335ab1d77de5d7b86d30dbb2485760094` |

---

## 1. Фундаментальный инвариант надёжности

Семантика системы — строго **`at-least-once`**.
- **PostgreSQL** (`dataset_versions.ingestion_next_attempt_at` + `outbox_events.next_attempt_at` через `available_at`) — **единственный** планировщик бизнес-повторов.
- **Redis PEL (`XAUTOCLAIM`)** — исключительно аварийный механизм восстановления при падении воркера до `XACK` или временной недоступности API/Redis.
- **Fail-closed replay protection** — если Redis недоступен на `claim`, API возвращает `503 REPLAY_PROTECTION_UNAVAILABLE`, а воркер **не** отправляет `XACK` (без fallback на PG).

---

## 2. Единый 3-уровневый протокол повторов и `XACK`

| Слой | Владелец | Роль | Параметры (`ING-DEC-06`) |
|---|---|---|---|
| **Layer 1: Outbox → Redis** | `workers/outbox_dispatcher` | Доставка `dataset.ingestion.requested` и соблюдение `outbox_events.next_attempt_at` | `base=5s`, `max=900s`, `jitter=±20%`, `lease=60s`, `renew=15s`, `max_attempts=20`, далее `dead_lettered_at` |
| **Layer 2: Redis PEL** | `ReliableRedisStreamBroker` (`XAUTOCLAIM`) | Аварийное восстановление неакнутого сообщения | `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000` (строго > `180+15+10=205s`), `recovery_interval=2s`, `lock_timeout=30s` |
| **Layer 3: Выполнение инжестинга** | `apps/api` (Internal API + Reaper) + `taskiq_worker` | Ограничение попыток/генераций, backoff, fencing, durable `OutboxEvent(available_at)` | `max_attempts=3`, `max_total_generations=10`, `lease_ttl=60s`, `heartbeat=15s`, `processing_timeout=180s`, backoff `15s → 60s → 240s` (±20%) |

### 2.1. Таблица решений по ответам Internal API и `XACK`

| Ответ / ситуация | Кто отвечает за повтор | Состояние PG | Действие `XACK` |
|---|---|---|---|
| **`200 claimed` → `complete` (`200`, `false` или `idempotent_replay: true`)** | Никто | `processed`, `ingestion_completed_*`, `lease=NULL` | **`XACK`** |
| **`200 claimed` → `fail` (non-retryable или лимит исчерпан)** | Никто | `failed`, `error_code`, `staging→pending_delete` | **`XACK`** |
| **`200 claimed` → `fail` (retryable, лимиты OK)** | `apps/api` в той же TX | `uploaded`, `ingestion_generation_count+=1`, `ingestion_next_attempt_at=T`, **INSERT `outbox_events(available_at=T)`** | **`XACK`** *(durable `gen` уже в PG!)* |
| **`200 already_terminal`** | Никто | Без изменений | **`XACK`** |
| **`200 skipped_stale_generation`** (`gen < dv.ingestion_generation_count`) | Уже созданная новая генерация | Без изменений | **`XACK`** |
| **`409 LEASE_BUSY`** (другой живой воркер) | Живой воркер / `Reaper` | Без изменений | **`XACK`** |
| **`409 BACKOFF_ACTIVE`** | Существующий (или атомарно досозданный!) `OutboxEvent` с `available_at=ingestion_next_attempt_at` | Проверено/создано `retry_event_scheduled=true` | **`XACK`** |
| **`409 ATTEMPT_LIMIT_EXCEEDED` / `GENERATION_LIMIT_EXCEEDED`** | Никто | Терминальный `failed` | **`XACK`** |
| **`409 LEASE_LOST` / `ATTEMPT_MISMATCH` / `VERSION_ALREADY_FAILED` / `COMPLETION_PAYLOAD_MISMATCH`** | Новый владелец lease / терминал | Без перезаписи | **`XACK`** |
| **`503 REPLAY_PROTECTION_UNAVAILABLE` / `503 DB_UNAVAILABLE` / timeout на `claim`** | Redis PEL (`XAUTOCLAIM`) | Без изменений | **НЕ `XACK`** |
| **`503`/timeout на `complete` после работы** | До 3x in-process повторов с тем же capability token (пока не истёк `exp`, сработает durable replay!) → иначе `XAUTOCLAIM` / `Reaper` | Если 1-й закоммитился — 2-й получит `200 idempotent_replay` | `XACK` только при `200` или `409`; иначе **НЕ `XACK`** |
| **Воркер `SIGKILL` / `SIGTERM` без `/fail`** | `Reaper` (`lease_ttl=60s` + grace) + `XAUTOCLAIM` (`300s`) | `Reaper` выпускает `recovery_requeue` | Не отправлено |
| **Невалидный `TransportEnvelopeV1` (poison message)** | Никто | Без изменений | **`XACK`** |

---

## 3. Модель генераций и различение событий

- **`generation`** (в `payload` и `idempotency_key = dataset_ingestion_requested:v1:{dataset_version_id}:{generation}`): уникальный монотонный номер Outbox-события для версии.
- **`dataset_versions.ingestion_generation_count`** (`NOT NULL DEFAULT 1`, `CHECK >= 1`): авторитетный durable-счётчик последней выделенной генерации (первичная загрузка = `1`).
- **`dataset_versions.ingestion_attempt_count`** (`NOT NULL DEFAULT 0`, `CHECK >= 0`): счётчик фактических захватов воркером (`POST /claim → 200 claimed`).
- **Жёсткие лимиты в PostgreSQL (не в памяти воркера):** `INGESTION_MAX_ATTEMPTS = 3`, `INGESTION_MAX_TOTAL_GENERATIONS = 10`. Превышение любого из них переводит версию в терминальный `failed`.
- **Инвариант `idempotency_key`:** уникальность обеспечивается существующим частичным уникальным индексом `uq_outbox_events_idempotency_key` в `public.outbox_events`.

### Как система различает 6 состояний события

| Состояние | Критерий определения в PG (под `FOR UPDATE` на `dataset_versions`) | Реакция |
|---|---|---|
| **1. Устаревшее событие** | `request.generation < dv.ingestion_generation_count` | `200 skipped_stale_generation` → `XACK` |
| **2. Легитимный будущий retry** | `dv.status == 'uploaded'` AND `dv.ingestion_lease_owner IS NULL` AND `dv.ingestion_next_attempt_at > clock_timestamp()` | `409 BACKOFF_ACTIVE` (под lock проверяется/создаётся Outbox-событие на `available_at = dv.ingestion_next_attempt_at`) → `XACK` |
| **3. Событие в работе** | `dv.ingestion_lease_owner IS NOT NULL` AND `dv.ingestion_lease_expires_at > clock_timestamp()` | `409 LEASE_BUSY` → `XACK` |
| **4. Событие уже опубликовано в Redis, ожидает воркера** | `outbox.published_at IS NOT NULL` AND `clock_timestamp() - outbox.published_at < REAPER_STUCK_UPLOADED_GRACE_SECONDS (300s)` AND `dv.ingestion_lease_owner IS NULL` | `Reaper` ждёт (не создаёт дубль) |
| **5. Событие потеряно после публикации (напр. крах Redis AOF)** | `dv.status == 'uploaded'` AND `dv.ingestion_lease_owner IS NULL` AND нет неопубликованного `outbox` AND `(dv.ingestion_next_attempt_at IS NULL OR <= now)` AND прошло `>= 300s` с `coalesce(last_published_at, dv.created_at)` | `Reaper` создаёт `recovery_requeue` (`generation + 1`, `available_at = now`) |
| **6. Истёкшая аренда / dead-lettered outbox** | `(dv.ingestion_lease_expires_at <= clock_timestamp())` ИЛИ последнее `outbox` имеет `dead_lettered_at IS NOT NULL` без нового активного события | `Reaper` переводит `staging→pending_delete`, создаёт `recovery_requeue` (`generation + 1`) либо терминально `failed` при лимите |

---

## 4. Атомарный протокол `POST /fail`, `Reaper` и конкурентности

### 4.1. Канонический порядок блокировок (исключает deadlock)
1. `datasets` *(только при создании версии или удалении датасета; иначе read-check после или без блокировки)*.
2. **`dataset_versions`** (`SELECT ... FOR UPDATE`; в `Reaper` — **`FOR UPDATE SKIP LOCKED`**).
3. `dataset_ingestion_artifacts` *(при нескольких строках — `ORDER BY id ASC`)*.
4. `outbox_events` (`INSERT` с `uq_outbox_events_idempotency_key`; **запрещено** блокировать `outbox_events` до `dataset_versions`!).

### 4.2. Протокол A — `POST /fail` (retryable)
1. `SELECT ... FOR UPDATE` на `dataset_versions`.
2. Если `status` терминальный или `ingestion_lease_owner != claims.lease_token` → `409 LEASE_LOST` (rollback).
3. Все `staging`-артефакты с `attempt_lease_token = claims.lease_token` → `pending_delete`.
4. При `not retryable` (вкл. принудительное переопределение для `is_user_error=True`) ИЛИ `ingestion_attempt_count >= max_attempts` ИЛИ `ingestion_generation_count >= max_total_generations`:
   - `status='failed'`, `error_code`, `ingestion_completed_at=clock_timestamp()`, очистка lease/`ingestion_next_attempt_at`, `AuditService.record_event("dataset.ingestion.failed")` → `COMMIT`.
5. Иначе:
   - `next_gen = dv.ingestion_generation_count + 1`
   - `retry_at = clock_timestamp() + backoff(dv.ingestion_attempt_count)` (с jitter ±20%)
   - `dv.status='uploaded'`, `dv.ingestion_generation_count=next_gen`, `dv.ingestion_next_attempt_at=retry_at`, `dv.ingestion_last_error_code=error_code`, `dv.ingestion_lease_owner=NULL`, `dv.ingestion_lease_expires_at=NULL`
   - `OutboxProducer.append_event(session, OutboxEventEnvelope(..., idempotency_key=f"dataset_ingestion_requested:v1:{dv.id}:{next_gen}", available_at=retry_at, payload={..., "generation": next_gen, "attempt_reason": "transient_retry"}))`
   - `COMMIT` (все изменения атомарны!).

### 4.3. Протокол B — `Reaper` recovery
1. Выбор кандидатов батчем по `1` строке через `SELECT ... FROM dataset_versions WHERE status IN ('uploaded','validating','converting') AND ... ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1`.
2. Повторная проверка под блокировкой:
   - `datasets.status != 'deleted'` (если удалён → терминально пропустить, поставить ключи в `pending_delete`).
   - `dv.status` нетерминальный.
   - Нет активной аренды (`ingestion_lease_expires_at IS NULL OR ingestion_lease_expires_at <= clock_timestamp()`).
   - Нет неопубликованного не-dead-lettered события: `NOT EXISTS (SELECT 1 FROM outbox_events WHERE aggregate_type='dataset_version' AND aggregate_id=dv.id AND published_at IS NULL AND dead_lettered_at IS NULL)`.
   - Соблюдён grace period для опубликованного события (`300s`) и не идёт будущий `ingestion_next_attempt_at > clock_timestamp()`.
3. Все `staging`-артефакты версии (чей `attempt_lease_token != active lease`) → `pending_delete`.
4. Проверка лимитов:
   - Если `ingestion_attempt_count >= max_attempts` OR `ingestion_generation_count >= max_total_generations` → `status='failed'`, `error_code` (`ATTEMPT_LIMIT_EXCEEDED` / `GENERATION_LIMIT_EXCEEDED`), `AuditService.record_event("dataset.ingestion.failed")` → `COMMIT`.
   - Иначе `next_gen = dv.ingestion_generation_count + 1`, `status='uploaded'`, `ingestion_generation_count=next_gen`, очистка просроченного lease, `OutboxProducer.append_event(..., available_at=clock_timestamp(), idempotency_key=...:{next_gen}, attempt_reason='recovery_requeue')` → `COMMIT`.

### 4.4. Протокол C — Гонка `POST /fail` и `Reaper` (и двух экземпляров `Reaper`)
- Оба берут `FOR UPDATE` на одну и ту же строку `dataset_versions` (`Reaper` с `SKIP LOCKED` мгновенно пропускает занятую строку — нулевая блокировка API!).
- **Если победил `POST /fail`:** он атомарно ставит `uploaded` + `ingestion_next_attempt_at` + новое `outbox_events(gen=N)`. Следующий проход `Reaper` видит pending `outbox_events` → пропускает строку.
- **Если победил `Reaper`:** он очищает просроченный lease и создаёт `gen=N`. Опоздавший `POST /fail` со старым `lease_token` видит несовпадение → возвращает `409 LEASE_LOST` и ничего не меняет.
- **При `DuplicateOutboxEventError` или любой ошибке БД:** вся транзакция откатывается (и `ingestion_generation_count`, и `status`, и `outbox_events` остаются в исходном состоянии); следующий цикл `Reaper` безопасно повторяет попытку.

### 4.5. Протокол D — Точное поведение `409 BACKOFF_ACTIVE` и гарантия commit-before-raise
- Возвращается `claim`, когда `dv.status == 'uploaded'`, `dv.ingestion_lease_owner IS NULL` и `dv.ingestion_next_attempt_at > clock_timestamp()`.
- Под той же блокировкой `FOR UPDATE` сервер проверяет `EXISTS` неопубликованного не-dead-lettered события для `dv.id` и возвращает внутренний результат `_ClaimTxOutcome` **после** коммита транзакции:
  - Если есть → commit (read-only), затем `409 BACKOFF_ACTIVE`.
  - Если отсутствует (потеряно/dead-lettered) и `ingestion_generation_count < max_total_generations` → атомарно вставляет `next_gen` с `available_at = dv.ingestion_next_attempt_at`, увеличивает `ingestion_generation_count`, **коммитит транзакцию**, затем возвращает `409 BACKOFF_ACTIVE`.
  - Если лимит генераций исчерпан → переводит в терминальный `failed` (`GENERATION_LIMIT_EXCEEDED`), **коммитит транзакцию**, затем возвращает `409 GENERATION_LIMIT_EXCEEDED`.
- Аналогично при `ingestion_attempt_count >= max_attempts` терминальный переход в `failed` (`ATTEMPT_LIMIT_EXCEEDED`) **коммитится до** возбуждения `409 ATTEMPT_LIMIT_EXCEEDED`. При ошибке БД до коммита откатывается вся транзакция целиком (`503 DB_UNAVAILABLE`).

---

## 5. Единственная стратегия orphan Parquet-артефактов (`dataset_ingestion_artifacts`)

| Колонка | Тип | Ограничения / смысл |
|---|---|---|
| `id` | `UUID` PK | Идентификатор артефакта |
| `dataset_version_id` | `UUID` **NULL** | `FK -> dataset_versions.id ON DELETE SET NULL` (сохраняет ключ при hard delete датасета!) |
| `workspace_id` | `UUID` NOT NULL | Логический скоуп (без `CASCADE`) |
| `storage_key` | `VARCHAR(512)` UNIQUE NOT NULL | Непрозрачный UUID-ключ |
| `artifact_kind` | `VARCHAR(32)` NOT NULL | `CHECK IN ('parquet_normalized')` |
| `attempt_lease_token` | `UUID` NOT NULL | Fencing-токен создавшей попытки |
| `status` | `VARCHAR(32)` NOT NULL | `CHECK IN ('staging','committed','pending_delete','deleted')` |
| `sha256` / `size_bytes` | `VARCHAR(64)` / `BIGINT` NULL | Заполняются после успешного `put_object` |
| `delete_attempt_count` | `INTEGER` NOT NULL DEFAULT `0` | Счётчик попыток удаления |
| `last_error_code` | `VARCHAR(64)` NULL | Код последней ошибки удаления |
| `created_at` / `updated_at` | `TIMESTAMPTZ` NOT NULL | `clock_timestamp()` / `now()` |

**Индексы:** `ix_ingestion_artifacts_cleanup` `(status, updated_at) WHERE status IN ('staging', 'pending_delete')`, `ix_ingestion_artifacts_version` `(dataset_version_id, status)`.

**Гарантии (9 граничных случаев):**
- До `put_object()` строка создаётся в `staging` (TX A) — падение до/после `os.link()` или до `complete` никогда не теряет ссылку.
- При потере lease в TX B (`stage_parquet_artifact()`) статус `pending_delete` и `last_error_code='LEASE_LOST'` **коммитятся до** возбуждения `IngestionLeaseLostError` (`409 LEASE_LOST`), исключая откат пометки очистки.
- `IngestionReaper` выполняет bounded scan orphan `staging`-артефактов (`_park_one_orphan_staging_artifact`) в каноническом порядке блокировок (`dataset_versions -> dataset_ingestion_artifacts`, `FOR UPDATE SKIP LOCKED`), безопасно переводя в `pending_delete` артефакты с:
  1. `dataset_version_id IS NULL` (после удаления версии и FK `ON DELETE SET NULL`, `ORPHAN_VERSION_DELETED`);
  2. терминальной версией (`processed`/`profiling`/`ready`/`failed`) или удалённым датасетом (`ORPHAN_VERSION_TERMINAL`);
  3. отсутствующей, истёкшей или чужой арендой (`dv.ingestion_lease_owner <> a.attempt_lease_token`, `ORPHAN_LEASE_LOST`).
  **Активный `staging`-артефакт живого воркера никогда не затрагивается.**
- Если объект в `StorageBackend` уже отсутствует (`delete_object()` → `False`), `Reaper` идемпотентно переводит строку в терминальный `status='deleted'` с `last_error_code='ALREADY_MISSING'`. Финальный `UPDATE` ограничен условием `status = 'pending_delete'` и использует `RETURNING id`, гарантируя единственный логический переход в `deleted` даже при одновременной работе нескольких экземпляров `IngestionReaper`.
- **Точная гарантия физического удаления:** дизайн намеренно допускает идемпотентные параллельные вызовы `StorageBackend.delete_object()` вне транзакции БД (в сценарии `B4-B` детерминированно подтверждены `2` вызова `delete_object()` при `1` переходе БД в `deleted`). На Windows NTFS `LocalFilesystemStorageBackend` безопасно обрабатывает одновременный `DELETE_PENDING` unlink (`FileNotFoundError` / `PermissionError` при исчезнувшем файле). Физическое удаление **не** заявляется как strictly-once I/O.
- Новая попытка создаёт новый `K2`, не перезаписывая `K1`.
- `POST /complete` ставит выбранный `artifact_id` в `committed`, остальные `staging` версии → `pending_delete`.
- Устаревший воркер не имеет `DELETE` API и FS-доступа — физически не может удалить `K2`.
- При сбое `StorageBackend.delete_object()` строка остаётся в `pending_delete` с `delete_attempt_count += 1`.
- При удалении датасета (`soft`/`hard`) дедуплицированные ключи (`raw_storage_key`, `parquet_storage_key` и все `staging`/`committed`) ставятся в `pending_delete` в одной TX (`ON DELETE SET NULL`).
- **Общий ключ (`ING-DEC-03` zero-copy):** перед `delete_object(K)` `Reaper` обязан проверить отсутствие `K` в `dataset_versions.raw_storage_key`, `dataset_versions.parquet_storage_key` и `dataset_ingestion_artifacts(staging|committed)`.

---

## 6. Матрица 10 обязательных сценариев отказа

| № | Сценарий | Обнаружение | Восстановление |
|---|---|---|---|
| **1** | Redis недоступен после PG TX3 | `broker.kick()` → `AMBIGUOUS_FAILURE` | `outbox_dispatcher` повторяет (`5s..900s`, до `max_attempts=20`, затем `dead_lettered_at`). |
| **2** | Падение dispatcher после `XADD`, до `mark_published` | Истекает lease dispatcher | Повторная публикация с тем же `outbox_event_id`; дубль гасится `already_terminal`/`skipped_stale_generation`/`LEASE_BUSY`. |
| **3** | Дублирующая доставка события | `claim` под `FOR UPDATE` | Таблица 2.1 → безопасный `XACK`. |
| **4** | Падение воркера во время CSV | Нет `heartbeat` → истекает `lease_ttl=60s` | `Reaper` + `XAUTOCLAIM`; новый `lease_token`, `attempt+1`. |
| **5** | Падение воркера после `PUT /parquet`, до `complete` | Нет `heartbeat` → истекает `lease_ttl=60s` | `K1` остаётся в `dataset_ingestion_artifacts`; новая попытка пишет `K2`; `K1 → pending_delete`. |
| **6** | PG недоступен при переходе состояния | HTTP `503`/timeout | На `claim`: не `XACK`; на `heartbeat`: self-fencing; на `complete`: повтор до `exp` (`200 idempotent_replay`). |
| **7** | Storage недоступен при чтении/записи | `503 STORAGE_*_FAILED` | `POST /fail (retryable=true)` → атомарный `OutboxEvent(available_at)`; `pending_delete` ждёт возврата Storage. |
| **8** | Устаревший воркер перезаписывает новую попытку | Проверка `lease_token` / `ingestion_completed_*` | `409 LEASE_LOST` / `409 ATTEMPT_MISMATCH`; воркер чистит только свой temp и делает `XACK`. |
| **9** | Датасет/версия удалены или недоступны | `404` / `datasets.status == 'deleted'` | `already_terminal` → `XACK`; `Reaper` удаляет ключи через `pending_delete`. |
| **10** | Таймаут `180s` / `SIGTERM` | `asyncio.wait_for` / shutdown handler | Чистка temp, best-effort `POST /fail (PROCESSING_TIMEOUT / WORKER_SHUTDOWN, retryable=true)` + `XACK`; иначе `Reaper`/`XAUTOCLAIM`. |

---

## 7. Карта владения транзакциями

| Операция | Владелец TX | Блокировки (канонический порядок) | Внешний I/O в TX? |
|---|---|---|---|
| **Upload TX3** | `DatasetUploadService` | `upload_idempotency_keys` → `datasets` → `INSERT dataset_versions` + `outbox_events(available_at=None)` | НЕТ |
| **Outbox dispatcher** | `OutboxClaimRepository` | `outbox_events` (`FOR UPDATE SKIP LOCKED`) | НЕТ |
| **Internal `claim`** | Ingestion Service | Redis `SET NX EX 90` (**до TX!**) → `dataset_versions FOR UPDATE` | НЕТ (внутри TX) |
| **Internal `heartbeat`** | Ingestion Service | `dataset_versions` точечный `UPDATE` по `lease_token` | НЕТ |
| **Internal `raw`** | Ingestion Service | Read-check `lease_token` → закрытие TX → `open_read()` | **Вне TX** |
| **Internal `status`** | Ingestion Service | `dataset_versions FOR UPDATE` | НЕТ |
| **Internal `parquet`** | Ingestion Service | TX A (`INSERT staging`); Storage `put_object()` (**вне TX**); TX B (`sha256`/`size` или `pending_delete`) | **Вне TX** |
| **Internal `complete`** | Ingestion Service | `dataset_versions FOR UPDATE` (replay check → failure check → lease check) → `dataset_ingestion_artifacts` → `AuditService` | НЕТ |
| **Internal `fail`** | Ingestion Service | `dataset_versions FOR UPDATE` → `dataset_ingestion_artifacts` → `OutboxProducer(available_at)` / `AuditService` | НЕТ |
| **Reaper** | `apps/api` Reaper | `dataset_versions FOR UPDATE SKIP LOCKED` → `dataset_ingestion_artifacts` → `OutboxProducer(available_at)` / `AuditService`; `delete_object()` **вне TX** | **Вне TX** |
