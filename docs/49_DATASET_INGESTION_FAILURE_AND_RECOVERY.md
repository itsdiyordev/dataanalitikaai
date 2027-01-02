# Анализ отказов, идемпотентности и восстановления пайплайна инжестинга (TASK 2.4.0)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md` |
| **Задача** | `TASK 2.4.0 — Dataset Ingestion Pipeline Architecture & Integration Design` |
| **Тип задачи** | **DESIGN-ONLY** (код, миграции и конфиги НЕ изменялись) |
| **Статус** | `PROPOSED — AWAITING INDEPENDENT REVIEW & PROJECT OWNER APPROVAL` |
| **Базовый коммит (`main`)** | `3c52e364fbf006896ba77ef1537e2d8803bdf51f` |

---

## 1. Почему `at-least-once`, а не `exactly-once`

Пайплайн пересекает четыре независимых границы без распределённых транзакций (2PC):
1. **PostgreSQL** (`dataset_versions`, `outbox_events`, `audit_events`)
2. **Redis 8 Streams** (транспорт `ada:taskiq:stream`, PEL)
3. **HTTP** (`taskiq_worker` ↔ `apps/api` Internal Ingestion API)
4. **`StorageBackend`** (атомарное создание файлов через `os.link()`, будущий S3)

Следовательно, платформа **не** заявляет `exactly-once` доставку или выполнение. Гарантируется:
- **`at-least-once` доставка** от `outbox_events` до `taskiq_worker` (существующий контракт TASK 1.7.1–1.7.4.1).
- **Эффективная безопасность и консистентность состояния БД** за счёт: (a) уникального `idempotency_key` в `outbox_events`, (b) терминальности `READY`/`FAILED` (и целевого `processed`), (c) **UUID fencing-токена** (`ingestion_lease_owner`) на каждом обновлении состояния, (d) атомарного `os.link()` и фиксации `pending_parquet_storage_key` до публикации файла.

---

## 2. Матрица сценариев отказа (все 10 обязательных сценариев)

| № | Сценарий отказа | Механизм обнаружения | Состояние PG / Storage / Redis | Автоматическое восстановление и гарантии | Исход для пользователя / retryable |
|---|---|---|---|---|---|
| **1** | **Redis недоступен сразу после commit PG TX3** | `broker.kick()` возвращает `PUBLISH_CONNECTION_ERROR` / `AMBIGUOUS_FAILURE` | PG: `dataset_versions.status='uploaded'`, `outbox_events.published_at IS NULL`. Storage: raw-объект сохранён. Redis: события нет. | `outbox_dispatcher` вызывает `release_for_retry()` с экспоненциальным backoff + jitter. Когда Redis вернётся, событие будет опубликовано автоматически. **Потеря задачи невозможна.** | Временная задержка обработки (`status='uploaded'`). **Retryable.** |
| **2** | **Падение `outbox_dispatcher` после `XADD`, до `mark_published()`** | Истекает `outbox_events.lease_expires_at` (`clock_timestamp()`). | PG: `published_at IS NULL`, старый lease. Redis: сообщение уже в stream. | Другой dispatcher заберёт строку и опубликует копию (с новым `transport_task_id`, но тем же `outbox_event_id`). Воркер делает `claim`: если задача уже завершена — `already_terminal` → `XACK`; если ещё выполняется — `lease_busy` (не перетирает!). | Прозрачно для пользователя (без дублей версии и без потери). **Retryable (безопасный дубль).** |
| **3** | **Дублирующая доставка события** (повтор из outbox или `XAUTOCLAIM`) | `POST /attempts/claim` проверяет статус и активную аренду под `SELECT ... FOR UPDATE`. | PG: единственная строка `dataset_versions`. | Если `status` терминальный (`processed`/`ready`/`failed`) → `200 already_terminal` → `XACK`. Если `ingestion_lease_expires_at > clock_timestamp()` → `409 lease_busy` → воркер **не** скачивает файл и **не** трогает состояние (при этом логирует, а политику `XACK` vs retry определяет статус — см. раздел 3). | Без побочных эффектов. |
| **4** | **Падение воркера во время чтения/конвертации CSV** | `heartbeat` прекращается → истекает `ingestion_lease_expires_at` (и `REDIS_PENDING_IDLE_TIMEOUT_MS`). | PG: `validating`/`converting`, `pending_parquet_storage_key IS NULL`. Локальный temp-файл на упавшем воркере пропадает (или чистится при старте ОС/контейнера). Storage: raw цел, Parquet не записан. | `XAUTOCLAIM` переназначает сообщение другому воркеру; новый `claim` увеличивает `ingestion_attempt_count`, выдаёт **новый** `lease_token`, запускает конвертацию заново (если не исчерпан `max_attempts`). При исчерпании — `status='failed'`, `error_code='ATTEMPT_LIMIT_EXCEEDED'`. | Автоповтор до `max_attempts`, затем явный `failed`. |
| **5** | **Падение воркера после `PUT /parquet`, до `POST /complete`** | `heartbeat` прекращается → истекает `ingestion_lease_expires_at`. | PG: `pending_parquet_storage_key` уже записан, `parquet_storage_key IS NULL`, статус `converting`. Storage: валидный Parquet-файл уже опубликован атомарно. | **Вариант безопасной оптимизации:** при новом `claim` новый воркер видит `pending_parquet_storage_key` → `reaper` (или новый `claim`) **не** удаляет файл до проверки; новый воркер либо заново пишет новый UUID-ключ (а старый `pending_parquet_storage_key` очищается reaper'ом после смены токена/завершения), **либо** безопасно перепроверяет целостность и завершает без пересчёта. Проще и надёжнее для Phase 2: **старый `pending_parquet_storage_key` удаляется только после того, как `parquet_storage_key` установлен либо попытка терминально `failed`, с защитой от совпадения с `raw_storage_key`**. | Прозрачный повтор без потери и без утечки диска. |
| **6** | **PostgreSQL недоступен во время перехода состояния** (`claim`/`heartbeat`/`status`/`complete`/`fail`) | HTTP `503`/таймаут/ошибка соединения. | PG: транзакция не закоммичена или исход `complete` неоднозначен. | 1) На `claim`: воркер **не** скачивает файл и **не** делает `XACK` (или даёт `XAUTOCLAIM` вернуть сообщение). 2) На `heartbeat`: если продлить lease не удалось до дедлайна безопасности (`remaining < margin`), воркер **немедленно отменяет** `tabular_processing` (self-fencing). 3) На `complete`: при сетевом сбое воркер делает ограниченный идемпотентный повтор `POST /complete` с тем же `lease_token` (если TX закоммитилась, сервер вернёт `200 already_terminal` / идемпотентный успех!). | Self-fencing при длительной недоступности PG; без порчи данных. |
| **7** | **Storage недоступен при чтении raw или записи parquet** | `StorageError` → HTTP `503 STORAGE_READ_FAILED` / `STORAGE_WRITE_FAILED`. | PG: `pending_parquet_storage_key` мог быть записан до `put_object()`. Storage: неизвестно, успел ли `os.link()`. | Воркер вызывает `POST /fail` с `retryable=true`. Если `pending_parquet_storage_key` был выставлен, перед удалением/повтором `reaper` проверяет `storage.exists(key)` (при недоступности — **не** очищает ключ и оставляет на следующий цикл сверки!). Backoff + ограниченный повтор. | Transient retry → при стойкой недоступности `failed`. |
| **8** | **Устаревший воркер пытается перезаписать более новую попытку** | Все мутации содержат `WHERE ingestion_lease_owner = :lease_token AND status NOT IN (...)`. | PG: `0 rows affected`. | Internal API возвращает `409 LEASE_LOST`. Устаревший воркер **немедленно прекращает** работу, удаляет свои локальные temp-файлы и **не** вызывает `delete_object()`. Артефакт и статус новой попытки полностью защищены. | Полностью безопасно (fenced). |
| **9** | **Датасет или `dataset_version` удалены / недоступны** | `SELECT` в `claim` / `complete` возвращает `None` (`404`) или `dataset.status == 'deleted'`. | PG: строки нет (`ON DELETE CASCADE`) либо `deleted`. | Воркер фиксирует `skipped_terminal` (`not_found` / `deleted`), удаляет локальные temp-файлы и отправляет **`XACK`**, чтобы не зацикливать PEL. Reaper при удалении датасета обязан отдельно планировать удаление `raw_storage_key`, `parquet_storage_key` и `pending_parquet_storage_key` (не внутри PG-триггера!). | Безопасная остановка без бесконечных повторов. |
| **10** | **Превышение таймаута выполнения / `SIGTERM`** | `asyncio.wait_for(..., timeout=processing_timeout_seconds)` или обработчик остановки Taskiq. | PG: статус `validating`/`converting`, аренда ещё жива. | Воркер прерывает обработку, удаляет temp-файлы, отправляет best-effort `POST /fail` (`PROCESSING_TIMEOUT` или `WORKER_SHUTDOWN`, `retryable=true`), с явным backoff. Если `POST /fail` не дошёл — истечёт lease и восстановит `XAUTOCLAIM`. | Retry до `max_attempts`, затем `failed` (`PROCESSING_TIMEOUT`). |

### Дополнительные краевые случаи из реального кода репозитория
- **Детерминированные ошибки данных пользователя (`CSV_MALFORMED_ROW`, `CSV_ENCODING_UNSUPPORTED`, `PARQUET_CORRUPT`, `DATASET_TOO_MANY_ROWS`, `DATASET_FILE_TOO_LARGE` и др.):** `retryable=false` → мгновенный переход в терминальный `failed` без бессмысленных повторов.
- **Несовпадение `raw_sha256` при чтении из `StorageBackend`:** `open_read(..., expected_sha256=...)` фиксирует порчу/подмену файла → `RAW_INTEGRITY_MISMATCH`, `retryable=false` + критический лог/аудит (требует расследования оператора!).
- **Неподтверждённый commit в `UploadService` TX3:** существующий `_verify_commit_outcome_after_exception()` гарантирует согласованность: благодаря вставке `OutboxEvent` в ту же TX3, **невозможно** получить закоммиченную `DatasetVersion` без `OutboxEvent` (или наоборот).

---

## 3. Многоуровневая политика повторов и backoff

В пайплайне **три независимых слоя повторов** — их интервалы обязаны быть согласованы математически!

| Слой | Владелец | Текущие / предлагаемые параметры | Поведение при исчерпании |
|---|---|---|---|
| **Layer 1: Outbox → Redis** | `workers/outbox_dispatcher` (PostgreSQL) | `base=5s`, `max=900s`, `jitter=±20%`, `lease=60s`, `renew=15s` (существующие настройки). **Новое (`ING-DEC-04`):** `max_attempts=20`. | **Проблема сейчас:** повторяет вечно! **Предложение:** при `attempt_count >= max_attempts` ставить `dead_lettered_at = clock_timestamp()` + лог/алерт `outbox_event_dead_lettered`. |
| **Layer 2: Redis PEL recovery** | `ReliableRedisStreamBroker` (`XAUTOCLAIM`) | `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000` (5 мин), `recovery_interval=2s`, `lock_timeout=30s` (существующие). | **Критическое ограничение:** `worker_processing_timeout_seconds` (предложение: `180s`) **должен быть строго меньше** `REDIS_PENDING_IDLE_TIMEOUT_MS` (`300s`), иначе `XAUTOCLAIM` перехватит ещё работающую задачу! |
| **Layer 3: Выполнение инжестинга** | `apps/api` (Internal API) + `taskiq_worker` | `ingestion_lease_ttl=60s`, `heartbeat_interval=15s` (`<= ttl/3`), `processing_timeout=180s`, `max_attempts=3` (для transient ошибок), backoff: `15s → 60s → 240s` (+ jitter ±20%). | Переход в терминальный `dataset_versions.status='failed'` с `error_code='ATTEMPT_LIMIT_EXCEEDED'` (либо последний transient-код) + запись `audit_events`. |

**Внимание по `XACK` при `lease_busy` / `backoff_active`:**
- Если `POST /attempts/claim` вернул `409 lease_busy` (задача прямо сейчас выполняется другим живым воркером) — **не** запускать парсинг; отправить `XACK` только если активная аренда подтверждена **и** существует механизм `recovery_requeue` (если тот живой воркер умрёт, `reaper` перевыпустит новый `OutboxEvent` с `generation + 1`!). Если же `recovery_requeue` ещё не активен, не делать `XACK`, чтобы PEL (`XAUTOCLAIM`) сам вернул задачу через 5 минут. Это ключевая связка надёжности между `TASK 2.4.4` и `TASK 2.4.5`!

---

## 4. Dead-Letter и ручное/операторское восстановление

1. **Уровень Outbox (`ING-DEC-04`):**
   - Аддитивные колонки `max_attempts` (default `20`) и `dead_lettered_at` в `outbox_events`.
   - `claim_batch()` исключает строки с `dead_lettered_at IS NOT NULL`.
   - Постоянно невалидное сообщение (`UNSUPPORTED_EVENT_TYPE`, `PUBLISH_VALIDATION_ERROR`, `PUBLISH_SERIALIZATION_ERROR`) — детерминированный сбой; допустимо отправлять в dead-letter сразу или после малого числа попыток (отдельный счётчик в `TASK 2.4.2`).
2. **Уровень `dataset_versions`:**
   - При терминальном сбое `status = 'failed'`, `error_code` из allowlist, `ingestion_completed_at = clock_timestamp()`.
   - Терминальная `dataset_version` **никогда** не переводится обратно в `uploaded`/`validating` (инвариант неизменяемости `TASK 2.1`).
   - Повтор пользователем или оператором после временного инфраструктурного сбоя выполняется либо созданием **новой** версии датасета (с тем же raw-файлом при необходимости), либо отдельной будущей операцией «retry ingestion», явно утверждённой Product Owner (в Phase 2 MVP достаточно безопасного повторного upload / операторского `recovery_requeue` до перехода в `failed`).
3. **Malformed JSON / poison message в Redis Stream:**
   - Если `TransportEnvelopeV1.model_validate()` падает (нечитаемый/поддельный payload) — логировать безопасный warning (без содержимого payload!) и делать `XACK`, чтобы poison message не блокировал consumer group бесконечно.

---

## 5. Стратегия очистки orphan Parquet-артефактов

По аналогии с проверенным механизмом `pending_object_key` из `TASK 2.2` (`upload_service.py`):

1. **До** вызова `StorageBackend.put_object(parquet_key)` в `PUT /attempts/{id}/parquet` короткая committed TX записывает `pending_parquet_storage_key = parquet_key` на строку `dataset_versions` (строго под `ingestion_lease_owner = lease_token`).
2. **Защита от потери ссылки при повторе:** если в `dataset_versions` уже стоит старый `pending_parquet_storage_key` (предыдущий воркер упал после `PUT /parquet`, до `complete`), перезаписывать колонку **напрямую запрещено** — это потеряло бы ссылку на старый orphan-объект. Приоритетное правило для `TASK 2.4.3`:
   - либо **предварительно удалить старый объект** (проверив, что он не равен `raw_storage_key` и `parquet_storage_key`) и лишь после подтверждения `delete_object()` записать новый `pending_parquet_storage_key`;
   - либо (альтернатива для `TASK 2.4.1`) вести лёгкую таблицу `dataset_ingestion_artifacts` для истории всех staged UUID-ключей до их очистки reaper'ом.
   - Если `delete_object()` для старого ключа падает, новый `PUT /parquet` возвращает `503 STORAGE_WRITE_FAILED` (`retryable=true`), не теряя ссылку.
3. В `POST /attempts/{id}/complete` в одной TX:
   - `parquet_storage_key = pending_parquet_storage_key`
   - `pending_parquet_storage_key = NULL`
   - запись `parquet_sha256`, `parquet_file_size_bytes`, `row_count`, `col_count`, `schema_json`, `parser_*`, `status`.
4. **Инвариант безопасности очистки (`reaper`):**
   - Удалять объект `K` разрешено **ТОЛЬКО** если одновременно выполнено:
     1. Нет активной аренды (`ingestion_lease_expires_at IS NULL OR ingestion_lease_expires_at <= clock_timestamp()`).
     2. `K` **не** равен ни одному `dataset_versions.raw_storage_key`.
     3. `K` **не** равен ни одному `dataset_versions.parquet_storage_key`.
     4. Если объект `K` был из `pending_parquet_storage_key` — строка заблокирована `FOR UPDATE`.
   - При ошибке `StorageBackend.delete_object()` ключ **сохраняется** в `pending_parquet_storage_key` для повторной попытки очистки.
   - Временные файлы `StorageBackend` и локальные temp-файлы воркера чистятся существующим `cleanup_stale_temp_files()` (с межпроцессной блокировкой `TASK 1.6.1`) и `finally` внутри воркера.

---

## 6. Восстановление после перезапуска каждого сервиса

| Перезапущенный сервис | Что происходит и что восстанавливается автоматически |
|---|---|
| **PostgreSQL** | `apps/api`, `outbox_dispatcher` переподключаются пулами; активные воркеры не теряют данные (self-fencing при потере heartbeat); после восстановления PG dispatcher продолжает опрос `outbox_events`. |
| **Redis** | AOF `appendfsync everysec` восстанавливает stream и PEL. В худшем случае потери последнего 1 сек записей — `outbox_events` со статусом `published_at IS NOT NULL` может потерять **необработанное** сообщение → **компенсация в `reaper` (`TASK 2.4.5`)**: находить `dataset_versions` со статусом `'uploaded'` старше порога (например, 5 мин) и без активной аренды и перепостанавливать `OutboxEvent` с `generation + 1`! *(Крайне важное дополнение надёжности!)* |
| **`outbox_dispatcher`** | `SIGTERM` останавливает новые `claim_batch()`. Незавершённые lease истекают через `60s`, затем перехватываются новым экземпляром. |
| **`taskiq_worker`** | `SIGTERM` останавливает приём новых задач, текущая пытается сделать `POST /fail (WORKER_SHUTDOWN)` и удалить temp-файлы; иначе lease истечёт и `XAUTOCLAIM` переназначит сообщение. |
| **`apps/api`** | Все транзакции короткие; состояние хранится в PG и `StorageBackend`. При перезапуске в момент `PUT /parquet` срабатывает `pending_parquet_storage_key` сверка. |

---

## 7. Карта владения транзакциями (Transaction Ownership Map)

| Операция | Владелец TX | Какие блокировки берутся | Внешний I/O внутри TX? | Ожидаемая длительность |
|---|---|---|---|---|
| **Upload Stage 3 (`TX3`)** | `DatasetUploadService` | `SELECT ... FOR UPDATE` на `upload_idempotency_keys` и `datasets`; `INSERT` `dataset_versions` + `outbox_events` (+ опц. `audit_events`) | **НЕТ** (`put_object` завершён до TX3) | < 20 мс |
| **Outbox `claim_batch` / `renew_lease` / `mark_published` / `release_for_retry`** | `OutboxClaimRepository` (`ada_outbox_dispatcher`) | `FOR UPDATE SKIP LOCKED` на `outbox_events` | **НЕТ** (`broker.kick` строго вне TX) | < 20 мс |
| **Internal `POST /attempts/claim`** | `apps/api` Ingestion Service | `SELECT ... FOR UPDATE` на `dataset_versions` (проверка `datasets.status != 'deleted'`) | **НЕТ** | < 15 мс |
| **Internal `POST /attempts/{id}/heartbeat`** | `apps/api` Ingestion Service | Точечный `UPDATE ... WHERE ingestion_lease_owner = :token` | **НЕТ** | < 10 мс |
| **Internal `GET /attempts/{id}/raw`** | `apps/api` Ingestion Service | Короткая read-only проверка `lease_token` и получение `raw_storage_key` **до** стриминга | `open_read()` **строго вне TX** | TX < 10 мс; stream до нескольких сек |
| **Internal `POST /attempts/{id}/status`** | `apps/api` Ingestion Service | `SELECT ... FOR UPDATE` на `dataset_versions` | **НЕТ** | < 10 мс |
| **Internal `PUT /attempts/{id}/parquet`** | `apps/api` Ingestion Service | **TX A:** проверка `lease_token` + запись `pending_parquet_storage_key` → commit. **Вне TX:** streaming `put_object()`. **TX B:** сверка `lease_token` и SHA-256 (если lease потерян — **не** затираем новую попытку, ключ остаётся на reaper). | `put_object()` **строго вне TX** | TX A/B < 15 мс |
| **Internal `POST /attempts/{id}/complete`** | `apps/api` Ingestion Service | `SELECT ... FOR UPDATE` на `dataset_versions`, переход статуса, очистка lease и `pending_parquet_storage_key`, `AuditService.record_event()` | **НЕТ** | < 20 мс |
| **Internal `POST /attempts/{id}/fail`** | `apps/api` Ingestion Service | `SELECT ... FOR UPDATE` на `dataset_versions`, `attempt_count` vs `max_attempts`, backoff или `failed` + `AuditService.record_event()` | **НЕТ** | < 20 мс |
| **Reaper (`reconcile` / orphan cleanup / stuck `uploaded` requeue)** | `apps/api` (фоновый cron/runner в `TASK 2.4.5`) | `SELECT ... FOR UPDATE SKIP LOCKED` по одной строке `dataset_versions`, проверка ref-инварианта | `storage.delete_object()` **вне** длинной TX (с повторной проверкой перед очисткой колонки) | TX < 20 мс на строку |

**Инвариант:** ни одна база данных **не** удерживает открытую транзакцию или строчную блокировку во время стриминга файла, работы `pyarrow`, ожидания Redis или HTTP-запроса.
