# Outbox Dispatcher: движок захвата, аренды и повторов PostgreSQL

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `35_OUTBOX_DISPATCHER_CLAIM_AND_LEASE_ENGINE.md` |
| **Задача** | TASK 1.7.3 — Outbox Dispatcher: PostgreSQL Claiming & Lease Engine |
| **Расположение** | `workers/outbox_dispatcher/`, `infra/postgres/01_create_outbox_dispatcher_role.sql` |
| **Зависимости** | `sqlalchemy[asyncio]==2.1.10`, `psycopg[binary]==3.3.11`, `pydantic-settings==2.16.4` *(без Redis, Taskiq, FastAPI)* |
| **Статус** | Реализовано и проверено на PostgreSQL `18.7-alpine`; **публикация в Redis Streams и `published_at` (TASK 1.7.4) НЕ реализованы** |

---

## 1. Архитектура и независимость процесса

`workers/outbox_dispatcher/` — самостоятельный Python-пакет (свой `pyproject.toml`, `uv.lock`, `.venv`) без импортов из `apps/api`, `FastAPI`, `Redis`, `Taskiq` или `Analytics Worker`. Работает поверх существующей таблицы `public.outbox_events` (`0001_create_outbox_events`) через SQLAlchemy Core / текстовый SQL.

> **Обновление (TASK 1.7.4):** публикация в Redis Streams, `mark_published()`, `renew_lease()`, непрерывный runner и право `UPDATE (published_at)` реализованы в [36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md](./36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md). Ниже сохранено описание базового claim/lease движка TASK 1.7.3.

---

## 2. Атомарный захват (`FOR UPDATE SKIP LOCKED`) и жизненный цикл транзакции

```sql
WITH candidates AS (
    SELECT id
    FROM public.outbox_events
    WHERE published_at IS NULL
      AND next_attempt_at <= clock_timestamp()
      AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
    ORDER BY next_attempt_at, created_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT :batch_size
)
UPDATE public.outbox_events AS events
SET
    lease_owner = :lease_token,
    lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds),
    attempt_count = events.attempt_count + 1
FROM candidates
WHERE events.id = candidates.id
RETURNING
    events.id, events.event_type, events.schema_version,
    events.aggregate_type, events.aggregate_id, events.payload,
    events.correlation_id, events.idempotency_key, events.created_at,
    events.attempt_count, events.lease_owner, events.lease_expires_at
```

- Используется **серверное время PostgreSQL** (`clock_timestamp()`), а не локальные часы процесса Dispatcher.
- Детерминированный порядок `ORDER BY next_attempt_at, created_at, id`.
- Транзакция захвата **фиксируется немедленно** внутри `claim_batch()` до возврата списка `ClaimedOutboxEvent`, чтобы блокировки строк PostgreSQL **никогда** не удерживались во время будущих сетевых вызовов.

---

## 3. Токен аренды и ограждение (Fencing)

- На каждый вызов `claim_batch()` генерируется **уникальный UUID** `lease_token` и записывается в `lease_owner`. Стабильный `OUTBOX_DISPATCHER_ID` используется только в JSON-логах.
- `release_for_retry()` обновляет строку **строго** при выполнении:
  `WHERE id = :event_id AND lease_owner = :lease_token AND published_at IS NULL`.
- Если аренда истекла и другой Dispatcher уже перехватил событие с новым токеном, старый получает **`LostLeaseError`** и не может изменить строку.
- **Оговорка:** `lease_token` ограждает **только состояние в PostgreSQL**. Он **не** предотвращает дублирующую доставку в Redis — транспорт остается *at-least-once*, и консьюмеры Taskiq обязаны быть идемпотентными.

---

## 4. Политика повторов (`release_for_retry`)

- `attempt_count` увеличивается **при захвате (`claim_batch`)**, а не при `release_for_retry`.
- Экспоненциальный backoff с верхней границей и защитой от переполнения (`exponent >= 62` → `max_seconds`):
  `delay = min(retry_base * 2^(attempt_count - 1), retry_max)` с равномерным jitter `±OUTBOX_RETRY_JITTER_RATIO`, итогово ограниченным `[0, retry_max]`.
- `last_error_code` проверяется по конечному allowlist (`PUBLISH_CONNECTION_ERROR`, `PUBLISH_TIMEOUT`, `PUBLISH_BROKER_ERROR`, `PUBLISH_AMBIGUOUS_OUTCOME`, `SERIALIZATION_ERROR`, `UNKNOWN_DISPATCH_ERROR`). Сырые ошибки, SQL, URL, секреты и payload **никогда** не сохраняются и не логируются.
- Лимит максимального числа попыток и бизнес-DLQ намеренно **не** реализованы в этой задаче.

---

## 5. Конфигурация (`DispatcherSettings`)

| Переменная | Default | Ограничение |
|---|---|---|
| `OUTBOX_DATABASE_URL` | `None` | `SecretStr`, строго `postgresql+psycopg://` |
| `OUTBOX_DISPATCHER_ID` | `outbox-dispatcher-local-1` | Для логов/диагностики |
| `OUTBOX_BATCH_SIZE` | `50` | `1 .. 500` |
| `OUTBOX_POLL_INTERVAL_MS` | `1000` | `50 .. 60000` |
| `OUTBOX_LEASE_DURATION_SECONDS` | `60.0` | `> OUTBOX_DB_STATEMENT_TIMEOUT_MS / 1000` |
| `OUTBOX_DB_CONNECT_TIMEOUT_SECONDS` | `5` | `1 .. 60` |
| `OUTBOX_DB_STATEMENT_TIMEOUT_MS` | `15000` | `1000 .. 300000` |
| `OUTBOX_RETRY_BASE_SECONDS` | `5.0` | `> 0 .. 3600` |
| `OUTBOX_RETRY_MAX_SECONDS` | `900.0` | `>= OUTBOX_RETRY_BASE_SECONDS` |
| `OUTBOX_RETRY_JITTER_RATIO` | `0.20` | `0.0 .. 0.50` |

---

## 6. Ограниченная роль PostgreSQL (`ada_outbox_dispatcher`)

Скрипт ручного выделения прав: [infra/postgres/01_create_outbox_dispatcher_role.sql](../infra/postgres/01_create_outbox_dispatcher_role.sql) (без паролей, не выполняется автоматически):
- **Разрешено:** `USAGE` на схему `public`, `SELECT` на `public.outbox_events`, **`UPDATE` только на 6 колонок** (`attempt_count`, `next_attempt_at`, `lease_owner`, `lease_expires_at`, `last_error_code`, `last_error_at`).
- **Запрещено:** `INSERT`, `DELETE`, владение таблицей, `UPDATE` на `payload`, `event_type`, `schema_version`, `aggregate_*`, `idempotency_key`, `created_at`, `id` и **`published_at`** *(будет выдано в TASK 1.7.4)*, а также доступ к другим таблицам.

---

## 7. Анализ индексов и запросов

Существующие индексы `0001_create_outbox_events` полностью достаточны для текущего этапа без изменения миграции:
- `ix_outbox_events_pending_dispatch` (partial B-tree `(next_attempt_at, created_at) WHERE published_at IS NULL`) покрывает основной фильтр неопубликованных строк и сортировку по времени.
- `ix_outbox_events_lease_recovery` помогает при поиске истекших аренд.
- **Замечание по масштабированию:** при большом числе активных неопубликованных строк и `ORDER BY next_attempt_at, created_at, id` PostgreSQL может выполнять дополнительный Sort или `Seq Scan` на малых таблицах — это нормально; оптимизацию индексов следует проводить по реальным планам `EXPLAIN ANALYZE` на целевом объеме данных.

---

## 8. Будущий контракт Redis-публикатора (TASK 1.7.4) и технический долг

- В TASK 1.7.4 отдельный publisher подключит `claim_batch()` → публикацию JSON-конверта в Redis Stream (`ReliableRedisStreamBroker`) → fenced `UPDATE ... SET published_at = clock_timestamp(), lease_owner = NULL, lease_expires_at = NULL WHERE id = :id AND lease_owner = :token`.
- **Технический долг:** нет `published_at` перехода, нет Redis-публикатора, нет непрерывного цикла запуска, нет лимита попыток / бизнес-DLQ, нет политики retention опубликованных строк.
