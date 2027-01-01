# Транзакционный Outbox: схема БД и транзакционный продюсер

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md` |
| **Задача** | TASK 1.7.2 — Transactional Outbox: Database Schema & Transactional Producer |
| **Связанные ADR / требования** | `ADR-003` (`OD-003`, `ACCEPTED`), `FR-092`, `NFR-016`, `docs/19_DATABASE_AND_DATA_ARCHITECTURE.md` |
| **Миграция** | `apps/api/migrations/versions/0001_create_outbox_events.py` |
| **Статус** | Схема, envelope и продюсер реализованы и проверены на PostgreSQL `18.7-alpine`; **Outbox Dispatcher (`FOR UPDATE SKIP LOCKED`) и публикация в Redis еще НЕ реализованы** |

---

## 1. Архитектура и границы ответственности

Целевой конвейер надежной доставки фоновых задач:

`FastAPI API → PostgreSQL (outbox_events) → [будущий Outbox Dispatcher] → Redis Streams → Taskiq Worker`

- **PostgreSQL** — единственный авторитетный источник состояния событий.
- **Redis** — только транспорт (*at-least-once*, не *exactly-once*).
- **TASK 1.7.2 реализует ТОЛЬКО:** таблицу `outbox_events`, SQLAlchemy-модель `OutboxEvent`, миграцию `0001_create_outbox_events`, контракт `OutboxEventEnvelope` и транзакционный продюсер `OutboxProducer`.
- **`Taskiq Worker`** и **`Analytics Worker`** **не** получают доступ к PostgreSQL и не изменялись.

---

## 2. Структура модулей

```text
apps/api/
  migrations/versions/
    0001_create_outbox_events.py          # Реверсивная Alembic-миграция (без create_all)
  src/autonomous_data_analyst/infrastructure/
    database/model_registry.py            # Явная регистрация OutboxEvent в MetaData
    outbox/
      __init__.py
      errors.py                           # OutboxError, DuplicateOutboxEventError, OutboxPersistenceError
      envelope.py                         # Замороженный Pydantic v2 OutboxEventEnvelope
      models.py                           # ORM-модель OutboxEvent (PostgreSQL-нативные типы)
      producer.py                         # OutboxProducer.append_event(session, event)
```

*(Внутренний backend-контракт намеренно не дублирован в `packages/contracts/`, так как таблица `outbox_events` является внутренней инфраструктурой backend, а не языко-независимым API-контрактом.)*

---

## 3. Схема таблицы `outbox_events`

| Колонка | Тип PG | Null | Default | Назначение |
|---|---|---|---|---|
| `id` | `UUID` | NOT NULL | — | PK (`pk_outbox_events`) |
| `event_type` | `VARCHAR(128)` | NOT NULL | — | Стабильный dot-separated идентификатор (`dataset.ingest_requested`) |
| `schema_version` | `VARCHAR(32)` | NOT NULL | — | Версия контракта (`"1.0"`, `"1.0.0"`) |
| `aggregate_type` | `VARCHAR(64)` | NOT NULL | — | Логический тип агрегата |
| `aggregate_id` | `UUID` | NOT NULL | — | Идентификатор агрегата *(без спекулятивного FK — таблицы `datasets`/`analysis_jobs` еще не созданы)* |
| `payload` | `JSONB` | NOT NULL | — | JSON-объект метаданных/ссылок (`CHECK jsonb_typeof(payload) = 'object'`) |
| `correlation_id` | `VARCHAR(128)` | NULL | `NULL` | Необязательный trace/correlation ID |
| `idempotency_key` | `VARCHAR(255)` | NULL | `NULL` | Необязательный ключ дедупликации (глобальный scope в v1) |
| `created_at` | `TIMESTAMPTZ` | NOT NULL | `now()` | Время создания (UTC) |
| `published_at` | `TIMESTAMPTZ` | NULL | `NULL` | `NULL` = ожидает диспетчеризации |
| `attempt_count` | `INTEGER` | NOT NULL | `0` | Счетчик попыток отправки (`>= 0`) |
| `next_attempt_at` | `TIMESTAMPTZ` | NOT NULL | `now()` | Время следующей допустимой попытки |
| `lease_owner` | `VARCHAR(128)` | NULL | `NULL` | Идентификатор экземпляра Dispatcher |
| `lease_expires_at` | `TIMESTAMPTZ` | NULL | `NULL` | Срок аренды (`NULL` вместе с `lease_owner`) |
| `last_error_code` | `VARCHAR(64)` | NULL | `NULL` | Санитизированный код последней ошибки |
| `last_error_at` | `TIMESTAMPTZ` | NULL | `NULL` | Время последней ошибки |

### Индексы и обоснование запросов
- **`uq_outbox_events_idempotency_key`** (`UNIQUE` partial `WHERE idempotency_key IS NOT NULL`): дедупликация на уровне БД с разрешением множества `NULL`.
- **`ix_outbox_events_pending_dispatch`** (partial B-tree `(next_attempt_at, created_at) WHERE published_at IS NULL`): выборка будущим Dispatcher (`ORDER BY next_attempt_at, created_at FOR UPDATE SKIP LOCKED`).
- **`ix_outbox_events_lease_recovery`** (partial B-tree `(lease_expires_at) WHERE published_at IS NULL AND lease_expires_at IS NOT NULL`): восстановление зависших аренд.
- **`ix_outbox_events_aggregate`** (`(aggregate_type, aggregate_id)`): диагностический поиск событий агрегата.

### Check constraints
- `attempt_count >= 0`
- `jsonb_typeof(payload) = 'object'`
- непустые `event_type`, `schema_version`, `aggregate_type`, и `idempotency_key` (если не `NULL`)
- согласованность `lease_owner` и `lease_expires_at` (оба `NULL` или оба `NOT NULL`)

---

## 4. Контракт `OutboxEventEnvelope`

Pydantic v2 (`extra="forbid"`, `frozen=True`):
- Строгая валидация форматов `event_type` (`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$`), `schema_version` (`^\d+\.\d+(\.\d+)?$`), `aggregate_type`, `correlation_id`, `idempotency_key` (без управляющих символов).
- `created_at`: обязательно timezone-aware, нормализуется к UTC.
- `payload`: строго стандартный JSON (`allow_nan=False`), лимит размера **`65 536` байт (64 KiB)** и глубины вложенности **`8`**. Запрещены произвольные Python-объекты, ORM-модели, секреты, токены, сырые датасеты и содержимое файлов.

---

## 5. Семантика транзакционного продюсера и идемпотентность

```python
async with session.begin():
    await persist_business_change(session, business_record)
    await outbox_producer.append_event(session, event)
```

- **Владелец транзакции — вызывающий код:** `OutboxProducer.append_event()` **никогда** не вызывает `session.commit()` или `session.rollback()`, не открывает отдельную транзакцию и не обращается к Redis/Taskiq.
- **Почему `INSERT ... ON CONFLICT DO NOTHING` вместо перехвата `IntegrityError`:** на PostgreSQL исключение `IntegrityError` внутри транзакции переводит ее в состояние `InFailedSqlTransaction`. Нативный `ON CONFLICT` на частичном уникальном индексе `uq_outbox_events_idempotency_key` обрабатывает дубликаты (включая конкурентные) **без отравления транзакции вызывающего кода**.
- **Обновлено в TASK 1.7.2.1 ([34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md](./34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md)):** небезопасный режим `RETURN_EXISTING` (`OutboxDuplicateStrategy`) **удален**. `OutboxProducer.append_event(session, event)` теперь **всегда** выбрасывает `DuplicateOutboxEventError` при любом совпадении `idempotency_key` (независимо от совпадения/различия payload и метаданных). Вызывающий код обязан не перехватывать исключение внутри `async with session.begin():`, чтобы гарантировать откат бизнес-изменений.
- **Неизменяемость полей:** ORM-хук `before_update` блокирует изменение 9 полей идентичности/содержимого (`OutboxEventImmutableError`), разрешая обновление только 7 полей доставки (`MUTABLE_OUTBOX_DELIVERY_FIELDS`).
- **Область идемпотентности (Proposal):** сейчас `idempotency_key` имеет глобальный scope (так как таблицы `workspaces` еще нет). В будущих фазах вызывающие сервисы обязаны включать `workspace_id` в префикс ключа (например, `ws:<uuid>:<op>:<hash>`), либо расширить индекс до `(workspace_id, idempotency_key)`.
- **Безопасность логов:** `payload` целиком **никогда** не логируется (только `outbox_event_id`, `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `correlation_id`, `has_idempotency_key`).

---

## 6. Миграция и контракт будущего Dispatcher (Phase 1.7.3)

```powershell
# Из apps/api (при заданном DATABASE_URL):
uv run alembic heads
uv run alembic history
uv run alembic upgrade head
uv run alembic current
```

- Будущий **Outbox Dispatcher** (отдельный процесс `workers/outbox_dispatcher/`):
  1. Выбирает пакет строк с `published_at IS NULL AND next_attempt_at <= now()` через `FOR UPDATE SKIP LOCKED`.
  2. Выставляет `lease_owner` + `lease_expires_at` (конечный TTL), увеличивает `attempt_count`.
  3. Публикует JSON-конверт в Redis Stream (`ReliableRedisStreamBroker`).
  4. Обновляет `published_at = now()`, сбрасывает `lease_owner`/`lease_expires_at` (либо при ошибке пишет санитизированный `last_error_code`, `last_error_at` и сдвигает `next_attempt_at` с backoff).

---

## 7. Ограничения и технический долг

- **Полный конвейер Transactional Outbox еще НЕ работает** — отсутствует `Outbox Dispatcher` (задача 1.7.3).
- Нет FK на `aggregate_id` (будет оценено после добавления `datasets` / `analysis_jobs`).
- Нет политики автоматической очистки (retention/partitioning) старых опубликованных строк `published_at IS NOT NULL`.
- Нет workspace-уровневого поля/индекса для идемпотентности (пока глобальный `idempotency_key`).
