# Идемпотентность и безопасность транзакций Outbox (TASK 1.7.2.1)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md` |
| **Задача** | TASK 1.7.2.1 — Outbox Idempotency & Transaction Safety Hardening |
| **Связанные документы** | [33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md](./33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md), `ADR-003` |
| **Схема БД / миграция** | **Не изменялись** (`0001_create_outbox_events`) |
| **Статус** | Реализовано и проверено на PostgreSQL `18.7-alpine`; **Outbox Dispatcher (TASK 1.7.3) НЕ реализован** |

---

## 1. Выявленный риск в TASK 1.7.2

В первой версии `OutboxProducer.append_event()` по умолчанию использовалась стратегия **`OutboxDuplicateStrategy.RETURN_EXISTING`**:

```python
async with session.begin():
    session.add(new_business_record)
    await outbox_producer.append_event(session, event_with_existing_key)
    # Ошибка не поднимается -> бизнес-изменение коммитится БЕЗ нового события!
```

Это создавало риск тихой потери обязательного события в бизнес-транзакции и позволяло одному `idempotency_key` молча «покрывать» разные логические события.

---

## 2. Финальная политика дубликатов

- **`OutboxDuplicateStrategy` и `RETURN_EXISTING` удалены** из `OutboxProducer` (до первого промышленного использования, чтобы не оставлять опасный API).
- Новая сигнатура: `await producer.append_event(session, event) -> OutboxAppendResult`.
- **Любое** совпадение непустого `idempotency_key` с уже существующей строкой **всегда** вызывает **`DuplicateOutboxEventError`** — независимо от совпадения или различия `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `payload` и `correlation_id`.
- Исходная запись `outbox_events` **никогда** не перезаписывается и не изменяется.
- Исключение **не** содержит исходного `payload`, SQL или секретов.

---

## 3. Семантика транзакций вызывающего кода

- Продюсер использует **`INSERT ... ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING ...`**.
- **Критическая оговорка:** `ON CONFLICT DO NOTHING` не переводит транзакцию PostgreSQL в состояние `InFailedSqlTransaction`. Поэтому **вызывающий код ОБЯЗАН позволить `DuplicateOutboxEventError` выйти за пределы `async with session.begin():`**, чтобы транзакция откатилась. Продюсер не может принудительно откатить транзакцию, если вызывающий намеренно проглотил исключение и закоммитил.
- Продюсер по-прежнему **никогда** не вызывает `session.commit()` / `session.rollback()` и не обращается к Redis/Taskiq.

---

## 4. Правильный паттерн возврата ранее созданного результата (Application Service)

Если приложению нужно идемпотентно возвращать результат повторной команды:

1. **Application Service** проверяет идемпотентность *до* начала бизнес-мутаций.
2. Если операция уже завершена — возвращает сохраненный результат.
3. Если нет — открывает транзакцию `async with session.begin():`.
4. Выполняет бизнес-изменения **и** вызывает `outbox_producer.append_event(session, event)`.
5. Коммитит обе записи атомарно.
6. Если параллельный запрос первым занял `idempotency_key`, проигравшая транзакция получает `DuplicateOutboxEventError` и **полностью откатывается**.
7. После отката Application Service может прочитать результат победившей операции **в новой чистой сессии/транзакции**.

*(Реализация полного Application Idempotency Registry выходит за рамки TASK 1.7.2.1.)*

---

## 5. Неизменяемость идентичности события

В `infrastructure/outbox/models.py` добавлен ORM-хук `@event.listens_for(OutboxEvent, "before_update")`:

- **Неизменяемые поля (9, `IMMUTABLE_OUTBOX_FIELDS`):** `id`, `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `payload`, `correlation_id`, `idempotency_key`, `created_at` → попытка изменения поднимает `OutboxEventImmutableError`.
- **Изменяемые поля доставки (7, `MUTABLE_OUTBOX_DELIVERY_FIELDS`):** `attempt_count`, `next_attempt_at`, `published_at`, `lease_owner`, `lease_expires_at`, `last_error_code`, `last_error_at` → доступны для будущего Outbox Dispatcher.

*(DB-триггер намеренно не добавлялся; защита на уровне SQLAlchemy достаточна для предотвращения случайных ошибок без лишней сложности схемы.)*

---

## 6. Ограничения и технический долг

- **Глобальный scope `idempotency_key`:** временное решение v1 до появления таблицы `workspaces` (в будущем ключи должны включать `workspace_id`).
- Защита неизменяемости работает на уровне ORM (`OutboxEvent`), но не блокирует прямые raw-SQL `UPDATE` от DBA.
- `Outbox Dispatcher` (TASK 1.7.3) еще не реализован.
