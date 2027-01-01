# Публикация Outbox в Redis Streams и передача `at-least-once` (TASK 1.7.4)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md` |
| **Задача** | TASK 1.7.4 — Outbox Dispatcher: Redis Stream Publishing & At-Least-Once Handoff |
| **Контракт** | [outbox_transport_envelope.v1.json](../packages/contracts/schemas/outbox_transport_envelope.v1.json) |
| **Роль БД** | [01_create_outbox_dispatcher_role.sql](../infra/postgres/01_create_outbox_dispatcher_role.sql) |
| **Версии** | `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`, `sqlalchemy==2.1.10`, `psycopg==3.3.11` |
| **Статус** | Реализован и проверен сквозной инфраструктурный конвейер (`PG → Dispatcher → Redis Streams → Taskiq Worker`); **бизнес-обработчики, DLQ и production-деплой НЕ реализованы** |

---

## 1. Сквозная архитектура и значение `published_at`

`FastAPI API (OutboxProducer) → PostgreSQL (outbox_events) → Outbox Dispatcher (python -m outbox_dispatcher) → Redis Streams → Taskiq Worker (platform.transport_probe)`

1. Dispatcher захватывает пакет (`FOR UPDATE SKIP LOCKED`) и **коммитит транзакцию** до сетевых вызовов.
2. Запускает фоновый heartbeat для продления аренды только незавершенных строк.
3. Проверяет allowlist маршрутизации и сериализует строгий JSON-конверт (`OutboxTransportEnvelope` v1).
4. Публикует через публичный API **`RedisStreamBroker.kick(BrokerMessage)`** (`TaskiqMessage → JSONFormatter.dumps() → BrokerMessage`, **без pickle**).
5. **Только после подтвержденного принятия Redis** вызывает `mark_published(event_id, lease_token)`.

> **Критическое определение `published_at`:** `published_at IS NOT NULL` означает **исключительно то, что транспорт Redis Stream принял сообщение**. Это **НЕ** означает, что `Taskiq Worker` завершил выполнение задачи.
> Распределенной транзакции между PostgreSQL и Redis нет — доставка строго **`at-least-once`**, не *exactly-once*.

---

## 2. Использованные публичные API Taskiq (`0.13.0` / `taskiq-redis==1.2.4`)

- `taskiq.message.TaskiqMessage` (`task_id`, `task_name`, `labels`, `args`, `kwargs`).
- `taskiq.formatters.json_formatter.JSONFormatter.dumps()` → `BrokerMessage`.
- `taskiq_redis.RedisStreamBroker.startup()` (декларация consumer group с `mkstream=True`, `consumer_id="0"`), **`broker.kick(broker_msg)`** (`XADD`), `broker.shutdown()`.
- `taskiq_redis.RedisAsyncResultBackend`: в ходе E2E-проверки выявлено, что `taskiq-redis==1.2.4` по умолчанию использует `PickleSerializer`; в `workers/taskiq_worker/src/taskiq_worker/broker.py` явно включен **`serializer=JSONSerializer()`** (полное соблюдение запрета pickle из `ADR-003`).
- Dispatcher работает строго как **producer**: **никогда** не вызывает `broker.listen()` и не потребляет собственные сообщения.

---

## 3. Канонический контракт и маршрутизация

- Схема: [packages/contracts/schemas/outbox_transport_envelope.v1.json](../packages/contracts/schemas/outbox_transport_envelope.v1.json) (`outbox_event_id`, `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `created_at`, `correlation_id`, `payload`).
- **`outbox_event_id`** — стабильный идентификатор бизнес-события, сохраняемый при каждом повторе. Транспортный `task_id` Taskiq генерируется заново (`uuid4()`) на каждую попытку (мы не полагаемся на него для дедупликации).
- Статический allowlist (`workers/outbox_dispatcher/src/outbox_dispatcher/routing.py`):
  `("diagnostic.transport_probe", "1.0") → "platform.transport_probe"`.
- Неизвестный `event_type` / `schema_version` → **`UNSUPPORTED_EVENT_TYPE`** (не публикуется в Redis, планируется ограниченный повтор).

---

## 4. Семантика ошибок, неоднозначности и дублей

| Исход публикации | Действие Dispatcher | `published_at` | Поведение при повторе |
|---|---|---|---|
| **Успех Redis (`PUBLISHED`)** | `mark_published(id, token)` | `clock_timestamp()` | Завершено для транспорта |
| **Явный отказ до сети / сервера (`DEFINITE_FAILURE`: `UNSUPPORTED_EVENT_TYPE`, `PUBLISH_VALIDATION_ERROR`, `PUBLISH_SERIALIZATION_ERROR`, `PUBLISH_REJECTED`)** | `release_for_retry(id, token, code)` | `NULL` | Backoff + повтор |
| **Неоднозначный сетевой сбой или таймаут (`AMBIGUOUS_FAILURE`: `PUBLISH_CONNECTION_ERROR`, `PUBLISH_TIMEOUT`, `PUBLISH_AMBIGUOUS_OUTCOME`)** | `release_for_retry(id, token, code)` | `NULL` | Безопасный повтор; возможен дубль |
| **Отмена (`asyncio.CancelledError`) во время `kick()`** | Лог `outbox_event_publish_ambiguous`, проброс `CancelledError` | `NULL` | Аренда истечет и восстановится |
| **Redis принял, но `mark_published` упал / потеряна аренда** | Ошибка не маскируется; строка остается неопубликованной | `NULL` | После истечения аренды событие публикуется повторно с **тем же `outbox_event_id`** |

*(Подробности аудита повторов `redis-py==8.2.1` и явного `AsyncRetry(NoBackoff(), 0)` см. в [37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md](./37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md).)*

---

## 5. Продление аренды (`renew_lease`) и heartbeat

- `renew_lease(event_ids, lease_token)` обновляет **только** строки, которые одновременно: `id = ANY(:event_ids)`, `lease_owner = :lease_token`, `published_at IS NULL`, `lease_expires_at > clock_timestamp()` (никогда не «воскрешает» уже протухшую аренду и не трогает опубликованные строки).
- На каждый пакет в `OutboxDispatcherRunner.process_one_batch()` запускается фоновый heartbeat (интервал `OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS < OUTBOX_LEASE_DURATION_SECONDS`).
- Если продлено меньше строк, чем ожидалось, или возникла ошибка БД — выставляется `lease_lost = True` и пакет останавливается.

---

## 6. Ограниченные права PostgreSQL (`ada_outbox_dispatcher`)

В [infra/postgres/01_create_outbox_dispatcher_role.sql](../infra/postgres/01_create_outbox_dispatcher_role.sql) добавлено ровно **одно** новое колоночное право: `UPDATE (published_at)`.
- Запрещены по-прежнему: `INSERT`, `DELETE`, `UPDATE` на `payload`, `event_type`, `schema_version`, `aggregate_*`, `idempotency_key`, `created_at`, `id` и доступ к другим таблицам.

---

## 7. Жизненный цикл процесса и graceful shutdown

```powershell
# Из workers/outbox_dispatcher:
uv run python -m outbox_dispatcher
```

- На `SIGTERM` / `SIGINT` / `SIGBREAK`: прекращает захват новых пакетов, завершает текущий в пределах `OUTBOX_SHUTDOWN_GRACE_SECONDS`, не помечает неподтвержденные события опубликованными, не удаляет строки, закрывает Redis и PostgreSQL, пишет `outbox_dispatcher_shutdown`.
- Транзиентные сбои Redis/PG не завершают процесс навсегда (цикл ждет `OUTBOX_POLL_INTERVAL_MS`).

---

## 8. Известные ограничения и технический долг

- В этом проекте проверка остановки выполнена на **Windows** (`CTRL_BREAK_EVENT`); нативный Linux `SIGTERM` необходимо проверить в Linux CI.
- **Нет бизнес-обработчиков**, нет бизнес-DLQ (`failed_jobs`), нет лимита максимального числа попыток, нет consumer-side idempotency registry и нет политики retention для строк с `published_at IS NOT NULL`.
- Текущая временная проба `platform.transport_probe` служит **только** для инфраструктурной проверки транспорта (без БД, Storage, LLM и данных пользователей).
- Конфигурация не является production-ready (нет TLS `rediss://`, ACL Redis и метрик/OpenTelemetry).
