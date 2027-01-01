# Семантика исходов публикации в Redis и усиление повторов (TASK 1.7.4.1)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md` |
| **Задача** | TASK 1.7.4.1 — Redis Publish Outcome Classification & Retry Hardening |
| **Проверенные версии** | `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`, Redis `8.12.2-alpine` |
| **Статус** | Реализовано и проверено на реальных PostgreSQL `18.7-alpine` и Redis `8.12.2-alpine` |

---

## 1. Аудит скрытых повторов `redis-py==8.2.1`

Инспекция `redis.asyncio.connection.AbstractConnection.__init__()` и `Redis.execute_command()`:
- По умолчанию при `retry_on_timeout=False`, `retry_on_error=SENTINEL` (`[]`) и `retry=None` `redis-py==8.2.1` создает `Retry(NoBackoff(), 0)` (0 автоматических повторов команд).
- Если передать синхронный `redis.retry.Retry` в async-клиент, `redis-py` выдает `UserWarning` и конвертирует его.
- **Финальная явная конфигурация в `TaskiqRedisPublisher`:**
  - `retry_on_timeout=False`
  - `retry_on_error=[]`
  - `retry=redis.asyncio.retry.Retry(NoBackoff(), 0)`
  *(Гарантирует **ноль** скрытых повторов `XADD` внутри `redis-py`; всеми повторами владеет исключительно PostgreSQL Outbox.)*

---

## 2. Подтвержденный дефект TASK 1.7.4 и финальная классификация

В TASK 1.7.4 `RedisConnectionError` / `OSError` и прочие `RedisError` классифицировались как `DEFINITE_FAILURE`, хотя после начала `await broker.kick()` TCP-соединение может оборваться **после** выполнения `XADD` на сервере Redis (до получения ответа клиентом).

### Финальная консервативная таблица исходов

| Ситуация | `PublishStatus` | `error_code` | Обоснование |
|---|---|---|---|
| `broker.kick()` вернулся без ошибок | **`PUBLISHED`** | `None` | Redis подтвердил `XADD` → можно звать `mark_published()` |
| Неподдерживаемый `(event_type, schema_version)` | **`DEFINITE_FAILURE`** | `UNSUPPORTED_EVENT_TYPE` | До сети; команда не отправлялась |
| Ошибка валидации `OutboxTransportEnvelope` | **`DEFINITE_FAILURE`** | `PUBLISH_VALIDATION_ERROR` | До сети; команда не отправлялась |
| Ошибка `JSONFormatter.dumps()` | **`DEFINITE_FAILURE`** | `PUBLISH_SERIALIZATION_ERROR` | До сети; команда не отправлялась |
| Redis вернул `ResponseError` / `AuthenticationError` | **`DEFINITE_FAILURE`** | `PUBLISH_REJECTED` | Сервер явно отверг команду (`WRONGTYPE`, `OOM`, `WRONGPASS`, `NOPERM`) |
| `TimeoutError` / `RedisTimeoutError` во время `kick()` | **`AMBIGUOUS_FAILURE`** | `PUBLISH_TIMEOUT` | Redis мог уже выполнить `XADD` до таймаута |
| `RedisConnectionError` / `OSError` во время `kick()` | **`AMBIGUOUS_FAILURE`** | `PUBLISH_CONNECTION_ERROR` | Соединение могло оборваться после `XADD` |
| Любой другой `RedisError` во время `kick()` | **`AMBIGUOUS_FAILURE`** | `PUBLISH_AMBIGUOUS_OUTCOME` | Консервативный исход при неопределенности |
| `asyncio.CancelledError` во время `kick()` | *(пробрасывается вверх)* | `PUBLISH_AMBIGUOUS_OUTCOME` (в логе) | Не глотается, не помечается `published_at`, аренда истечет и восстановится |

*(Коды `PUBLISH_BROKER_ERROR`, `SERIALIZATION_ERROR`, `UNKNOWN_DISPATCH_ERROR` сохранены в `ALLOWED_OUTBOX_ERROR_CODES` для обратной совместимости с ранее созданными записями/тестами.)*

---

## 3. Семантика отмены (`asyncio.CancelledError`) и дубликатов

- При отмене корутины во время `broker.kick()` исключение **`CancelledError` логируется как ambiguous и немедленно пробрасывается дальше** (не глотается, `published_at` остается `NULL`, чужая аренда не трогается).
- Во всех `AMBIGUOUS_FAILURE` и `DEFINITE_FAILURE` исходах `published_at` **остается `NULL`**, повтор планируется в PostgreSQL, а при повторной публикации сохраняется тот же **`outbox_event_id`** (транспортный `task_id` новый).
- Проверено детерминированными fault-injection тестами (`test_publish_outcome_hardening.py`):
  1. Явные `0` повторов `AsyncRetry(NoBackoff(), 0)` в пуле.
  2. Реальный `XADD` выполнен → имитация `RedisConnectionError` / `RedisTimeoutError` до возврата ответа → **`AMBIGUOUS_FAILURE`** → retry → **2 записи в Redis с одинаковым `outbox_event_id` и разными `task_id`**.
  3. Реальный `WRONGTYPE` от Redis `8.12.2` → **`DEFINITE_FAILURE` (`PUBLISH_REJECTED`)**.
  4. `CancelledError` во время `kick()` → проброс, `published_at IS NULL`, аренда сохранена до истечения и успешно перехватывается.

---

## 4. Ограничения

- Даже при `DEFINITE_FAILURE` по `PUBLISH_REJECTED` ошибка относится к конкретной попытке `XADD` (на уровне `redis-py`, если соединение не оборвано).
- Реальная отмена `asyncio.CancelledError` не предотвращает уже отправленный в сокет `XADD` — ожидаемое *at-least-once* поведение.
- Бизнес-DLQ (`failed_jobs`), лимит попыток и consumer-side idempotency registry еще не реализованы.
