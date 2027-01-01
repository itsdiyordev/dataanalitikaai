# Реализация фундамента БД PostgreSQL (Database Foundation Implementation)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `28_DATABASE_FOUNDATION_IMPLEMENTATION.md` |
| **Задача** | TASK 1.5 — PostgreSQL Database Foundation Implementation |
| **Расположение** | `apps/api/src/autonomous_data_analyst/infrastructure/database/`, `apps/api/migrations/` |
| **Базовый стек** | PostgreSQL `18.x` (тест на `postgres:18.7-alpine`), SQLAlchemy `2.1.10` (`[asyncio]` + `greenlet 3.5.6`), Psycopg `3.3.11` (`[binary]`), Alembic `1.20.1` |
| **Статус** | Фундамент реализован и проверен на реальном PostgreSQL 18.7; **доменные ORM-модели и миграции схем не созданы** |

---

## 1. Структура `infrastructure/database/`

```text
apps/api/
  alembic.ini                                     # Без захардкоженного sqlalchemy.url
  migrations/
    env.py                                        # Async online/offline Alembic env (Settings + SelectorEventLoop on Win)
    script.py.mako
    versions/.gitkeep                             # Пусто намеренно (доменных моделей еще нет)
  src/autonomous_data_analyst/infrastructure/database/
    __init__.py
    base.py                                       # DeclarativeBase, MetaData + NAMING_CONVENTION, UUID/UTC-алиасы
    engine.py                                     # create_database_engine(), DatabaseManager, redact_database_url()
    session.py                                    # create_session_factory(), session_scope()
    dependencies.py                               # get_db_manager(), get_db_session()
    health.py                                     # check_database_health() -> SELECT 1
    model_registry.py                             # get_target_metadata() (явная регистрация будущих моделей)
```

---

## 2. Ключевые решения конфигурации

- **Диалект:** строго `postgresql+psycopg://` (без `asyncpg` и `psycopg2`).
- **Защита секрета:** `DATABASE_URL` хранится как `SecretStr | None` в `Settings` (`bootstrap/config.py`); пароль маскируется через `redact_database_url()` и никогда не попадает в логи, health-ответы или сообщения об ошибках.
- **Пул соединений (консервативные defaults):**
  - `DB_POOL_SIZE=5`
  - `DB_MAX_OVERFLOW=5`
  - `DB_POOL_TIMEOUT=30`
  - `DB_POOL_RECYCLE=1800`
  - `DB_POOL_PRE_PING=true`
  - `DB_CONNECT_TIMEOUT_SECONDS=5`
  - `DB_STATEMENT_TIMEOUT_MS=15000`
- **Жизненный цикл:** один `DatabaseManager` (`AsyncEngine`) на процесс создается в FastAPI `lifespan` (если `DATABASE_URL` задан), хранится в `app.state.db_manager` и корректно освобождается (`await db_manager.dispose()`) при остановке. `Base.metadata.create_all()` в приложении **никогда** не вызывается.
- **Управление транзакциями:** `get_db_session` и `session_scope` выдают отдельную `AsyncSession` на запрос, выполняют откат незафиксированных изменений при ошибке/выходе и закрывают сессию — **без автоматического commit**. Будущие сервисы управляют транзакцией явно:
  ```python
  async with session.begin():
      ...
  ```

---

## 3. Интеграция с Health Endpoints (`bootstrap/health.py`)

- **`GET /health/live`** — не зависит от PostgreSQL (`200 OK`, если процесс отвечает).
- **`GET /health/ready`** — выполняет реальный `SELECT 1`:
  - БД подключена → `200 OK`, `database: "ok"`, `redis: "not_configured"`.
  - БД не настроена → `503 Service Unavailable`, `database: "not_configured"`.
  - БД недоступна → `503 Service Unavailable`, `database: "unavailable"`.
  - В ответе **никогда** не раскрываются `DATABASE_URL`, хост, порт, пользователь, пароль, SQL или traceback.

---

## 4. Alembic и процесс миграций

- `alembic.ini` **не** содержит `sqlalchemy.url` — URL берется в runtime из Pydantic Settings (`DATABASE_URL`).
- Поддерживаются **offline** и **online** async-режимы с `compare_type=True` и `NullPool`.
- На Windows в `migrations/env.py` используется `asyncio.SelectorEventLoop` (обязательное требование Psycopg 3 async на Windows).
- Каталог `migrations/versions/` **намеренно пуст** — доменные ORM-модели появятся в последующих задачах. **Запрещено** создавать фейковые таблицы/ревизии или заменять Alembic вызовом `create_all()`.

### Команды (PowerShell, из `apps/api`)
```powershell
uv sync --all-groups
uv run alembic heads
uv run alembic history
# Online-проверка (при заданном DATABASE_URL):
uv run alembic current
```

---

## 5. Временная тестовая БД (PostgreSQL 18.7)

```powershell
# Пример одноразового контейнера (только loopback, без volume, без Compose):
docker run --rm -d --name ada_tmp_pg18 `
  -e POSTGRES_USER=ada_test_user `
  -e POSTGRES_PASSWORD=<local_temp_password> `
  -e POSTGRES_DB=ada_test_db `
  -p 127.0.0.1:55432:5432 `
  postgres:18.7-alpine

$env:TEST_DATABASE_URL="postgresql+psycopg://ada_test_user:<local_temp_password>@127.0.0.1:55432/ada_test_db"
cd apps/api
uv run pytest -v
Remove-Item Env:TEST_DATABASE_URL
docker stop ada_tmp_pg18
```

Без заданного `TEST_DATABASE_URL` реальные PostgreSQL-тесты в `tests/integration/test_database_integration.py` явно пропускаются (`skipped`).

---

## 6. Безопасность и известные ограничения

- **На Windows** `Psycopg 3` async требует `SelectorEventLoop` (в тестах и `migrations/env.py` настроено явно; в Linux/Docker используется нативный `epoll`).
- **PostgreSQL Row-Level Security (RLS)** **не** реализован — открытое решение **`OD-014` остается `OPEN`**.
- **Будущие требования:** отдельные роли БД с наименьшими привилегиями (migration role vs runtime app role), строгая авторизация по `workspace_id`, оценка RLS в Phase 4.
- Frontend и `workers/analytics_worker/` **не** имеют доступа и credentials к PostgreSQL (`SEC-028`).

---

## 7. Проверка совместимости API runtime на Windows (TASK 1.5.1)

Эмпирически проверено на одноразовых контейнерах `postgres:18.7-alpine` (`Python 3.12.16`, `Uvicorn 0.58.0`, `FastAPI 0.170.9`, `SQLAlchemy 2.1.10`, `Psycopg 3.3.11`).

### Причина различий режимов Uvicorn на Windows
В `uvicorn.loops.asyncio.asyncio_loop_factory` (`Uvicorn 0.58.0`):
```python
def asyncio_loop_factory(use_subprocess: bool = False):
    if sys.platform == "win32" and not use_subprocess:
        return asyncio.ProactorEventLoop
    return asyncio.SelectorEventLoop
```
- **Single-process (`use_subprocess=False`)** на Windows использует `ProactorEventLoop`, который **не поддерживается** `Psycopg 3` async (`psycopg.InterfaceError`).
- **Режим `--reload` (`use_subprocess=True`)** использует `SelectorEventLoop` и работает с `Psycopg 3` async нативно.

### Матрица результатов

| Режим запуска (`apps/api`) | `/health/live` | `/health/ready` | PG backends (под нагрузкой) | Остановка (`CTRL_BREAK_EVENT`) | Причина / примечание |
|---|---|---|---|---|---|
| `uvicorn autonomous_data_analyst.main:app` (без `--reload`) | `200 OK` | `503 Service Unavailable` (`database: "unavailable"`) | `0` | `forced=False`, `app_shutdown=True`, `rc=3` | `ProactorEventLoop` → `psycopg.InterfaceError` до подключения; пароль не утекает |
| `uvicorn autonomous_data_analyst.main:app --loop asyncio` (без `--reload`) | `200 OK` | `503 Service Unavailable` | `0` | Завершено тестом | Тот же `ProactorEventLoop` при `use_subprocess=False` |
| **`uvicorn autonomous_data_analyst.main:app --reload`** | **`200 OK`** | **`200 OK` (`database: "ok"`, `redis: "not_configured"`)** | **`1`** (переиспользование) | `forced=False`, `app_shutdown=True`, `rc=3221225786` (`0xC000013A`), **PG backends после остановки = `0`** | `SelectorEventLoop`; пароль в ответах и логах отсутствует |

> **Почему глобальный `WindowsSelectorEventLoopPolicy` НЕ добавлялся в код приложения:** глобальное переопределение политики цикла событий влияет на subprocess-операции на Windows (инструменты сборки, будущие worker/CLI-вызовы). В production (Linux-контейнеры) используется нативный `epoll`, а для локальной разработки на Windows достаточно стандартного флага `--reload`.

### Проверенные параметры БД и пула
- **`DB_STATEMENT_TIMEOUT_MS`:** передается в `connect_args={"options": "-c statement_timeout=..."}` (`infrastructure/database/engine.py`).
  - Значение по умолчанию `15000` → `SHOW statement_timeout` = `15s`.
  - Контрольный тест с `DB_STATEMENT_TIMEOUT_MS=1000`: `SHOW statement_timeout` = `1s`; `pg_sleep(0.2)` выполнен (`206ms`); `pg_sleep(3)` отменен PostgreSQL (`QueryCanceled`, `1003ms`, утечек пароля/URL нет); последующий `SELECT 1` на том же пуле вернул `1`.
- **Пул и очистка:** после 5 ошибочных запросов `SELECT 1 / 0` внутри `session_scope` — `checkedout=0`. При `pool_size=2, max_overflow=1, pool_timeout=1.0` 3 одновременных соединения успешны (`checkedout=3, overflow=1`), 4-е получает `sqlalchemy.exc.TimeoutError`, после закрытия `checkedout=0`.
- **Корректное завершение (`dispose`):** подтверждено и в live `uvicorn --reload` (`app_shutdown`, `0` backends в PG после остановки), и через `app.router.lifespan_context` (`app.state.db_manager is None`, `0` backends после выхода).

### Рекомендуемая команда локальной разработки на Windows (из `apps/api`)
```powershell
uv run uvicorn autonomous_data_analyst.main:app --reload
```
Если на Windows когда-либо потребуется запуск **без** `--reload` с подключением к PostgreSQL, следует использовать либо Linux-контейнер (Docker), либо явную фабрику `SelectorEventLoop` в отдельном dev-раннере (не меняя глобальную политику приложения).
