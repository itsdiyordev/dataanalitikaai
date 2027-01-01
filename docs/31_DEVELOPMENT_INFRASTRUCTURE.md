# Локальная инфраструктура разработки (Docker Compose, Redis и Taskiq Worker)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `31_DEVELOPMENT_INFRASTRUCTURE.md` |
| **Задача** | TASK 1.7 — Development Infrastructure: Docker Compose, Redis & Taskiq Worker Foundation |
| **Конфигурация Compose** | `infra/docker/compose.dev.yml` (только dev) |
| **Pinned образы** | `postgres:18.7-alpine`, `redis:8.12.2-alpine` |
| **Статус** | Инфраструктура реализована и проверена локально; **`Transactional Outbox`, бизнес-задачи и production-деплой НЕ реализованы** |

---

## 1. Локальная архитектура (4 независимых процесса)

1. **PostgreSQL** (`postgres:18.7-alpine`, Docker Compose) — авторитетное хранилище состояния.
2. **Redis** (`redis:8.12.2-alpine`, Docker Compose) — транспорт/очередь для Taskiq (не источник бизнес-истины).
3. **FastAPI API** (`apps/api/`, отдельный Python `.venv`).
4. **Taskiq Worker** (`workers/taskiq_worker/`, отдельный Python `.venv`, без `FastAPI` и `autonomous_data_analyst`).

*(Frontend `apps/web/`, `outbox_dispatcher` и изолированный `analytics_worker` остаются отдельными границами.)*

---

## 2. Топология Docker Compose (`infra/docker/compose.dev.yml`)

- Спецификация Compose без устаревшего поля `version:`.
- Изолированная сеть: `ada_dev_internal` (`bridge`).
- Публикация портов **строго на `127.0.0.1`** (нет внешнего доступа):
  - `postgres`: `127.0.0.1:${POSTGRES_PORT:-5432}:5432`
  - `redis`: `127.0.0.1:${REDIS_PORT:-6379}:6379`
- Именованные persistent volumes (сохраняются при `docker compose down`):
  - `ada_postgres_dev_data` → `/var/lib/postgresql` *(официальный путь для PostgreSQL 18, где `PGDATA=/var/lib/postgresql/18/docker`)*
  - `ada_redis_dev_data` → `/data` *(AOF `everysec` + snapshot `save 60 1`)*
- Healthchecks:
  - `postgres`: `pg_isready -U "$${POSTGRES_USER}" -d "$${POSTGRES_DB}"`
  - `redis`: `REDISCLI_AUTH="$$REDIS_PASSWORD" redis-cli ping | grep -q PONG` *(без передачи пароля в аргументе `-a`)*
- Обязательные переменные (`:?`) — никаких небезопасных fallback-паролей в YAML.

---

## 3. Безопасность Redis (local dev)

- Пароль через `--requirepass "$$REDIS_PASSWORD"`.
- `--protected-mode yes`, привязка хост-порта только к `127.0.0.1`.
- Отключены разрушительные команды: `--rename-command FLUSHALL ""` и `--rename-command FLUSHDB ""`.
- В приложении (`apps/api` и `workers/taskiq_worker`) `REDIS_URL` хранится как `SecretStr`, маскируется через `redact_redis_url()` и **никогда** не попадает в логи или ответы `/health/ready`.
- Бизнес-данные, датасеты, артефакты и LLM-результаты **не** хранятся в Redis.

---

## 4. Архитектура Taskiq и семантика доставки

- **Изолированное окружение:** `workers/taskiq_worker/` имеет собственные `pyproject.toml`, `uv.lock`, `.venv` (`taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`, `pydantic-settings==2.16.4`). `taskiq-fastapi` **не** устанавливался.
- **Брокер:** `RedisStreamBroker` (`queue_name=ada:taskiq:stream`, `consumer_group=ada_taskiq_workers`, `mkstream=True`, `xread_block=2000`, `health_check_interval=30`, `retry_on_timeout=False`).
- **Важный инвариант таймаутов:** `effective_socket_timeout_seconds = max(REDIS_SOCKET_TIMEOUT_SECONDS, REDIS_XREAD_BLOCK_MS / 1000 + 2.0)`, чтобы ожидание `XREADGROUP BLOCK` не вызывало ложные `TimeoutError`.
- **Семантика доставки:** *at-least-once* через Redis Streams consumer groups (не *exactly-once*). Будущие бизнес-задачи обязаны быть идемпотентными и запускаться через PostgreSQL `Transactional Outbox` (будет реализован в отдельной следующей задаче).
- **Result Backend:** `RedisAsyncResultBackend` включен только для диагностического smoke-теста с коротким явным TTL (`REDIS_RESULT_EX_TIME_SECONDS=60`, префикс `ada:taskiq:result`).

---

## 5. Поведение Healthchecks (`apps/api/src/autonomous_data_analyst/bootstrap/health.py`)

- **`GET /health/live`:** всегда `200 OK`, если процесс API отвечает (не зависит от PostgreSQL и Redis).
- **`GET /health/ready`:** возвращает **`200 OK`** **только** когда `application == "ok"`, `database == "ok"` (`SELECT 1`) **и** `redis == "ok"` (bounded `PING`).
  - Redis не настроен или недоступен → `503 Service Unavailable`.
  - PostgreSQL не настроен или недоступен → `503 Service Unavailable`.
  - В ответе нет URL, хостов, портов, паролей или traceback.

---

## 6. Переменные окружения

- Корневой [`.env.example`](../.env.example): `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_PORT`, `REDIS_PORT`, `REDIS_PASSWORD`, `REDIS_URL`. *(Отдельный дублирующий `infra/docker/.env.example` намеренно не создавался.)*
- [`apps/api/.env.example`](../apps/api/.env.example): добавлены `REDIS_URL`, `REDIS_CONNECT_TIMEOUT_SECONDS`, `REDIS_SOCKET_TIMEOUT_SECONDS`, `REDIS_HEALTHCHECK_TIMEOUT_SECONDS`.
- [`workers/taskiq_worker/.env.example`](../workers/taskiq_worker/.env.example): `WORKER_ENV`, `WORKER_LOG_LEVEL`, `REDIS_URL`, `REDIS_QUEUE_NAME`, `REDIS_CONSUMER_GROUP`, `REDIS_RESULT_BACKEND_ENABLED`, `REDIS_RESULT_EX_TIME_SECONDS`, `REDIS_CONNECT_TIMEOUT_SECONDS`, `REDIS_SOCKET_TIMEOUT_SECONDS`.

---

## 7. Команды запуска

### Windows (PowerShell)
1. **Docker Compose** (из корня репозитория, после `Copy-Item .env.example .env` и замены плейсхолдеров):
   ```powershell
   docker compose --env-file .env -f infra/docker/compose.dev.yml up -d --wait
   docker compose --env-file .env -f infra/docker/compose.dev.yml ps
   ```
2. **FastAPI API** (из `apps/api`; флаг `--reload` обязателен на Windows для совместимости `Psycopg 3` async с `SelectorEventLoop`):
   ```powershell
   uv sync --all-groups
   uv run uvicorn autonomous_data_analyst.main:app --reload
   ```
3. **Taskiq Worker** (из `workers/taskiq_worker`, в отдельном терминале):
   ```powershell
   uv sync --all-groups
   uv run taskiq worker taskiq_worker.broker:broker taskiq_worker.tasks --workers 1
   ```
4. **Остановка с сохранением данных** (из корня репозитория; **не** добавляйте `-v`!):
   ```powershell
   docker compose --env-file .env -f infra/docker/compose.dev.yml down
   ```

### Linux / macOS
```bash
docker compose --env-file .env -f infra/docker/compose.dev.yml up -d --wait

# Terminal 1 (API)
cd apps/api && uv sync --all-groups && uv run uvicorn autonomous_data_analyst.main:app --reload

# Terminal 2 (Taskiq Worker)
cd workers/taskiq_worker && uv sync --all-groups && uv run taskiq worker taskiq_worker.broker:broker taskiq_worker.tasks --workers 1

# Stop (preserving named volumes)
docker compose --env-file .env -f infra/docker/compose.dev.yml down
```

---

## 8. Диагностическая задача `platform.ping` и завершение работы

- Единственная зарегистрированная задача: `platform.ping(correlation_id: str) -> dict[str, str]`.
- Валидирует `correlation_id` (`^[A-Za-z0-9._:-]{1,64}$`), детерминированно возвращает `{"status": "pong", "correlation_id": ..., "worker": "taskiq_worker"}`.
- Не обращается к PostgreSQL, `StorageBackend`, LLM или пользовательским данным.
- Остановка: `Ctrl+C` / `SIGTERM` (Linux) / `CTRL_BREAK_EVENT` (Windows); воркер корректно логирует `worker_shutdown`, а API закрывает `RedisManager.close()` (`aclose()`) и `DatabaseManager.dispose()`.

---

## 9. Команды проверок и известные ограничения

```powershell
# Валидация Compose
docker compose --env-file .env.example -f infra/docker/compose.dev.yml config --quiet

# apps/api
uv lock --check
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -v -W default

# workers/taskiq_worker
uv lock --check
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -v -W default
```

**Известные ограничения:**
- Локальная конфигурация предназначена **только для разработки** (без TLS `rediss://`, без ACL-пользователей Redis, без ротации секретов и без production hardening).
- В `compose.dev.yml` отсутствуют контейнеры `api`, `taskiq-worker`, `outbox-dispatcher`, `analytics-worker` и `frontend` (запускаются отдельными процессами).
- `Transactional Outbox`, dead-letter queue (`failed_jobs`), идемпотентный реестр бизнес-задач и TLS/ACL для Redis еще **не реализованы**.
