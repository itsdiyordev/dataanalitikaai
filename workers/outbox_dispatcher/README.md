# `outbox_dispatcher` — Независимый PostgreSQL → Redis Streams Outbox Dispatcher

> **Статус:** TASK 1.7.4 — реализованы `claim_batch()`, `renew_lease()`, `mark_published()`, `release_for_retry()`, `TaskiqRedisPublisher` (`RedisStreamBroker.kick()`), статический allowlist маршрутов и непрерывный runner (`python -m outbox_dispatcher`). **Бизнес-обработчики и DLQ НЕ реализованы.**

- **Независимое окружение:** собственные `pyproject.toml`, `uv.lock`, `.venv` (`sqlalchemy==2.1.10`, `psycopg[binary]==3.3.11`, `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`, **без `FastAPI`**).
- **SQL-права:** используйте логин с членством в роли `ada_outbox_dispatcher` из [infra/postgres/01_create_outbox_dispatcher_role.sql](../../infra/postgres/01_create_outbox_dispatcher_role.sql).
- **Запуск (PowerShell, из `workers/outbox_dispatcher`):**
  ```powershell
  uv sync --all-groups
  uv run python -m outbox_dispatcher
  ```
- **Проверки:**
  ```powershell
  uv lock --check
  uv run ruff check .
  uv run ruff format --check .
  uv run mypy src
  uv run pytest -v -W default
  ```
- **Документация:** [docs/35](../../docs/35_OUTBOX_DISPATCHER_CLAIM_AND_LEASE_ENGINE.md), [docs/36](../../docs/36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md).
