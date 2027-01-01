# `taskiq_worker` — Независимый процесс обработки задач (Taskiq + Redis Stream)

> **Статус:** TASK 1.7 — реализован только диагностический фундамент (`platform.ping`). Бизнес-задачи и `Transactional Outbox` **не** реализованы.

- **Изолированное Python-окружение:** собственные `pyproject.toml`, `uv.lock` и `.venv` (`taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`). Не импортирует `FastAPI`, `autonomous_data_analyst` или `SQLAlchemy`.
- **Брокер:** `RedisStreamBroker` с consumer group, `xread_block=2000`, `health_check_interval=30`, `socket_timeout >= xread_block/1000 + 2` и коротким TTL для диагностического result backend (`60s`).
- **Секреты:** принимает только `REDIS_URL` и параметры воркера; **не** получает JWT, LLM, PostgreSQL, Storage или Analytics Worker credentials.
- **Ограничения:** Redis — транспортная инфраструктура (доставка *at-least-once*), а не источник истины о бизнес-состоянии.

## Локальный запуск (PowerShell, из `workers/taskiq_worker`)

```powershell
Copy-Item .env.example .env  # задайте локальный REDIS_URL
uv sync --all-groups
uv run taskiq worker taskiq_worker.broker:broker taskiq_worker.tasks --workers 1
```

## Проверки

```powershell
uv lock --check
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest -v -W default
```

См. также: [docs/31_DEVELOPMENT_INFRASTRUCTURE.md](../../docs/31_DEVELOPMENT_INFRASTRUCTURE.md).
