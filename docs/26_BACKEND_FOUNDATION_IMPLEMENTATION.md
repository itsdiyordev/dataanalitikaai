# Реализация фундамента Backend (Backend Foundation Implementation)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `26_BACKEND_FOUNDATION_IMPLEMENTATION.md` |
| **Задача** | TASK 1.3 — Backend Foundation Implementation |
| **Расположение** | `apps/api/` |
| **Версия пакета** | `autonomous-data-analyst-api` `0.1.0` |
| **Стек** | Python 3.12+, FastAPI, Pydantic v2, Pydantic Settings, Uvicorn, uv, Ruff, mypy, pytest |
| **Статус** | Фундамент реализован и проверен; бизнес-модули, БД, Redis, Auth, LLM и DuckDB **не** реализованы |

---

## 1. Реализованная структура `apps/api/`

```text
apps/api/
  pyproject.toml                              # PEP 621, Hatchling, Ruff, pytest, mypy strict
  uv.lock                                     # Реальный lockfile (37 разрешенных пакетов)
  .env.example                                # Несекретный шаблон настроек только для API
  src/autonomous_data_analyst/
    __init__.py                               # __version__
    main.py                                   # ASGI entry point: app = create_app()
    bootstrap/
      __init__.py
      app.py                                  # create_app(), lifespan, CORS, API_V1_PREFIX
      config.py                               # Pydantic Settings, валидация инвариантов
      logging.py                              # JSON logging + ContextVar trace_id
      middleware.py                           # Pure ASGI: trace_id, timing, security headers
      error_handlers.py                       # Единый ErrorEnvelope (422, HTTP, 500)
      health.py                               # GET /health/live, GET /health/ready
    modules/                                  # Только placeholders (бизнес-логика не начата)
    ports/                                    # Placeholder для портов инверсии зависимостей
    shared/                                   # Placeholder для минимальных тех. примитивов
  tests/
    unit/
      test_config.py
      test_logging.py
    integration/
      test_app_and_health.py
      test_middleware_and_errors.py
```

---

## 2. Запуск приложения (локально, PowerShell)

```powershell
cd apps/api
uv sync --all-groups
uv run uvicorn autonomous_data_analyst.main:app --reload
```

По умолчанию сервер слушает `http://127.0.0.1:8000` (OpenAPI `/docs` и `/openapi.json` включены в `development` и отключены по умолчанию в `production`).

---

## 3. Конфигурация и окружение (`bootstrap/config.py`)

Переменные окружения соответствуют проектной документации ([.env.example](../.env.example) и [apps/api/.env.example](../apps/api/.env.example)):

| Переменная | Назначение | Default |
|---|---|---|
| `APP_NAME` | Отображаемое имя приложения | `Autonomous AI Data Analyst Platform` |
| `APP_ENV` | `development` / `test` / `staging` / `production` | `development` |
| `APP_DEBUG` | Debug-режим (**запрещен** в `production`) | `false` |
| `APP_DEFAULT_LOCALE` | Язык по умолчанию (`en` / `ru`, `ADR-006`) | `en` |
| `API_HOST`, `API_PORT` | Хост и порт сервера | `127.0.0.1`, `8000` |
| `API_CORS_ORIGINS` | Явный список допустимых Origins (comma-separated) | `http://localhost:3000` |
| `API_CORS_ALLOW_CREDENTIALS` | Разрешать credentials (**запрещен** `*` при `true`) | `true` |
| `LOG_LEVEL` | Уровень логирования (`DEBUG`–`CRITICAL`) | `INFO` |
| `TRACE_ID_HEADER` | Имя заголовка корреляции | `X-Request-Id` |
| `TRACE_ID_MAX_LENGTH` | Максимальная длина входящего `trace_id` | `64` |
| `OPENAPI_ENABLED` | Явное управление `/docs` и `/openapi.json` (`None` = выкл. в `production`) | `None` |

**Разделение окружений:** `apps/api/.env.example` содержит **только** настройки фундамента API. Будущий `workers/analytics_worker/` остается полностью независимым проектом и никогда не должен получать `POSTGRES_*`, `REDIS_*`, `JWT_*` или `LLM_*` (`SEC-028`).

---

## 4. Health Endpoints (`bootstrap/health.py`)

- `GET /health/live` → `200 OK`, подтверждает, что процесс отвечает (`checks: {"application": "ok"}`).
- `GET /health/ready` → `200 OK` после инициализации lifespan (или `503` до запуска), **честно** возвращает:
  ```json
  {
    "status": "ok",
    "check": "ready",
    "version": "0.1.0",
    "checks": {
      "application": "ok",
      "database": "not_configured",
      "redis": "not_configured"
    }
  }
  ```
  PostgreSQL и Redis **не** подключены в TASK 1.3 и не выдаются за «здоровые».

---

## 5. Структурированное логирование и Request Tracing

- **Формат:** однострочный JSON в `stdout` (стандартный `logging` без лишних зависимостей) с полями: `timestamp` (UTC ISO-8601), `level`, `logger`, `message`, `trace_id`, `environment`, `app_name` и безопасными `extra`-полями (`event`, `method`, `path`, `status_code`, `latency_ms`).
- **Trace ID (`RequestContextMiddleware`, pure ASGI):**
  - Проверяет входящий `X-Request-Id` (`^[A-Za-z0-9._-]+$`, длина `1..64`); невалидные/чрезмерно длинные значения безопасно заменяются на `req_<uuid4_hex>`.
  - Пробрасывается через `ContextVar` (гарантированно сбрасывается в `finally`, без утечки между параллельными запросами) и возвращается в заголовке ответа.
  - Тела запросов/ответов, `Authorization`, cookies, пароли, ключи и сырые данные **не** логируются.
- **Базовые security-заголовки:** `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`.

---

## 6. Формат ошибок (`bootstrap/error_handlers.py`)

Единый `ErrorEnvelope` по [22_API_AND_INTERNAL_CONTRACTS.md](./22_API_AND_INTERNAL_CONTRACTS.md):
```json
{
  "error": {
    "code": "VALIDATION_ERROR",
    "message": "Request validation failed.",
    "details": [{ "loc": ["body", "count"], "type": "int_parsing", "message": "..." }],
    "retryable": false
  },
  "meta": { "trace_id": "req_..." }
}
```
- `422 RequestValidationError` → санированный список ошибок без сырого входного тела.
- `StarletteHTTPException` → стандартные коды (`BAD_REQUEST`, `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, и др.); сообщения `5xx` скрываются.
- Неожиданные исключения → `500 INTERNAL_SERVER_ERROR` с безопасным сообщением (stack trace пишется только в серверный лог).

---

## 7. CORS и безопасность

- Явный список origins, ограниченные методы (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS`) и заголовки (`Authorization`, `Content-Type`, `Idempotency-Key`, `TRACE_ID_HEADER`).
- Валидация запрещает `origin='*'` одновременно с `allow_credentials=true`.
- **Важно:** аутентификация и CSRF-защита **не** реализованы в TASK 1.3; при внедрении cookie-based auth (`ADR-002`) потребуется отдельная реализация CSRF-защиты.

---

## 8. Зависимости (`apps/api/uv.lock`)

- **Runtime:** `fastapi`, `uvicorn[standard]`, `pydantic`, `pydantic-settings` (+ транзитивные, включая `python-dotenv`, `starlette`, `anyio`).
- **Dev group:** `pytest`, `httpx`, `httpx2` (для устранения `StarletteDeprecationWarning` в `starlette.testclient`, TASK 1.3.1), `ruff`, `mypy`.
- Точные версии зафиксированы в `apps/api/uv.lock`. Зависимости будущих фаз (SQLAlchemy, Alembic, Redis, Taskiq, DuckDB, Polars, LLM SDK) **не** добавлялись. `httpx2` находится исключительно в `dev`-группе, не в production runtime.

---

## 9. Команды проверки (PowerShell)

```powershell
cd apps/api
uv sync --all-groups
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy src
```

---

## 10. Известные ограничения и будущие точки интеграции

- `database` и `redis` в `/health/ready` помечены как `not_configured` до реализации соответствующей интеграции.
- Роутер `/api/v1` зарегистрирован через `register_api_routers()` и пока не содержит доменных эндпоинтов.
- Будущая интеграция: `identity`, `workspaces`, `datasets`, `analyses`, `artifacts`, `audit`, `settings`, `ports/`, `PostgreSQL` + `Alembic`, `Redis` + `Taskiq` + `outbox_dispatcher`, изолированный `analytics_worker` (`SEC-028`) и `LLM Gateway`.
- `StarletteDeprecationWarning` про `httpx`/`httpx2` устранен в TASK 1.3.1 добавлением `httpx2` в `dev`-группу зависимостей (0 warnings в `pytest`).
