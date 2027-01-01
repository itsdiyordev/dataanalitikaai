# Правила разработки и внесения изменений (CONTRIBUTING)

## Autonomous AI Data Analyst Platform

> **Текущий этап:** `TASK 1.2 — Repository Structure & Project Initialization`. Бизнес-логика, UI-страницы, API-эндпоинты, миграции и Docker-инфраструктура **не** реализованы.

---

## 1. Структура репозитория

Подробное описание границ и маппинг на `BCM-01`–`BCM-15` / `FEM-01`–`FEM-14` находятся в [docs/25_REPOSITORY_STRUCTURE_AND_CONVENTIONS.md](./docs/25_REPOSITORY_STRUCTURE_AND_CONVENTIONS.md).

- `apps/api/` — модульный монолит backend (Python 3.12+, FastAPI, Pydantic).
- `apps/web/` — веб-интерфейс frontend (Next.js, React, TypeScript, Apache ECharts).
- `workers/taskiq_worker/` — фоновые задачи (Taskiq + Redis).
- `workers/outbox_dispatcher/` — relay-диспетчер transactional outbox.
- `workers/analytics_worker/` — **изолированный** контур DuckDB (`SEC-028`, без секретов API/DB/Redis/LLM).
- `packages/contracts/` — версионируемые JSON Schema контракты и примеры payload.
- `infra/` — будущие Docker/Compose и инфраструктурные скрипты.
- `tests/` — сквозные (`e2e`), security (`security`) тесты и фикстуры (`fixtures`).
- `docs/` — единый источник правды (PRD, SRS, ADR, архитектура, диаграммы).

---

## 2. Правила именования (Naming Conventions)

| Область | Конвенция | Пример |
|---|---|---|
| Python-модули, пакеты, файлы | `snake_case` | `query_validator.py`, `outbox_dispatcher` |
| Python-классы, схемы Pydantic | `PascalCase` | `AnalysisPlan`, `ChartSpec` |
| Константы (Python / TS) | `UPPER_SNAKE_CASE` | `MAX_UPLOAD_SIZE_BYTES` |
| React-компоненты (файлы) | `PascalCase` | `EvidencePanel.tsx`, `ChartRenderer.tsx` |
| TypeScript-утилиты и хуки | `camelCase` | `formatMetric.ts`, `useJobEvents.ts` |
| Маршруты REST API | `kebab-case`, префикс `/api/v1` | `/api/v1/analysis-sessions` |
| Идентификаторы требований | Префикс + номер (не перенумеровывать!) | `FR-045`, `SEC-028`, `ADR-007` |

---

## 3. Владение модулями и правила зависимостей

1. Каждый модуль отвечает ровно за одну доменную область.
2. **Запрещены циклические зависимости** между модулями (`BCM-01`–`BCM-15`).
3. Каталог `shared/` предназначен **только** для минимальных технических примитивов (correlation ID, базовые типы ошибок). Не превращать его в «свалку» доменного кода.
4. `workers/analytics_worker/` **никогда** не импортирует привилегированный код или конфигурацию из `apps/api/`.
5. Любой новый AI-агент или разработчик перед изменением архитектуры проверяет ADR (`docs/architecture/adr/`).

---

## 4. Работа с ветками и коммитами

Рекомендуемая схема веток:
- `main` — стабильная защищенная ветка.
- `feature/<short-name>` — новая функциональность (со ссылкой на `FR-XXX` / `TASK`).
- `fix/<short-name>` — исправление дефектов.
- `refactor/<short-name>` — рефакторинг без изменения поведения.
- `docs/<short-name>` — изменения документации.

Формат коммитов — **Conventional Commits**:
- `feat(datasets): add upload validation skeleton`
- `fix(sql-validator): block nested COPY statements`
- `docs(adr): update OD-008 status`
- `chore(repo): initialize project config`

*Примечание:* все коммиты, пуши и управление удаленным репозиторием контролируются владельцем проекта.

---

## 5. Управление секретами

- Реальные `.env`-файлы, пароли, JWT-ключи, API-ключи LLM и сертификаты **строго запрещено** коммитить в Git.
- Используйте `.env.example` как несекретный шаблон.
- `analytics_worker` должен получать отдельное минимальное окружение без `POSTGRES_*`, `REDIS_*`, `JWT_*` и `LLM_*`.

---

## 6. Правила тестирования и обновления документации

1. Каждая функциональная задача должна ссылаться на ID требований (`FR`/`NFR`/`SEC`/`AIR`) и покрывать соответствующие `AC`.
2. Критические зоны (`Auth`, `Workspace Isolation`, `SQLGlot AST`, `DuckDB lockdown`, `File Upload`) требуют автотестов до закрытия фазы.
3. Любое отклонение от принятого ADR оформляется обновлением/новым ADR и записью в [docs/13_CHANGELOG.md](./docs/13_CHANGELOG.md).
4. Не заявляйте, что тесты прошли или защита работает, если соответствующие проверки фактически не запускались.

---

## 7. Принципы локальной разработки (для Vibe Coding)

- Инструментарий: **Python 3.12+**, **`uv`**, **`Ruff`**, **`pytest`**, **Node.js LTS**, **`pnpm`**, **Docker Desktop**.
- Поддерживайте единую кодировку **UTF-8** и окончания строк **LF** (настроено в `.editorconfig` и `.gitattributes`).
- Не добавляйте зависимости без явного обоснования задачей.
