# Структура репозитория и соглашения разработки

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `25_REPOSITORY_STRUCTURE_AND_CONVENTIONS.md` |
| **Версия** | `v1.1.0-arch-draft` (TASK 1.2) |
| **Базируется на** | `16_SYSTEM_ARCHITECTURE.md` – `24_ARCHITECTURE_TRACEABILITY_MATRIX.md`, `ADR-001`–`ADR-008` |
| **Статус** | Инициализирована структура и конфигурации (код приложения **не** реализован) |

---

## 1. Почему выбрана структура Monorepo

1. **Единый источник правды:** документация, API, Frontend, Workers и общие контракты версионируются согласованно в одном репозитории.
2. **Удобство для AI coding agents (Antigravity IDE):** агенты видят архитектурные границы, ADR, контракты и соседние слои без переключения между несколькими репозиториями.
3. **Модульный монолит с раздельными рантаймами:** единый репозиторий **не** означает единый процесс — `api`, `taskiq_worker`, `outbox_dispatcher` и изолированный `analytics_worker` физически разделены на уровне каталогов и зависимостей (`16_SYSTEM_ARCHITECTURE.md`).
4. **Анти-хаос:** вместо преждевременных 30 пустых микро-пакетов созданы только необходимые базовые домены для M1/M2 и четких границ роста.

---

## 2. Маппинг каталогов на утвержденную архитектуру

### 2.1 Backend (`apps/api/src/autonomous_data_analyst/`)

| Каталог | Статус (TASK 1.2) | Соответствующие модули (`17_BACKEND_COMPONENT_DESIGN.md`) | Фаза |
|---|---|---|---|
| `bootstrap/` | Placeholder | Composition root, сборка DI/порта, жизненный цикл | Phase 1.2/1.3 |
| `modules/identity/` | Placeholder | `BCM-01` Identity & Auth (`MOD-02`), `BCM-02` User Mgmt (`MOD-01`) | Phase 1 |
| `modules/workspaces/` | Placeholder | `BCM-03` Workspace Mgmt (`MOD-29`) | Phase 1 (orgs Ph4) |
| `modules/datasets/` | Implemented (registry foundation) | `BCM-04` Dataset Mgmt (`MOD-05`, `TASK 2.1`: `datasets`, `dataset_versions`, `0007`); Upload/Parsing/Profiling/Quality — later Ph2 | M1 (Ph2; live Ph5) |
| `modules/analyses/` | Placeholder | `BCM-07` Orchestration (`MOD-09`, `10`, `16`), `BCM-08` LLM Gateway, `BCM-09` Query Planning (`MOD-11`, `12`), `BCM-10` SQL Validation (`MOD-14`), `BCM-11` Visualization (`MOD-18`), `BCM-13` Reports (`MOD-22`) | M1 shell / M2 (Ph3) |
| `modules/artifacts/` | Placeholder | `BCM-12` Artifact Management (`StorageBackend` фасад, SHA-256, cleanup) | Phase 1–2 |
| `modules/audit/` | Implemented (foundation) | `BCM-14` Audit Logging (`MOD-28`, append-only hash-chain, `TASK 1.10`; Audit Center / Phase 4 deferred) | Phase 1 (ext. Ph2–4) |
| `modules/settings/` | Placeholder | `BCM-15` Settings & Localization (`MOD-01`, `ADR-006`) | Phase 1 |
| `ports/` | Placeholder | Интерфейсы инверсии зависимостей: `AuthProvider`, `StorageBackend`, `JobDispatch`, `AnalyticsExecutor`, `LLMProvider` | Phase 1.3+ |
| `shared/` | Placeholder | **Строго** минимальные технические примитивы (correlation ID, базовые ошибки) — не свалка! | Phase 1.3+ |

### 2.2 Frontend (`apps/web/src/`)

| Каталог | Статус (TASK 1.2) | Соответствующие модули (`18_FRONTEND_ARCHITECTURE.md`) | Фаза |
|---|---|---|---|
| `app/` | Placeholder | Маршруты Next.js App Router (`(auth)`, `(app)`) | TASK 1.4+ |
| `features/auth/` | Placeholder | `FEM-01` Auth & Session Client | Phase 1 / 1.4 |
| `features/dashboard/` | Placeholder | `FEM-02` Dashboard | M1 (Ph2) |
| `features/datasets/` | Placeholder | `FEM-03` Catalog, `FEM-04` Upload Wizard, `FEM-05` Profiling & Quality | M1 (Ph2) |
| `features/analysis/` | Placeholder | `FEM-06`–`FEM-08`, `FEM-10`–`FEM-12` (Workspace, SQL, Results, Evidence, Clarification, Saved) | M1/M2 |
| `features/visualizations/` | Placeholder | `FEM-09` Apache ECharts Adapter (`ChartSpec`) | M1/M2 |
| `components/ui/` | Placeholder | Переиспользуемые UI-примитивы | TASK 1.4+ |
| `components/layout/` | Placeholder | Оболочка приложения (навигация, header, 3-панельный каркас) | TASK 1.4+ |
| `lib/api/` | Placeholder | `FEM-14` OpenAPI REST-клиент и SSE-хуки | TASK 1.4+ |
| `lib/auth/` | Placeholder | Клиентские хелперы сессии | TASK 1.4+ |
| `lib/i18n/` | Placeholder | `FEM-13` i18n-провайдер (`en` default / `ru`) | TASK 1.4+ |
| `messages/en/`, `messages/ru/` | Placeholder | Словари переводов EN и RU | TASK 1.4+ |

### 2.3 Workers, Contracts и инфраструктурные границы

| Каталог | Назначение | Изоляция / Примечание |
|---|---|---|
| `workers/taskiq_worker/` | Фоновые задачи (`Taskiq + Redis`) | `non-root`; не исполняет DuckDB LLM SQL напрямую |
| `workers/outbox_dispatcher/` | Relay `outbox_events → Redis` | Отдельный легковесный процесс без доменной логики |
| `workers/analytics_worker/` | **Изолированный** контур DuckDB (`SEC-028`) | Отдельный `pyproject.toml`; **запрещено** делить конфиг/секреты `POSTGRES_*`/`REDIS_*`/`JWT_*`/`LLM_*` |
| `packages/contracts/` | Общие версионируемые схемы (`ChartSpec`, SSE, RPC) | Без бизнес-логики |
| `infra/docker/`, `infra/scripts/` | Будущие Dockerfile/Compose и ops-скрипты | В TASK 1.2 пустые (`.gitkeep`) |
| `scripts/` | Скрипты автоматизации разработки | Placeholder |
| `tests/e2e/`, `tests/security/`, `tests/fixtures/` | Сквозные `Playwright`, security regression (`SQLGlot`/DuckDB/IDOR/zip-bomb) и тестовые фикстуры | Placeholder |
| `.github/workflows/` | Будущие CI-пайплайны | Placeholder |

---

## 3. Где живут общие контракты и как добавлять новые модули

- **Общие контракты между сервисами/языками** (`ChartSpec`, `AnalyticsExecutor` JSON, SSE payloads) размещаются в `packages/contracts/schemas/` и сопровождаются примерами в `packages/contracts/examples/`.
- **Добавление нового будущего модуля** (например, `semantic_layer` в Phase 5 или `ml` в Phase 6):
  1. Убедиться, что модуль предусмотрен ADR / `04_FUNCTIONAL_MODULE_CATALOG.md`.
  2. Создать подпакет в `apps/api/src/autonomous_data_analyst/modules/<name>/` по слоистому шаблону (`router`, `schemas`, `service`, `repository`, `ports`, `errors`).
  3. Добавить зависимости строго в одном направлении (без циклов — проверить `import-linter` при настройке CI).
  4. Обновить `17_BACKEND_COMPONENT_DESIGN.md`, `24_ARCHITECTURE_TRACEABILITY_MATRIX.md` и `13_CHANGELOG.md`.

---

## 4. Явно отложенные функции (не создавать каталоги заранее)

Не созданы преждевременные реализации для:
- `MOD-08` Data Cleaning Assistant (P1).
- `MOD-13` Text-to-Python и Python Sandbox (`OD-006` — **OPEN**).
- `MOD-17` расширенная статистика / A/B-тестирование.
- `MOD-19`–`MOD-21` Automated Insights, RCA, Anomaly Detection (Phase 5).
- `MOD-23` Live DB Connectors и `MOD-24` Semantic Layer (Phase 5).
- `MOD-25`–`MOD-27` ML Workspace, MLflow, Model Monitoring (Phase 6).
- `MOD-30` SaaS Subscriptions & Billing (Phase 6).

---

## 5. Проверка локального инструментария (факт на момент TASK 1.2)

При инспекции рабочего окружения в рамках TASK 1.2:
- **Docker Desktop CLI path:** присутствует (`C:\Program Files\Docker\Docker\resources\bin`).
- **Не обнаружены в PATH и стандартных путях:** `git`, реальный интерпретатор `python` 3.12+ (в PATH только WindowsApps alias), `uv`, `node`, `pnpm`, `npm`.
- **Действия:** фейковые lockfile (`uv.lock`, `pnpm-lock.yaml`) и фейковый `.git` **не** создавались; зависимости **не** устанавливались.

### Необходимая установка для владельца проекта перед TASK 1.3 / 1.4
1. **Git for Windows** → затем в корне репозитория выполнить `git init -b main` (без создания remote и коммитов до готовности).
2. **Python 3.12+** и **`uv`** (для `apps/api/` и `workers/`).
3. **Node.js (LTS)** и **`pnpm`** (для `apps/web/`).
