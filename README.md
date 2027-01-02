# Autonomous AI Data Analyst Platform

> **Статус проекта:** `Phase 2 — Core Data Analyst (M1): IN PROGRESS (TASK 2.4 — IMPLEMENTED on approved baseline dc8e4c0 | TASK 2.3.2 ACCEPTED: 3c52e36) | Phase 1: COMPLETED / ACCEPTED (TASK 1.12, 36f64c0)`
>
> Реализованы фундаменты **Backend** (`apps/api/`, TASK 1.3–1.3.1), **Frontend** (`apps/web/`, TASK 1.4), **PostgreSQL Database** (TASK 1.5–1.5.1), **Storage** (TASK 1.6–1.6.1), **Docker Compose / Redis / Taskiq Worker** (TASK 1.7–1.7.1.1), сквозной **Transactional Outbox → Outbox Dispatcher → Redis Streams → Taskiq Worker** (TASK 1.7.2–1.7.4.1, фикс heartbeat TASK 1.8.1.2), **GitHub Actions Linux CI** (`.github/workflows/ci.yml`, TASK 1.7.5–1.7.5.1; **8 обязательных job'ов на `ubuntu-24.04`**), **Authentication Foundation** (`modules/identity/`, TASK 1.8–1.8.1), **Personal Workspace / Membership / `WorkspaceContext`** (`modules/workspaces/`, `FR-086`, TASK 1.9–1.9.1), **Base Audit Trail Foundation** (`modules/audit/`, `FR-083`, `SEC-019`, `BCM-14`, TASK 1.10–1.10.1), **DuckDB Security Feasibility Spike** (`workers/analytics_worker/`, `ADR-007`, TASK 1.11 — **Option B подтверждён**), **Dataset Registry & Versioning** (`TASK 2.1`), **Secure Upload API** (`TASK 2.2`), **CSV/Parquet Processing Engine** (`TASK 2.3`–`2.3.2`) и **асинхронный Dataset Ingestion Pipeline** (`TASK 2.4`, миграция `0011`, `/internal/v1/ingestion/*`, `IngestionReaper`, Taskiq-задача `datasets.ingest_version`, `ING-DEC-01`–`ING-DEC-06` **APPROVED**). Data Profiling / Data Quality, production `Analytics Worker` (`SEC-028`), XLSX upload/парсинг (`OD-008`), ECharts, S3-адаптер, PostgreSQL RLS (`OD-014`), командный RBAC (`FR-087`, Phase 4), Python sandbox (`OD-006`) и Audit Center / `FR-084` / `FR-085` / `FR-093` (Phase 4) **не** реализованы.

---

## 1. Назначение проекта

**Autonomous AI Data Analyst Platform** — разрабатываемая с нуля SaaS-платформа для автономного, воспроизводимого и доказательного (evidence-based) анализа данных с использованием AI.

Платформа позволяет пользователям загружать наборы данных (на старте — CSV, Parquet, XLSX), автоматически профилировать их и оценивать качество данных, задавать аналитические вопросы на естественном языке, получать прозрачный план анализа, **детерминированные** вычисления (DuckDB SQL; в будущих фазах — изолированный Python), валидацию результатов, интерактивные визуализации и понятные бизнес-выводы с проверяемой доказательной базой.

Платформа принципиально **не является чат-ботом, просто генерирующим SQL** — AI отвечает за понимание намерений, планирование и объяснение, а все расчеты, проверки и контроль доступа выполняются детерминированным backend.

---

## 2. Текущий статус

| Параметр | Значение |
|---|---|
| **Текущая задача** | `TASK 2.4 — Independent Audit Remediation` (**IMPLEMENTED — READY FOR INDEPENDENT REVIEW** на baseline `f12daad`; закрыты `BLOCKER-01`, `BLOCKER-02` и совокупная temp-квота воркера) |
| **Статус Phase 1** | **`COMPLETED / ACCEPTED`** (Architecture & Foundation, TASK 1.1–1.12, commit `36f64c0`) |
| **Статус Phase 2 (M1)** | **`IN PROGRESS` — реализованы реестр датасетов (`TASK 2.1`), потоковый Upload API (`TASK 2.2`), библиотека `tabular_processing` (`TASK 2.3`–`2.3.2`) и асинхронный пайплайн инжестинга (`TASK 2.4`); Data Profiling, Data Quality, production DuckDB и File Analyst MVP ещё НЕ реализованы** |
| **Версия baseline продуктов** | `v1.0.0-baseline` (утвержденная документация Phase 0, **не** релиз ПО) |
| **Реализованные фундаменты** | Backend (`docs/26`), Frontend (`docs/27`), Database (`docs/28`), Storage (`docs/29`–`30`), Dev Infra / Redis / Taskiq (`docs/31`–`32`), Transactional Outbox & Dispatcher (`docs/33`–`37`), Linux CI (`docs/38`–`39`, **8 обязательных job'ов** на `ubuntu-24.04`), Authentication (`docs/40`), Personal Workspace & `WorkspaceContext` (`docs/41`), Base Audit Trail Foundation (`docs/42`, TASK 1.10–1.10.1), DuckDB Security Feasibility Spike (`docs/43`, TASK 1.11 — **Option B экспериментально подтверждён**, это **не** production DuckDB execution engine), Dataset Registry & Versioning Foundation (`docs/44`, TASK 2.1 — принята), Secure Dataset Upload API (`docs/45`, TASK 2.2 — принята, `dc0af40`, миграции `0008`–`0010`), CSV / Parquet Processing Engine (`docs/46`, TASK 2.3–2.3.2 — принята, `3c52e36`, `packages/tabular_processing/`), Asynchronous Dataset Ingestion Pipeline (`docs/47`–`51`, TASK 2.4 — реализована, миграция `0011`, `ING-DEC-01`–`ING-DEC-06` **APPROVED**) |
| **Операционная документация** | Dataset Ingestion Pipeline Operational Runbook ([docs/51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md](./docs/51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md)) |
| **Уже реализовано (в части аудита, DuckDB и датасетов)** | Base Audit Trail Foundation (`modules/audit/`, `FR-083`/`SEC-019` база); DuckDB Security Feasibility Spike (`workers/analytics_worker/src/analytics_worker/spike/`); доказательство доверенной загрузки Parquet через PyArrow; демонстрация Arrow-регистрации и блокировки конфигурации DuckDB; Dataset Registry & Versioning Foundation (`modules/datasets/`, `0007_create_dataset_registry`); Secure Dataset Upload API для CSV/Parquet (`0008`–`0010`, `TASK 2.2`); изолированная библиотека `packages/tabular_processing/` (`pyarrow==27.0.0`, `TASK 2.3`–`2.3.2`); асинхронный Dataset Ingestion Pipeline (`0011_dataset_ingestion_pipeline`, `Outbox` `available_at` + DLQ, `/internal/v1/ingestion/*` с разделённым HMAC и fail-closed replay protection, `IngestionReaper`, `dataset_ingestion_artifacts`, `datasets.ingest_version` с manual `XACK`, `TASK 2.4`) |
| **Ещё не реализовано** | Data Profiling и Data Quality (`TASK 2.5+`); XLSX upload/парсинг (`OD-008` — **OPEN**); production Dataset Management HTTP API (list/search/preview/delete); production Analytics Worker (`SEC-028`) и сервис выполнения SQL; production `SQLGlot` validation pipeline (`SEC-011`); Frontend analytics UI и ECharts; S3-compatible storage adapter; PostgreSQL RLS (`OD-014` — **OPEN**); Team RBAC (`FR-087`, Phase 4); LLM и AI-анализ; Audit Center UI, поиск, экспорт, retention и публичная проверка целостности (`FR-084`/`FR-085`/`FR-093`, Phase 4); Python sandbox (`OD-006` — **OPEN**) |

---

## 3. Запланированные фазы разработки

| Фаза | Название | Основное содержание | Статус |
|---|---|---|---|
| **Phase 0** | Product Discovery & Requirements | Требования, роли, user stories, каталог модулей, NFR, security baseline, AC, 8 ADR, аудит трассируемости, Owner Sign-Off | **Завершена как документационный baseline (`v1.0.0-baseline`)** |
| **Phase 1** | Architecture & Foundation | TASK 1.1–1.2 (архитектура и структура), TASK 1.3–1.7 (backend, frontend, DB, storage, Dev Infra/Redis/Taskiq), TASK 1.7.2–1.7.5 (outbox, dispatcher, CI), TASK 1.8–1.8.1.2 (auth и hardening), TASK 1.9–1.9.1 (personal workspace и целостность), TASK 1.10–1.10.1 (Base Audit Trail Foundation и ремедиация), TASK 1.11–1.11.1.1 (DuckDB Security Feasibility Spike и сверка документации), TASK 1.12 (финальный аудит и закрытие) | **`COMPLETED / ACCEPTED`** (TASK 1.12, `36f64c0`) |
| **Phase 2** | Data Analyst MVP (Core, M1) | TASK 2.1 (Dataset Registry & Versioning), TASK 2.2 (Secure Upload API для CSV/Parquet), TASK 2.3–2.3.2 (CSV/Parquet Processing Engine), TASK 2.4.0 (архитектура async ingestion), TASK 2.4 (реализация async Dataset Ingestion Pipeline); далее: Profiling, Data Quality, DuckDB, Dashboard | **`IN PROGRESS` (`TASK 2.4 — IMPLEMENTED`)** |
| **Phase 3** | AI Intelligence Engine (MVP v1.0, M2) | LLM Gateway, Intent Classification, Query Planner, Text-to-SQL, SQLGlot Validation, Result Validation, графики и объяснения | Не начата |
| **Phase 4** | Production Engineering & Security | RBAC, команды, изолированный Python sandbox (`MOD-13`), AI eval suite, observability, backup/recovery | Не начата |
| **Phase 5** | Live Analytics & Advanced AI | DB connectors (PostgreSQL+), Semantic Layer, RCA, Anomaly Detection, статистика, Automated Insights, Report Builder | Не начата |
| **Phase 6** | Data Science, ML, MLOps & SaaS | Feature engineering, AutoML, forecasting, A/B-тесты, MLflow, model monitoring, retraining, биллинг, enterprise | Не начата |

---

## 4. Навигация по документации

| № | Документ | Краткое содержание |
|---|---|---|
| 00 | [docs/00_PROJECT_CHARTER.md](./docs/00_PROJECT_CHARTER.md) | Устав проекта, цели, не-цели, инженерные принципы, дорожная карта |
| 01 | [docs/01_PRODUCT_REQUIREMENTS_DOCUMENT.md](./docs/01_PRODUCT_REQUIREMENTS_DOCUMENT.md) | Видение, персоны, `AIR-001`–`AIR-012`, `UXR-001`–`UXR-014`, `KPI-001`–`KPI-012` |
| 02 | [docs/02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md](./docs/02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md) | Архитектурные сравнения и **93** функциональных требования (`FR-001`–`FR-093`) |
| 03 | [docs/03_USER_ROLES_AND_USER_STORIES.md](./docs/03_USER_ROLES_AND_USER_STORIES.md) | 5 ролей (`ROLE-01`–`ROLE-05`), RBAC-матрица, 11 шагов E2E, сценарии ошибок (`ERR-01`–`ERR-09`), `US-001`–`US-026` |
| 04 | [docs/04_FUNCTIONAL_MODULE_CATALOG.md](./docs/04_FUNCTIONAL_MODULE_CATALOG.md) | Каталог всех 30 модулей (`MOD-01`–`MOD-30`) и граф зависимостей |
| 05 | [docs/05_MVP_SCOPE_AND_RELEASE_PLAN.md](./docs/05_MVP_SCOPE_AND_RELEASE_PLAN.md) | Границы MVP (M1/M2), post-MVP, будущие фазы, «Do NOT Build Yet», Exit Gates |
| 06 | [docs/06_NON_FUNCTIONAL_REQUIREMENTS.md](./docs/06_NON_FUNCTIONAL_REQUIREMENTS.md) | 36 нефункциональных требований (`NFR-001`–`NFR-036`, целевые ориентиры) |
| 07 | [docs/07_ACCEPTANCE_CRITERIA.md](./docs/07_ACCEPTANCE_CRITERIA.md) | **93** `AC-FR` (`AC-FR-001`–`AC-FR-093`), **12** `AC-AIR`, **28** `AC-SEC` + сквозные release gates |
| 08 | [docs/08_SECURITY_AND_PRIVACY_REQUIREMENTS.md](./docs/08_SECURITY_AND_PRIVACY_REQUIREMENTS.md) | **28** требований безопасности и приватности (`SEC-001`–`SEC-028`, вкл. `SEC-028` изоляцию DuckDB) |
| 09 | [docs/09_PRODUCT_RISKS_AND_OPEN_DECISIONS.md](./docs/09_PRODUCT_RISKS_AND_OPEN_DECISIONS.md) | Допущения (`ASM-001`–`ASM-010`), открытые/утвержденные решения (`OD-001`–`OD-014`), риски (`RSK-001`–`RSK-016`) |
| 10 | [docs/10_PRODUCT_GLOSSARY.md](./docs/10_PRODUCT_GLOSSARY.md) | Глоссарий продуктовых, аналитических, AI и security-терминов |
| 11 | [docs/11_CROSS_DOCUMENT_CONSISTENCY_REVIEW.md](./docs/11_CROSS_DOCUMENT_CONSISTENCY_REVIEW.md) | Критический аудит согласованности документации Task 0.1 → 0.2 |
| 12 | [docs/12_REQUIREMENTS_TRACEABILITY_REPORT.md](./docs/12_REQUIREMENTS_TRACEABILITY_REPORT.md) | Полный аудит трассируемости (`FR` / `NFR` / `AIR` / `SEC` / `UXR` / `KPI` / `US` / `AC` / `MOD`) |
| 13 | [docs/13_CHANGELOG.md](./docs/13_CHANGELOG.md) | Журнал изменений документации |
| 14 | [docs/14_PHASE_0_COMPLETION_CHECKLIST.md](./docs/14_PHASE_0_COMPLETION_CHECKLIST.md) | Финальный чек-лист завершения Phase 0 |
| 15 | [docs/15_OWNER_DECISIONS_AND_SIGNOFF.md](./docs/15_OWNER_DECISIONS_AND_SIGNOFF.md) | Реестр утвержденных и отложенных решений Project Owner |
| 16 | [docs/16_SYSTEM_ARCHITECTURE.md](./docs/16_SYSTEM_ARCHITECTURE.md) | Общая системная архитектура (Modular Monolith + отдельные рантаймы), cross-phase совместимость |
| 17 | [docs/17_BACKEND_COMPONENT_DESIGN.md](./docs/17_BACKEND_COMPONENT_DESIGN.md) | Проектирование 15 модулей backend (`BCM-01`–`BCM-15`), порты, outbox/DLQ |
| 18 | [docs/18_FRONTEND_ARCHITECTURE.md](./docs/18_FRONTEND_ARCHITECTURE.md) | Архитектура Next.js (`FEM-01`–`FEM-14`), роутинг, REST/SSE, i18n, Apache ECharts |
| 19 | [docs/19_DATABASE_AND_DATA_ARCHITECTURE.md](./docs/19_DATABASE_AND_DATA_ARCHITECTURE.md) | Концептуальная ER-диаграмма (20 таблиц PG), Redis, `StorageBackend`, Evidence Graph |
| 20 | [docs/20_AI_AND_ANALYTICS_ARCHITECTURE.md](./docs/20_AI_AND_ANALYTICS_ARCHITECTURE.md) | `LLM Gateway`, M2-пайплайн, изолированный `Analytics Worker`, DuckDB Feasibility Spike |
| 21 | [docs/21_SECURITY_ARCHITECTURE.md](./docs/21_SECURITY_ARCHITECTURE.md) | Модель границ доверия `TB-0`–`TB-5`, 13 доменов безопасности, разделение статусов |
| 22 | [docs/22_API_AND_INTERNAL_CONTRACTS.md](./docs/22_API_AND_INTERNAL_CONTRACTS.md) | Контракты `/api/v1`, SSE, внутренние контракты outbox/worker/DuckDB/LLM/storage |
| 23 | [docs/23_DEPLOYMENT_ARCHITECTURE.md](./docs/23_DEPLOYMENT_ARCHITECTURE.md) | Топология dev/single-host Docker Compose, сети, права volume, путь в production |
| 24 | [docs/24_ARCHITECTURE_TRACEABILITY_MATRIX.md](./docs/24_ARCHITECTURE_TRACEABILITY_MATRIX.md) | Матрица зависимостей (`FEM`/`BCM`/`INF`/`WRK`/`SCS`) и трассируемости к требованиям |
| 25 | [docs/25_REPOSITORY_STRUCTURE_AND_CONVENTIONS.md](./docs/25_REPOSITORY_STRUCTURE_AND_CONVENTIONS.md) | Структура монорепозитория, границы модулей/воркеров, локальный инструментарий |
| 26 | [docs/26_BACKEND_FOUNDATION_IMPLEMENTATION.md](./docs/26_BACKEND_FOUNDATION_IMPLEMENTATION.md) | Реализация фундамента Backend (`apps/api/`), запуск, тесты, настройки, лимиты |
| 27 | [docs/27_FRONTEND_FOUNDATION_IMPLEMENTATION.md](./docs/27_FRONTEND_FOUNDATION_IMPLEMENTATION.md) | Реализация фундамента Frontend (`apps/web/`), Next.js 16, i18n, тема, тесты |
| 28 | [docs/28_DATABASE_FOUNDATION_IMPLEMENTATION.md](./docs/28_DATABASE_FOUNDATION_IMPLEMENTATION.md) | Фундамент PostgreSQL / SQLAlchemy 2.1 / Psycopg 3 / Alembic (`apps/api/`) |
| 29 | [docs/29_STORAGE_FOUNDATION_IMPLEMENTATION.md](./docs/29_STORAGE_FOUNDATION_IMPLEMENTATION.md) | Инфраструктура хранения: `StorageBackend`, `LocalFilesystemStorageBackend`, атомарная запись, SHA-256 |
| 30 | [docs/30_STORAGE_SECURITY_HARDENING.md](./docs/30_STORAGE_SECURITY_HARDENING.md) | Усиление безопасности хранилища: межпроцессная блокировка, целостность стриминга, отказы `os.link` |
| 31 | [docs/31_DEVELOPMENT_INFRASTRUCTURE.md](./docs/31_DEVELOPMENT_INFRASTRUCTURE.md) | Локальная инфраструктура: Docker Compose (`PG 18.7` + `Redis 8.12.2`), `RedisManager`, `Taskiq Worker` |
| 32 | [docs/32_TASKIQ_DELIVERY_SEMANTICS.md](./docs/32_TASKIQ_DELIVERY_SEMANTICS.md) | Аудит `taskiq-redis==1.2.4`, `ReliableRedisStreamBroker`, `XAUTOCLAIM`, `consumer_id="0"`, `at-least-once` |
| 33 | [docs/33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md](./docs/33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md) | Transactional Outbox: схема `outbox_events`, миграция `0001`, `OutboxEventEnvelope`, `OutboxProducer` |
| 34 | [docs/34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md](./docs/34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md) | Строгая политика дубликатов (`DuplicateOutboxEventError`), барьерная конкурентность, неизменяемость `OutboxEvent` |
| 35 | [docs/35_OUTBOX_DISPATCHER_CLAIM_AND_LEASE_ENGINE.md](./docs/35_OUTBOX_DISPATCHER_CLAIM_AND_LEASE_ENGINE.md) | Независимый `outbox_dispatcher`: `FOR UPDATE SKIP LOCKED`, fencing, retry backoff, роль `ada_outbox_dispatcher` |
| 36 | [docs/36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md](./docs/36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md) | Публикация Outbox в Redis Streams (`broker.kick`), `mark_published`, `renew_lease`, `at-least-once` E2E |
| 37 | [docs/37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md](./docs/37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md) | Консервативная классификация исходов Redis (`DEFINITE` vs `AMBIGUOUS`), `AsyncRetry(0)`, `CancelledError` |
| 38 | [docs/38_LINUX_CI_AND_AUTOMATED_TESTING.md](./docs/38_LINUX_CI_AND_AUTOMATED_TESTING.md) | Linux CI foundation (`.github/workflows/ci.yml`), pinned actions, изоляция сред, E2E, `SIGTERM`, branch protection |
| 39 | [docs/39_CI_WORKFLOW_SECURITY_AND_VALIDATION.md](./docs/39_CI_WORKFLOW_SECURITY_AND_VALIDATION.md) | Аудит `actionlint v1.7.12` / `ShellCheck v0.12.0`, YAML 1.2, `compose.ci.yml`, security hardening |
| 40 | [docs/40_AUTHENTICATION_FOUNDATION.md](./docs/40_AUTHENTICATION_FOUNDATION.md) | Фундамент аутентификации (`BCM-01`, `OD-002`): Argon2id, JWT, refresh rotation, replay, CSRF, rate limit |
| 41 | [docs/41_PERSONAL_WORKSPACES_AND_AUTHORIZATION.md](./docs/41_PERSONAL_WORKSPACES_AND_AUTHORIZATION.md) | Персональный workspace (`FR-086`, `MOD-29`), членство, `WorkspaceContext`, атомарная регистрация, backfill `0004`, составной FK `0005` |
| 42 | [docs/42_BASE_AUDIT_IMPLEMENTATION.md](./docs/42_BASE_AUDIT_IMPLEMENTATION.md) | Основа append-only hash-chain аудита (`FR-083`, `SEC-019`, `BCM-14`, `MOD-28`), миграция `0006`, триггеры, роль `ada_audit_writer` |
| 43 | [docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md](./docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md) | DuckDB `2.0.1` + PyArrow `27.0.0` spike (`ADR-007`), эксперименты A–E, сравнение A/B/C, выбор Option B |
| 44 | [docs/44_DATASET_REGISTRY_IMPLEMENTATION.md](./docs/44_DATASET_REGISTRY_IMPLEMENTATION.md) | Реестр датасетов и неизменяемое версионирование (`MOD-05`, `ADR-008`), миграция `0007`, составные FK |
| 45 | [docs/45_SECURE_UPLOAD_API_IMPLEMENTATION.md](./docs/45_SECURE_UPLOAD_API_IMPLEMENTATION.md) | Потоковый Secure Upload API (CSV/Parquet, без XLSX), идемпотентность `0008`–`0010`, компенсационное удаление |
| 46 | [docs/46_CSV_PARQUET_PROCESSING_ENGINE.md](./docs/46_CSV_PARQUET_PROCESSING_ENGINE.md) | Изолированный CSV/Parquet Processing Engine (`packages/tabular_processing/`, `pyarrow==27.0.0`, TASK 2.3–2.3.2) |
| 47 | [docs/47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md](./docs/47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md) | Архитектура async Dataset Ingestion Pipeline (`APPROVED & IMPLEMENTED`, `ING-DEC-01`–`06` **APPROVED**, baseline `dc8e4c0`) |
| 48 | [docs/48_DATASET_INGESTION_EVENT_CONTRACTS.md](./docs/48_DATASET_INGESTION_EVENT_CONTRACTS.md) | Контракт `dataset.ingestion.requested` v1.0, `available_at`, разделённый HMAC, **fail-closed** replay, idempotent `POST /complete` (`APPROVED & IMPLEMENTED`) |
| 49 | [docs/49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./docs/49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md) | Единый протокол retry/`XACK`, атомарный `Reaper` + `BACKOFF_ACTIVE` + генерации, `dataset_ingestion_artifacts`, 10 сценариев отказа (`APPROVED & IMPLEMENTED`) |
| 50 | [docs/50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./docs/50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md) | Единый чертёж `TASK 2.4` (`APPROVED & IMPLEMENTED`), матрицы `CI-IDEM`, `SEC-HMAC`, `SEC-REP`, `SCH`, `CONC`, `FI` |
| 51 | [docs/51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md](./docs/51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md) | Операционный runbook пайплайна инжестинга: env/HMAC-ротация, DLQ, orphan cleanup, `Reaper`, алерты, rollback |
| Dev | [CONTRIBUTING.md](./CONTRIBUTING.md) | Правила именования, веток, коммитов, секретов, тестирования |
| ADR | [docs/architecture/adr/ADR-001-mvp-scope.md](./docs/architecture/adr/ADR-001-mvp-scope.md) | 8 ADR: **6 ACCEPTED**, **2 ACCEPTED (PARTIAL SCOPE)** — `OD-006` и `OD-008` остаются `OPEN` |
| Диаграммы | [docs/architecture/diagrams/01_c4_system_context.md](./docs/architecture/diagrams/01_c4_system_context.md) | 8 Mermaid-диаграмм (C4, Backend, Data Flow, AI Sequence, Outbox, Security, Deployment) |

---

## 5. Исходное технологическое направление

- **Backend:** Python 3.12+, FastAPI, Pydantic
- **Frontend:** Next.js, React, TypeScript
- **Metadata DB:** PostgreSQL
- **Analytics:** DuckDB, Polars, Pandas (при необходимости)
- **AI:** Provider-independent LLM Gateway, structured outputs, версионирование промптов и моделей
- **Visualization:** Apache ECharts + версионируемый канонический `ChartSpec` (**APPROVED**, `OD-004`, `ADR-004`)
- **Cache & Jobs:** Redis + Taskiq + transactional outbox / DLQ (**APPROVED**, Celery — резерв, `OD-003`, `ADR-003`)
- **File Storage:** Local Filesystem Storage Adapter за абстракцией `StorageBackend` + будущий S3-compatible адаптер (**APPROVED**, без MinIO community по умолчанию, `OD-007`, `ADR-005`)
- **Auth:** Application-managed auth (Argon2id + short-lived JWT + hashed refresh rotation, OIDC-ready) (**APPROVED**, `OD-002`, `ADR-002`)
- **Localization:** English default + Russian translation (**APPROVED**, `OD-012`, `ADR-006`)
- **Infrastructure:** Docker, Docker Compose
- **Security:** SQLGlot AST allowlisting, DuckDB lockdown + изолированный `Analytics Worker` (`SEC-028`), tamper-evident audit, RBAC, изолированный Python sandbox (`MOD-13` отключен до Phase 4; `OD-006` — **OPEN**, `ADR-007`)
- **ML (Phase 6):** Scikit-learn, XGBoost, LightGBM, Prophet, MLflow
- **Testing:** pytest, Playwright, integration/load/AI eval tools

---

## 6. Локальный запуск Backend и Frontend (TASK 1.3–1.4)

Backend (`apps/api`; на Windows при подключении к PostgreSQL через `Psycopg 3` async используйте `--reload`, т. к. single-process Uvicorn выбирает несовместимый `ProactorEventLoop`):
```powershell
cd apps/api
uv sync --all-groups
uv run uvicorn autonomous_data_analyst.main:app --reload
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy src
```

Frontend (`apps/web`, из корня репозитория; при блокировке `.ps1` используйте `pnpm.cmd`):
```powershell
pnpm.cmd install
pnpm.cmd dev
pnpm.cmd lint
pnpm.cmd typecheck
pnpm.cmd test
pnpm.cmd build
pnpm.cmd test:e2e
```

---

## 7. Правила работы с документацией

1. Любая будущая задача реализации обязана ссылаться на ID требований (`FR-XXX`, `NFR-XXX`, `SEC-XXX`, `AIR-XXX`).
2. Не допускается молчаливое изменение продуктовых решений — изменения фиксируются через обновление открытых решений (`OD-XXX`) и версионирование документов.
3. Все числовые KPI и NFR до запуска системы трактуются исключительно как целевые ориентиры (Targets).
