# Системная архитектура (System Architecture)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `16_SYSTEM_ARCHITECTURE.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Базируется на** | `v1.0.0-baseline` ([15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md), `ADR-001`–`ADR-008`) |
| **Статус** | Архитектурная спецификация (код, миграции, Dockerfile и Compose **не** создавались) |

---

## 1. Обзор системы и архитектурный стиль

**Autonomous AI Data Analyst Platform** проектируется как **модульный монолит (`Modular Monolith`) с раздельными runtime-процессами** для API, надежной диспетчеризации задач (`Outbox Dispatcher`), фоновых задач (`Taskiq Workers`) и изолированного аналитического исполнения (`Analytics Worker`).

### 1.1 Обоснование выбора модульного монолита
1. **Контекст разработки:** greenfield-проект с Project Owner (Vibe Coder) и AI coding agents в Antigravity IDE. Микросервисы в Phase 1–3 создали бы неподъемные накладные расходы (распределенные транзакции, сетевая отладка, версионирование контрактов, Kubernetes).
2. **Единые транзакционные гарантии:** запись метаданных задачи (`analysis_jobs`), outbox-события (`outbox_events`) и событий аудита (`audit_events`) выполняется атомарно в одной транзакции PostgreSQL.
3. **Строгие логические границы:** единая кодовая база backend разбивается на 15 доменных модулей (`BCM-01`–`BCM-15`) с ациклическим графом зависимостей (DAG) и инверсией зависимостей через порты (`StorageBackend`, `LLMProvider`, `AnalyticsExecutor`, `JobDispatch`).
4. **Реальная физическая изоляция там, где она критична:** тяжелая обработка файлов и недоверенный LLM-сгенерированный SQL выносятся в отдельные runtime-процессы/контейнеры (`Taskiq Workers` и изолированный `Analytics Worker`, `SEC-028`).
5. **Путь к масштабированию:** при появлении реальной нагрузки любой порт/воркер масштабируется горизонтально или выносится в отдельный сервис без переписывания бизнес-логики.

> **Честное ограничение:** микросервисы, Kubernetes и мультиагентные фреймворки **не** вводятся в Phase 1–3.

---

## 2. Основные диаграммы системы

- **C4 System Context:** [01_c4_system_context.md](./architecture/diagrams/01_c4_system_context.md)
- **C4 Container Architecture:** [02_c4_container_architecture.md](./architecture/diagrams/02_c4_container_architecture.md)
- **Backend Component Architecture:** [03_backend_component_architecture.md](./architecture/diagrams/03_backend_component_architecture.md)
- **Data Flow Architecture:** [04_data_flow_architecture.md](./architecture/diagrams/04_data_flow_architecture.md)
- **AI Analysis Sequence:** [05_ai_analysis_sequence.md](./architecture/diagrams/05_ai_analysis_sequence.md)
- **Transactional Outbox Sequence:** [06_transactional_outbox_sequence.md](./architecture/diagrams/06_transactional_outbox_sequence.md)
- **Security Boundary Diagram:** [07_security_boundary_diagram.md](./architecture/diagrams/07_security_boundary_diagram.md)
- **Deployment Architecture:** [08_deployment_architecture.md](./architecture/diagrams/08_deployment_architecture.md)

---

## 3. Runtime-компоненты и их границы

| Компонент | Технология | Роль и ответственность | Чего НЕ делает |
|---|---|---|---|
| **Frontend Web App** | Next.js, React, TypeScript, Apache ECharts | Маршрутизация, формы, отображение таблиц/графиков из `ChartSpec`, панель Evidence, i18n (`EN` default / `RU`), SSE-подписка | Не принимает решений авторизации, не общается с БД/LLM/Storage напрямую |
| **API Process** | Python 3.12+, FastAPI, Pydantic | AuthN/AuthZ, CRUD метаданных, потоковый прием upload, создание задач + `outbox_events`, SSE-стрим статусов, авторизованная выдача артефактов | Не парсит тяжелые файлы, не запускает DuckDB SQL от LLM, не делает синхронные вызовы LLM |
| **Outbox Dispatcher** | Python process (легковесный relay) | Атомарно забирает `outbox_events` (`FOR UPDATE SKIP LOCKED`), публикует задачи в Redis с backoff и идемпотентным ключом | Не исполняет бизнес-логику задач и не общается с LLM |
| **Taskiq Workers** | Taskiq + Redis | Изолированный парсинг файлов, конвертация в Parquet, профилирование, Data Quality, оркестрация AI-пайплайна (M2), `SQLGlot` валидация, `Result Validation`, cleanup | Не исполняет LLM-SQL внутри собственного процесса; не держит пользовательские сессии |
| **Analytics Worker** | Isolated non-root container/process + DuckDB | Исполняет **только** валидированный SQL поверх одобренных read-only Parquet-артефактов с квотами CPU/RAM и timeout (`SEC-028`) | Не имеет доступа к PostgreSQL, секретам LLM, ключу подписи JWT и неограниченной сети |
| **PostgreSQL** | PostgreSQL | Единственный источник правды для OLTP-состояния, метаданных, `dataset_versions`, `jobs`, `outbox`, `Evidence Graph`, `audit_events`, `refresh_tokens`, `prompt_versions`, `llm_usage_records` | Не хранит большие бинарные файлы/Parquet/артефакты результатов |
| **Redis** | Redis | Брокер `Taskiq`, временные счетчики rate limiting, transient pub/sub для SSE | Не является единственным источником правды для задач (истина — в PostgreSQL) |
| **Storage Backend** | Local FS Adapter за портом `StorageBackend` (`ADR-005`) | Staging, исходные файлы, неизменяемые Parquet-версии, `result_artifacts`, экспорты (атомарная запись, SHA-256) | Не отдает файлы напрямую браузеру без проверки прав в API |
| **External LLM Provider(s)** | HTTPS API через `LLM Gateway` (`OD-005` — OPEN) | Structured JSON-выходы (`Intent`, `AnalysisPlan`, `SQL`), черновики объяснений на основе ограниченных агрегатов | Не вычисляет итоговые числа, не имеет доступа к БД/ФС/секретам |

---

## 4. Соответствие утвержденным ADR

| ADR | Статус | Как отражено в архитектуре |
|---|---|---|
| `ADR-001` (`OD-001`) | `ACCEPTED` | Разделение на M1 (Core Data Analyst) и M2 (AI Data Analyst v1.0) |
| `ADR-002` (`OD-002`) | `ACCEPTED` | `BCM-01` с Argon2id, коротким access JWT, хешированным refresh + rotation, OIDC-ready портом |
| `ADR-003` (`OD-003`) | `ACCEPTED` | `Taskiq + Redis` + `outbox_events` + `Outbox Dispatcher` + `failed_jobs` (DLQ) + reconciliation |
| `ADR-004` (`OD-004`) | `ACCEPTED` | Только `Apache ECharts` в MVP + версионируемый канонический `ChartSpec` (`schema_version`) |
| `ADR-005` (`OD-007`) | `ACCEPTED` | `StorageBackend` порт → Local FS Adapter (атомарная запись, SHA-256, cleanup), будущий S3-compatible адаптер; без MinIO community |
| `ADR-006` (`OD-012`) | `ACCEPTED` | `BCM-15` + i18n-словари (EN default, RU перевод), единая бизнес-логика, `response_language` в LLM Gateway |
| `ADR-007` (`OD-009`) | `ACCEPTED (PARTIAL)` | Эфемерный DuckDB lockdown + `SEC-028` Analytics Worker + **DuckDB Security Feasibility Spike**; `MOD-13` выключен (`OD-006` OPEN) |
| `ADR-008` | `ACCEPTED (PARTIAL)` | Неизменяемые Parquet `dataset_version`, сохранение исходника, неразрушающая очистка, без макросов (`OD-008` OPEN) |

---

## 5. Совместимость со всеми 7 фазами развития (Cross-Phase Compatibility)

Архитектура позволяет добавлять будущие модули без перепроектирования ядра:

| Будущая функция (Фаза) | Точка интеграции в текущей архитектуре | Нужна ли переделка ядра? |
|---|---|---|
| **Множественные DB Connectors (Phase 5, `MOD-23`)** | Новые адаптеры за `DataSourcePort` в `BCM-06` + `SSRF Guard` + диалект-специфичная валидация `SQLGlot` в `BCM-10` | Нет (таблица `data_sources` заложена сразу) |
| **Semantic Layer (Phase 5, `MOD-24`)** | Новый модуль `BCM-16` с версиями метрик, подключаемый к `Context Builder` (`BCM-08`/`BCM-09`) и `BCM-10` | Нет |
| **RCA / Anomaly Detection / Automated Insights / Stat Testing (Phase 5, `MOD-17`, `MOD-19`–`21`)** | Новые детерминированные задачи `Taskiq Workers` + `Analytics Worker` (или sandbox в Phase 4+) с записью в `result_artifacts` и `Evidence Graph` | Нет |
| **Report Builder (Phase 5, `MOD-22`)** | Расширение `BCM-13` и сущности `reports` + scheduled dispatch через `outbox_events` | Нет |
| **Python Sandbox / `MOD-13` (Phase 4, `OD-006`)** | Новый адаптер `PythonSandboxExecutor` рядом с `AnalyticsExecutor` (включается feature-флагом только после прохождения `AC-SEC-013`/`014`) | Нет |
| **ML Workspace / Model Registry / Monitoring / Forecasting (Phase 6, `MOD-25`–`27`)** | Отдельные ML worker-ы через ту же очередь задач + интеграция `MLflow` через адаптер + привязка к `dataset_version` и `workspace_id` | Нет |
| **SaaS Subscriptions & Org Management (Phase 4/6, `MOD-29`, `MOD-30`)** | Расширение `workspace_memberships`, квот в `BCM-03` и платежного адаптера с проверкой webhook-подписей | Нет (модель `workspaces` + `workspace_memberships` заложена с Phase 1) |
| **Enterprise Authentication / OIDC SSO (Phase 4–6, `FR-007`)** | Дополнительный адаптер за `AuthProvider` портом в `BCM-01` с маппингом `external_subject_id` | Нет |

---

## 6. Самооценка архитектуры (Self-Review Summary)

| Проверка | Результат | Комментарий |
|---|---|---|
| Циклические зависимости модулей | **Не обнаружено** | Граф `BCM-01`–`BCM-15` строго ацикличен (DAG) |
| Неясность владения данными | **Устранено** | Для каждой сущности и артефакта закреплен ровно один модуль-владелец (`19_DB`, `24_Matrix`) |
| Отсутствие security boundaries | **Устранено** | Определены 6 границ доверия (`TB-0`–`TB-5`), включая `SEC-028` для DuckDB |
| Потеря фоновых задач при сбое Redis | **Устранено** | Зафиксирован `Transactional Outbox` + `Reconciliation Job` (`ADR-003`) |
| Синхронное выполнение долгих операций | **Исключено** | Upload-парсинг, profiling, quality, AI-пайплайн и экспорт крупных артефактов выполняются асинхронно |
| Связанность API с бизнес-логикой | **Исключено** | FastAPI роутеры тонкие; логика — в сервисах доменных модулей |
| Конфликт ответственности FE/BE | **Исключено** | Авторизация, валидация, `ChartSpec`, расчеты и Evidence — на backend |
| Отсутствие версионирования артефактов | **Исключено** | Неизменяемые `dataset_version` + `Evidence Graph` + `ChartSpec.schema_version` |
| Лишние микросервисы | **Исключено** | Один модульный монолит + целевые worker-рантаймы |
| Скрытые зависимости инфраструктуры | **Нет** | Единственные обязательные зависимости M1: PostgreSQL, Redis, Local Storage; M2: + LLM API |
| Нереализованные / непроверенные гипотезы | **Явно отмечены** | Требуется **DuckDB Security Feasibility Spike** (Phase 1/2) и закрытие `OD-005`, `OD-006`, `OD-008`, `OD-010`, `OD-011`, `OD-013`, `OD-014` |
