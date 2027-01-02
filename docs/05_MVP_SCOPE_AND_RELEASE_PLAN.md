# Границы MVP и план релизов (MVP Scope & Release Plan)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `05_MVP_SCOPE_AND_RELEASE_PLAN.md` |
| **Версия** | `v1.0.0-baseline` (Task 0.3 — Project Owner Sign-Off) |
| **Статус** | **APPROVED** (`OD-001`, `ADR-001` — [15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md)) |
| **Связанные документы** | [00_PROJECT_CHARTER.md](./00_PROJECT_CHARTER.md), [02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md](./02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md), [04_FUNCTIONAL_MODULE_CATALOG.md](./04_FUNCTIONAL_MODULE_CATALOG.md) |

---

## 1. Принцип формирования реалистичного MVP

Поскольку проект разрабатывается с нуля силами Project Owner и AI coding agents в Antigravity IDE, главная угроза MVP — **переусложнение (scope creep)**. Поэтому первый функциональный релиз строится по принципу **вертикального среза (thin but trustworthy vertical slice)**:

- **Внутренний Milestone M1 (Phase 2 — Core Data Analyst, без AI):** полностью работающий файловый аналитический инструмент (Auth → Upload → Validation → Profiling → Data Quality → DuckDB → Dataset Management → Базовый график → Dashboard).
- **Первый функциональный релиз MVP v1.0 (Phase 3 — AI Data Analyst MVP):** добавляет доказательный AI-контур (`LLM Gateway` → `Intent Classification` → `Query Planner` → `Text-to-SQL` → `SQLGlot Validation` → `Execution Engine` → `Result Validation` → `ChartSpec` → объяснение с проверкой чисел → `Saved Analyses` → минимальный аудит).

> **Допущение `ASM-001` / Открытое решение `OD-001`:** в данном документе под «MVP» понимается **Milestone M1 + M2 (Phase 2 + ядро Phase 3)**, поскольку без AI-анализа продукт не реализует базовое ценностное предложение «Autonomous AI Data Analyst». Владелец проекта должен явно утвердить этот вариант (или ограничить первый внешний показ только Phase 2).

---

## 2. Матрица границ: Что входит и что НЕ входит

### 2.1 Обязательные функции MVP (все 48 требований `P0` перечислены явно)

| Блок / Веха | Что включено | Модули | Явный список `FR` (`P0`) |
|---|---|---|---|
| **Доступ, i18n и изоляция (Phase 1 / M1)** | Application-managed auth (Argon2id + JWT + hashed refresh rotation, `OD-002`), rate limit, профиль, язык UI/AI (EN default + RU, `OD-012`), персональный workspace | `MOD-01`, `MOD-02`, `MOD-29` (база) | `FR-001`, `FR-002`, `FR-004`, `FR-005`, `FR-006`, `FR-086`, `FR-091` |
| **Базовый аудит (Phase 1 / M1 / M2)** | Append-only и tamper-evident запись критических событий и блокировок SQL | `MOD-28` (база) | `FR-083` |
| **Загрузка, очередь и хранение (M1)** | Upload CSV/Parquet/XLSX, валидация типа/размера/строк/колонок/zip-bomb, preview, санитизация имен, Parquet через `StorageBackend` (`ADR-005`), `Taskiq + Redis` + DLQ (`ADR-003`), каталог/описания/версия/удаление | `MOD-04`, `MOD-05` | `FR-011`, `FR-012`, `FR-013`, `FR-014`, `FR-015`, `FR-016`, `FR-017`, `FR-018`, `FR-019`, `FR-092` |
| **Профиль и качество (M1)** | Автоматический профиль, статистики, `Schema Context Pack`, базовые проверки качества, `data_quality_score` | `MOD-06`, `MOD-07` (база) | `FR-020`, `FR-021`, `FR-022`, `FR-023`, `FR-024` |
| **Dashboard и базовый Workspace (M1)** | Обзор, empty state onboarding, статусы фоновых задач, каркас `Analysis Workspace` | `MOD-03`, `MOD-09` (каркас) | `FR-008`, `FR-009`, `FR-010`, `FR-029` |
| **Безопасное исполнение DuckDB (M1/M2)** | DuckDB lockdown (`ADR-007`), лимиты памяти/времени, `query_run`, fail-closed `SQLGlot` AST-валидация, allowlist таблиц/колонок, `LIMIT` | `MOD-14`, `MOD-15` (DuckDB) | `FR-045`, `FR-046`, `FR-047`, `FR-048`, `FR-049`, `FR-051` |
| **AI Intelligence (Safe Core, M2)** | Provider-independent `LLM Gateway`, structured outputs, учет токенов, `Intent Classification`, уточняющие вопросы, `Query Planner`, `Text-to-SQL` (однотабличный, retry ≤ 2) | `MOD-10`, `MOD-11`, `MOD-12` (база) | `FR-030`, `FR-031`, `FR-032`, `FR-034`, `FR-035`, `FR-036`, `FR-037`, `FR-038`, `FR-039`, `FR-040` (`AIR-001`–`AIR-012`) |
| **Проверка и визуализация (M1 база / M2 AI)** | `Result Validation` (техническая, sanity, сверка чисел с текстом), канонический `ChartSpec` + Apache ECharts (`ADR-004`), табличный fallback, `Evidence & Reproducibility` | `MOD-16`, `MOD-18` (база) | `FR-052`, `FR-053`, `FR-054`, `FR-058`, `FR-059` |

### 2.2 Важные Post-MVP функции (P1 — Phase 3 late / Phase 4)

Выполняются сразу после стабилизации ядра MVP (не блокируют M1/M2):
- Ручное редактирование SQL и система оценок `thumbs up/down` (`FR-033`).
- Многотабличные `JOIN` с предупреждением fan-out (`FR-041`).
- Базовый экспорт CSV/JSON/Markdown и PNG/SVG графиков (`FR-060`, `FR-067`).
- Базовая описательная статистика и корреляции (`FR-055`).
- Ассистент очистки данных с preview diff и новой версией (`MOD-08`: `FR-026`–`FR-028`).
- **Text-to-Python + изолированный sandbox** (`MOD-13`, `FR-042`–`FR-044`, `FR-050`) — **только после прохождения security-приемки sandbox!**
- Командные организации, полный RBAC, квоты, UI аудита и удаление аккаунта (`FR-003`, `FR-007`, `FR-084`, `FR-085`, `FR-087`, `FR-088`).
- Полный golden AI evaluation suite, observability (метрики/трейсы), backup/recovery.

### 2.3 Продвинутые функции (P2 — Phase 5)
- Пользовательские правила качества (`FR-025`).
- Статистическая проверка гипотез (`FR-056`).
- Automated Insights (`MOD-19`), Root Cause Analysis (`MOD-20`), Anomaly Detection (`MOD-21`).
- Многосекционный конструктор отчетов и расписание (`FR-068`, `FR-069`).
- Живые read-only коннекторы к внешним БД (`MOD-23`).
- Семантический слой метрик и синонимов (`MOD-24`).

### 2.4 Функции дальнего горизонта (P3 — Phase 6)
- A/B-тестирование (`FR-057`).
- ML Workspace / AutoML / прогнозирование (`MOD-25`).
- MLflow Model Management & Batch/API Inference (`MOD-26`).
- Model Monitoring & Retraining (`MOD-27`).
- SaaS-подписки, биллинг, enterprise-планы (`MOD-30`).

### 2.5 Что КАТЕГОРИЧЕСКИ НЕЛЬЗЯ реализовывать сейчас (Do NOT Build Yet)
1. **Не строить микросервисы** и отдельные репозитории на каждый модуль.
2. **Не строить multi-agent swarm / автономные цепочки без детерминированного контроля.**
3. **Не подключать выполнение произвольного Python-кода** через `exec()`/`subprocess` на основном сервере.
4. **Не реализовывать биллинг, Stripe, тарифы и сложную enterprise-авторизацию (SAML)** до появления реальных пользователей.
5. **Не реализовывать коннекторы к 5+ БД одновременно** (в Phase 5 начинать только с одного — PostgreSQL).
6. **Не строить MLflow/AutoML/Kubernetes** в Phase 1–4.
7. **Не отправлять сырые полные таблицы пользователей в LLM API.**
8. **В рамках Phase 0 (Task 0.1 / 0.2) не создавать никакой код, пакеты, Dockerfile или БД.**
9. **Не подключать одновременно Plotly и Apache ECharts в MVP** (`ADR-004`).
10. **Не использовать архивный community-репозиторий MinIO как фундамент нового продукта** (`ADR-005`).

---

## 3. План поэтапного выпуска и строгие Phase Gates

> **Правило завершения фазы:** *фаза **не может** быть признана завершенной только потому, что написан код.* Каждая фаза зависит от предыдущей и требует верифицированного прохождения критериев выхода (тесты, security-проверки, артефакты и явная приемка).

**Порядок зависимостей:** `Phase 0 -> Phase 1 -> Phase 2 (M1) -> Phase 3 (M2 / MVP v1.0) -> Phase 4 -> Phase 5 -> Phase 6`.

| Этап | Зависит от | Выходной результат | Строгий критерий выхода (Exit Gate) |
|---|---|---|---|
| **Phase 0** | — | Утвержденный комплект документации `00`–`15`, `ADR-001`–`ADR-008`, `README.md` (`v1.0.0-baseline`) | Все блокеры Phase 1 утверждены (`OD-001`–`OD-004`, `OD-007`, `OD-009`, `OD-012`), валидация пройдена, Sign-Off зафиксирован ([14_PHASE_0_COMPLETION_CHECKLIST.md](./14_PHASE_0_COMPLETION_CHECKLIST.md), [15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md)) |
| **Phase 1** | Phase 0 approved | Задокументированный и проверенный фундамент разработки: modular monolith скелет, FastAPI + Next.js + PostgreSQL + Redis + Taskiq worker + transactional outbox + Docker Compose + CI (7 обязательных job'ов) + Auth (`ADR-002`) + личный WS + `StorageBackend` + базовый Audit + i18n каркас + **DuckDB Security Feasibility Spike (`TASK 1.11`, Option B подтверждён; `docs/43`)** | Проходят lint/typecheck/unit/integration тесты auth, refresh-rotation, isolation (`AC-SEC-001`–`005`, `007`), подтверждён DuckDB spike (`ADR-007`, `SEC-028` остаётся gate для M2) и reproducible `docker compose up` |
| **Phase 2 (M1)** | Phase 1 passed | Работающий, протестированный **Core Data Analyst (M1)**: Upload (CSV/Parquet/XLSX; `OD-008` должен быть закрыт до XLSX-парсера), валидация/лимиты/парсер, Parquet, Profiling, Data Quality, DuckDB lockdown, Dataset Management, Dashboard, базовые ECharts графики | Все M1 `AC-FR` и `AC-SEC-006`, `008`, `009`, `010`, `012`, `025`, `026` (база) зеленые; E2E `Playwright` тест `Register -> Upload -> Profile -> Quality -> Preview -> Chart -> Delete` и cross-user тест пройдены; проверена обработка сбоев/outbox/DLQ (`FR-092`) |
| **Phase 3 (M2 / MVP v1.0)** | Phase 2 passed | Работающий **AI Data Analyst MVP v1.0 (M2)**: LLM Gateway, Intent + Clarification, Planner, Text-to-SQL (однотабличный), SQLGlot AST fail-closed, **изолированный `Analytics Worker` (`SEC-028`)**, Result Validation + сверка чисел, версионируемый `ChartSpec`, `Evidence & Reproducibility`, Saved Analyses | Все M2 `AC-FR`, `AC-AIR-001`–`012` и `AC-SEC-011`, `015`, `016`, `021`, `022`, `026` (полный), **`028`** зеленые; golden eval benchmark запущен с зафиксированными метриками; **100%** тестовых опасных SQL заблокировано; отсутствие невалидированных выдуманных чисел |
| **Phase 4** | Phase 3 passed | Продакшн-инженерия и безопасность: RBAC, команды, **изолированный Python sandbox** (если включается `MOD-13`), полный Audit UI + проверка целостности (`FR-093`), Prompt Injection suite, Observability, Backup/DR | Подтверждены `AC-SEC-013`, `014` (gate для `MOD-13`), `027`, SAST/CVE-сканы, нагрузочный smoke-тест, OpenTelemetry/метрики и **фактически выполненный** тест восстановления из backup |
| **Phase 5** | Phase 4 passed | Live analytics & advanced AI: PostgreSQL read-only connector, Semantic Layer, RCA, Anomaly Detection, Stat Tests, Automated Insights, Report Builder | Пройдены SSRF/read-only/allowlist тесты коннектора (`AC-SEC-017`, `023`), детерминизм семантических метрик и регрессии существующего AI-пайплайна |
| **Phase 6** | Phase 5 passed | ML/MLOps & SaaS/Enterprise: Feature engineering, AutoML, Prophet, A/B-тесты, MLflow, Model Monitoring, Retraining, Billing & Enterprise SSO | Выполнены изоляция и безопасность ML-артефактов (`AC-SEC-024`), квоты обучения, проверка подписи webhook биллинга и e2e сценарии тарифов/переобучения |
