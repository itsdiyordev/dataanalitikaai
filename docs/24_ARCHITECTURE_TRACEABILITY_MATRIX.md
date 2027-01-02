# Матрица зависимостей и трассируемости архитектуры

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `24_ARCHITECTURE_TRACEABILITY_MATRIX.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Покрытие** | Frontend (`FEM`), Backend (`BCM`), Data Infra (`INF`), AI (`AIS`), Workers (`WRK`), Security (`SCS`) |

---

## 1. Полная матрица модулей и зависимостей

| ID | Слой / Компонент | Ответственность | Входы | Выходы | Зависимости | Владение данными | Граница доверия | Фаза |
|---|---|---|---|---|---|---|---|---|
| **FEM-01** | FE Auth & Session | Вход/регистрация, refresh, logout | Формы, `401` | Сессионные запросы | `FEM-14` | UI state only | `TB-0` | Phase 1 |
| **FEM-02** | FE Dashboard | Обзор, empty state, задачи | API summary | Виджеты, навигация | `FEM-14` | UI state only | `TB-0` | M1 (Phase 2) |
| **FEM-03** | FE Dataset Catalog | Поиск, фильтры, удаление | API list | Таблица каталога | `FEM-14` | UI state only | `TB-0` | M1 (Phase 2) |
| **FEM-04** | FE Upload Wizard | Drag-drop, preview, SSE upload | Файл, параметры | Upload job | `FEM-14` | Transient browser file | `TB-0` | M1 (Phase 2) |
| **FEM-05** | FE Profiling & Quality | Статистика, гистограммы, дефекты | Profile/DQ JSON | Таблицы и графики | `FEM-09`, `FEM-14` | UI state only | `TB-0` | M1 (Phase 2) |
| **FEM-06** | FE Workspace Shell | 3-панельный layout анализа | `session_id` | Координация панелей | `FEM-07`–`11`, `14` | UI state only | `TB-0` | M1/M2 |
| **FEM-07** | FE Query Preview | Просмотр SQL и статуса валидации | `query_artifact` | Копирование SQL | `FEM-14` | UI state only | `TB-0` | M2 (Phase 3) |
| **FEM-08** | FE Results Table | Пагинация, локализация чисел, download | Result rows | Таблица / CSV trigger | `FEM-14` | UI state only | `TB-0` | M1/M2 |
| **FEM-09** | FE ECharts Adapter | Безопасный рендер `ChartSpec` | `ChartSpec` (`schema_version`) | Canvas/SVG график | Apache ECharts | UI state only | `TB-0` | M1/M2 |
| **FEM-10** | FE Evidence Panel | Отображение 13+ полей Evidence | Evidence JSON | Прозрачный аудит | `FEM-14` | UI state only | `TB-0` | M2 (Phase 3) |
| **FEM-11** | FE Clarification & Feedback | Уточнения и `thumbs up/down` | SSE clarification | Ответ / оценка | `FEM-14` | UI state only | `TB-0` | M2 (P1 feedback) |
| **FEM-12** | FE Saved Analyses | Список и просмотр снимков `vN` | Saved list | Просмотр без LLM | `FEM-07`–`10`, `14` | UI state only | `TB-0` | M2 (Phase 3) |
| **FEM-13** | FE Settings & i18n | Профиль, сессии, `en`/`ru` | Профиль, словари | Локаль UI | `FEM-14` | Local preference | `TB-0` | Phase 1 |
| **FEM-14** | FE API & SSE Client | REST `/api/v1`, error map, SSE/polling | OpenAPI types | Типизированные DTO | Backend `/api/v1` | None | `TB-0` | Phase 1 |
| **BCM-01** | BE Identity & Auth (`MOD-02`) | Argon2id, JWT, refresh rotation, OIDC port | Credentials / tokens | Verified principal | `BCM-14`, `INF-01`, `INF-02` | `refresh_tokens`, auth `users` | `TB-1`/`TB-2` | Phase 1 |
| **BCM-02** | BE User Mgmt (`MOD-01`) | Профиль, пароль, сессии, удаление | DTO профиля | User DTO | `BCM-01`, `BCM-15` | Profile `users` | `TB-1` | Phase 1 (del P1) |
| **BCM-03** | BE Workspace Mgmt (`MOD-29`) | Personal WS, AuthZ/RBAC, квоты | `principal`, `ws_id` | `WorkspaceContext` | `BCM-01`, `BCM-14`, `INF-01` | `workspaces`, `workspace_memberships` | `TB-1`/`TB-2` | Phase 1 (orgs Ph4) |
| **BCM-04** | BE Dataset Mgmt (`MOD-05`–`07`) | Каталог, версии, профиль, качество | Метаданные, `vN` | Dataset/Profile DTO | `BCM-03`, `BCM-12`, `BCM-14`, `INF-01` | `datasets`, `dataset_versions` | `TB-1`/`TB-2` | M1 (Phase 2) |
| **BCM-05** | BE File Upload (`MOD-04`) | Потоковая проверка, staging, ingest job | Upload stream | `job_id` (`202`) | `BCM-03`, `BCM-04`, `BCM-12`, `WRK-01` | Staging handoff | `TB-1`/`TB-3` | M1 (Phase 2) |
| **BCM-06** | BE Data Source Registry (`MOD-23`) | Реестр источников (`duckdb_file`; Ph5 SQL) | Source config | Разрешенные источники | `BCM-03`, `BCM-04`, `INF-01` | `data_sources` | `TB-2` | M1 (live Ph5) |
| **BCM-07** | BE Analysis Orchestration (`MOD-09`, `10`, `16`) | Сессии, M2 state machine, Result Validation, Evidence | Вопрос, `pinned vN` | `analysis_run`, SSE | `BCM-03`, `04`, `06`, `08`–`12`, `14`, `15`, `WRK-01`, `WRK-03` | `analysis_sessions`, `jobs`, `steps`, `execution_runs` | `TB-1`/`TB-3` | M1 shell / M2 |
| **BCM-08** (`AIS-01`) | AI LLM Gateway | Adapters, Router, Prompt Reg., Cost, Structured JSON | Context + schema | Validated JSON / cost | `INF-01`, `BCM-14`, External LLM | `prompt_versions`, `llm_usage_records` | `TB-3`/`TB-5` | M2 (Phase 3) |
| **BCM-09** (`AIS-02`) | AI Query Planning (`MOD-11`, `12`) | `AnalysisPlan`, DuckDB Text-to-SQL (retry ≤ 2) | `Intent`, schema, DQ | SQL candidate | `BCM-04`, `BCM-08` | `query_artifacts` (draft) | `TB-3` | M2 (Phase 3) |
| **BCM-10** (`SCS-01`) | Sec SQL Validation (`MOD-14`) | Fail-closed `SQLGlot` AST, allowlist, `LIMIT` | SQL candidate, `ws_id` | Validated SQL / reject | `BCM-06`, `BCM-14` | Validation fields in `query_artifacts` | `TB-3` | M2 (Phase 3) |
| **BCM-11** | BE Visualization (`MOD-18`) | Генерация/валидация `ChartSpec` (`schema_version`) | Result meta | `ChartSpec` JSON | `BCM-12`, `INF-01` | `visualizations` | `TB-2`/`TB-3` | M1/M2 |
| **BCM-12** | BE Artifact Mgmt | Единый фасад `StorageBackend`, SHA-256, cleanup | Logical key / stream | Meta / stream | `INF-03`, `INF-01` | `result_artifacts` | `TB-2` | Phase 1–2 |
| **BCM-13** | BE Report Mgmt (`MOD-22`) | CSV/JSON/MD экспорт (Ph5: PDF/schedule) | Saved run / table | Safe export stream | `BCM-07`, `BCM-11`, `BCM-12` | `reports` | `TB-1`/`TB-2` | P1 (Ph5 full) |
| **BCM-14** (`SCS-02`) | Sec Audit Logging (`MOD-28`) | Append-only tamper-evident audit + hash-chain | Security event | `event_id` | `INF-01` | `audit_events` | `TB-2` | Phase 1–4 |
| **BCM-15** | BE Settings & i18n (`MOD-01`) | `en`/`ru`, коды ошибок, `response_language` | Preference | Locale context | `INF-01` | Locale fields | `TB-1` | Phase 1 |
| **INF-01** | PostgreSQL | OLTP-хранилище метаданных/задач/аудита | Parameterized SQL | Transactional state | — | Primary metadata DB | `TB-2` | Phase 1 |
| **INF-02** | Redis | Брокер Taskiq, rate limits, SSE pub/sub | JSON messages | Transient delivery | — | Ephemeral broker state | `TB-2` | Phase 1 |
| **INF-03** | Local StorageBackend | Atomic writes, UUID keys, SHA-256, future S3 | Logical key | Files / Parquet | OS volume | Binary/Parquet files | `TB-2` | Phase 1–2 |
| **WRK-01** | Outbox Dispatcher | Relay `outbox_events` → Redis + reconciliation | `outbox_events` | Taskiq publish | `INF-01`, `INF-02` | `outbox_events` status | `TB-3` | Phase 1 |
| **WRK-02** | Taskiq Workers | Isolated parsing, profiling, DQ, AI orchestration, DLQ | Redis tasks | DB/Storage updates | `BCM-04`–`15`, `INF-01`–`03`, `WRK-03` | `failed_jobs` (DLQ) | `TB-3` | Phase 1–3 |
| **WRK-03** (`SCS-03`) | Isolated Analytics Worker | Non-root DuckDB lockdown (`SEC-028`) | Validated SQL + ref | Tabular result + stats | `INF-03` (`ro` only) | None (stateless ephemeral) | `TB-4` | M1/M2 (spike Ph1) |
| **SCS-04** | Edge / Security Middleware | TLS, headers, CORS, CSRF, rate limit, `trace_id` | HTTP request | Guarded request | `INF-02` | None | `TB-1` | Phase 1 |

---

## 2. Анализ зависимостей и архитектурная гигиена

| Вопрос анализа | Результат |
|---|---|
| **Циклические зависимости** | **Отсутствуют.** Граф `BCM-01`–`BCM-15` строго ацикличен (DAG); в будущем рекомендуется автоматическая проверка через `import-linter` в CI Phase 1. |
| **Излишняя связанность (Coupling)** | Изолирована через 5 портов (`AuthProvider`, `StorageBackend`, `JobDispatch`, `AnalyticsExecutor`, `LLMProvider`). |
| **Дублирование/общая ответственность** | Четко разделены: `BCM-05` (прием/валидация загрузки) vs `BCM-04` (владение версиями датасетов/профилями/качеством) vs `BCM-12` (физическая работа со `StorageBackend`). `BCM-09` (генерация SQL) не может обойти `BCM-10` (AST-валидация). |
| **Что остается внутренними модулями (не микросервисы)** | Все `BCM-01`–`BCM-15` остаются внутри одного репозитория/модуля FastAPI. Отдельными runtime-контейнерами выделяются только процессы с иной моделью надежности/безопасности: `outbox-dispatcher`, `taskiq-worker` и `analytics-worker` (`SEC-028`). |

---

## 3. Трассируемость ключевых требований и ADR к архитектуре

| Требования / ADR | Архитектурные элементы и документы |
|---|---|
| `ADR-001` (`OD-001`), `FR-008`–`024`, `029`–`040` | `16_SYSTEM_ARCHITECTURE.md`, `BCM-04`–`09`, `FEM-02`–`12`, `05_ai_analysis_sequence.md` |
| `ADR-002` (`OD-002`), `FR-001`–`007`, `SEC-001`–`004` | `BCM-01`, `BCM-02`, `refresh_tokens`, `FEM-01`, `21_SECURITY_ARCHITECTURE.md` |
| `ADR-003` (`OD-003`), `FR-092`, `NFR-016`–`018` | `WRK-01`, `WRK-02`, `outbox_events`, `failed_jobs`, `06_transactional_outbox_sequence.md` |
| `ADR-004` (`OD-004`), `FR-058`–`060`, `UXR-008` | `BCM-11`, `FEM-09`, `visualizations`, `ChartSpec.schema_version` |
| `ADR-005` (`OD-007`), `NFR-005`, `NFR-023`, `SEC-006` | `BCM-12`, `INF-03`, `StorageBackend`, `19_DATABASE_AND_DATA_ARCHITECTURE.md` |
| `ADR-006` (`OD-012`), `FR-091` | `BCM-15`, `FEM-13`, `response_language` в `BCM-08` |
| `ADR-007` (`OD-009`), `SEC-011`–`014`, `SEC-026`, **`SEC-028`** | `BCM-10`, `WRK-03` (`Analytics Worker`), `20_AI_AND_ANALYTICS_ARCHITECTURE.md`, `21_SECURITY_ARCHITECTURE.md`, DuckDB Feasibility Spike |
| `ADR-008`, `FR-019`, `FR-026`–`028`, `AIR-009`, `NFR-034`–`035` | `dataset_versions`, `Evidence Graph`, `19_DATABASE_AND_DATA_ARCHITECTURE.md` |
| `SEC-019`, `SEC-027`, `FR-083`–`085`, `FR-093` | `BCM-14`, `audit_events` (`prev_hash`/`entry_hash`), `modules/audit/` (`TASK 1.10` foundation: `FR-083`/`SEC-019` partial, `AC-FR-083` ждёт `dataset.*`/`sql.*`; `FR-084`/`085`/`093` — Phase 4), `docs/42_BASE_AUDIT_IMPLEMENTATION.md`, `21_SECURITY_ARCHITECTURE.md` |
| `AIR-001`–`012`, `FR-052`–`054`, `SEC-015`, `016`, `021`, `022` | `BCM-07`, `BCM-08`, `prompt_versions`, `llm_usage_records`, `05_ai_analysis_sequence.md` |
