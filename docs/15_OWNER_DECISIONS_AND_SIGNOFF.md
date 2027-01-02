# Реестр решений и утверждения владельцем проекта (Owner Decisions & Sign-Off)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `15_OWNER_DECISIONS_AND_SIGNOFF.md` |
| **Название проекта** | Autonomous AI Data Analyst Platform |
| **Версия baseline документации** | `v1.0.0-baseline` (версия документации, **не** релиз ПО) |
| **Дата утверждения решений** | 2026-12-25 |
| **Источник утверждения** | Явное утверждение Project Owner в диалоге Task 0.3 |

> **Правовое примечание:** Данный документ фиксирует исключительно фактические проектные решения, явно одобренные Project Owner в рабочем диалоге. Электронная подпись, юридический акт или нотариальное заверение **не** заявляются и **не** выдумываются.

---

## 1. Полностью утвержденные решения (`APPROVED`)

| Открытое решение | Связанный ADR | Статус | Краткая формулировка утвержденного решения |
|---|---|---|---|
| **OD-001** | [ADR-001](./architecture/adr/ADR-001-mvp-scope.md) | **APPROVED** / **ACCEPTED** | Две вехи MVP: **M1** (Core Data Analyst, внутренний чекпойнт Phase 2) и **M2** (Autonomous AI Data Analyst MVP v1.0, Phase 3). |
| **OD-002** | [ADR-002](./architecture/adr/ADR-002-authentication.md) | **APPROVED** / **ACCEPTED** | Application-managed authentication: Argon2id, короткоживущие access JWT, хешированные refresh-токены, refresh token rotation, OIDC-ready архитектура. |
| **OD-003** | [ADR-003](./architecture/adr/ADR-003-task-queue.md) | **APPROVED** / **ACCEPTED** | `Taskiq + Redis` (retries + backoff, idempotency, timeouts, graceful shutdown, DLQ / failed jobs, надежная диспетчеризация). Celery — резервная альтернатива при доказанном ограничении. |
| **OD-004** | [ADR-004](./architecture/adr/ADR-004-visualization.md) | **APPROVED** / **ACCEPTED** | `Apache ECharts` + независимый версионируемый канонический `ChartSpec` (`schema_version`). Одновременная интеграция Plotly + ECharts в MVP **запрещена**. |
| **OD-007** | [ADR-005](./architecture/adr/ADR-005-file-storage.md) | **APPROVED** / **ACCEPTED** | `Local Filesystem Storage Adapter` за абстракцией `StorageBackend` + будущий S3-compatible адаптер. `MinIO community edition` **не** является основой по умолчанию. |
| **OD-009** | [ADR-007](./architecture/adr/ADR-007-analytical-execution-security.md) | **APPROVED** / **ACCEPTED (частично в ADR-007)** | Эфемерная модель выполнения DuckDB поверх одобренных Parquet-артефактов (вместо постоянного `.duckdb`-файла на workspace). |
| **OD-012** | [ADR-006](./architecture/adr/ADR-006-localization.md) | **APPROVED** / **ACCEPTED** | Локализация: English default, Russian translation, выбор языка пользователем, ответы AI следуют выбранному языку, единая бизнес-логика. |

---

## 2. Частично утвержденные ADR (не закрывают связанные открытые решения)

| ADR | Статус | Что **УТВЕРЖДЕНО** | Что остается **OPEN** |
|---|---|---|---|
| **[ADR-007](./architecture/adr/ADR-007-analytical-execution-security.md)** | **ACCEPTED (PARTIAL SCOPE)** | DuckDB lockdown, fail-closed SQLGlot AST валидация, ограниченная регистрация датасетов, эфемерное выполнение DuckDB (`OD-009`), отключение внешнего доступа и расширений, лимиты ресурсов, **отключение Text-to-Python до верифицированного sandbox**. | **`OD-006`** — выбор конкретной технологии изолированного Python sandbox (блокирует Phase 4 / `MOD-13`). |
| **[ADR-008](./architecture/adr/ADR-008-dataset-storage-and-versioning.md)** | **ACCEPTED (PARTIAL SCOPE)** | Неизменяемые Parquet `dataset_version`, сохранение исходных загруженных файлов, неразрушающая очистка данных, история трансформаций (`lineage`), запрет выполнения Excel-макросов. | **`OD-008`** — точная политика многолистового импорта XLSX (один выбранный лист vs каждый лист как отдельный датасет). |

---

## 3. Отложенные открытые решения (`OPEN` — НЕ утверждены)

| ID | Тема | Когда требуется решение |
|---|---|---|
| **OD-005** | Основной LLM-провайдер, модель ключей (managed vs BYOK) и no-training тариф | До **Phase 3** (M2) |
| **OD-006** | Конкретная технология изолированного Python sandbox (`MOD-13`) | До **Phase 4** (включение `MOD-13`) |
| **OD-008** | Политика импорта многолистовых XLSX (1 лист vs каждый лист как датасет) | До реализации парсера XLSX в **Phase 2** |
| **OD-010** | Политика PII-маскирования, примеров строк для LLM и retention | До **Phase 3** |
| **OD-011** | Модель монетизации и дневной лимит стоимости/токенов в beta | До **Phase 3** (cap) / **Phase 6** (billing) |
| **OD-013** | Источник golden evaluation dataset и план пользовательской валидации | До **Phase 3** |
| **OD-014** | Добавление PostgreSQL RLS как defense-in-depth слоя | До **Phase 4** |

---

## 4. Утвержденные границы M1 / M2

- **M1 — Core Data Analyst (внутренний milestone, Phase 2):** Auth, личный workspace, CSV/Parquet/XLSX (с открытым `OD-008` до реализации парсера), валидация и изоляция парсера, Parquet, Profiling, базовый Data Quality, DuckDB lockdown (после spike безопасности), Dataset Management, Dashboard, базовые ECharts графики, i18n, `Taskiq + Redis` + DLQ.
- **M2 — Autonomous AI Data Analyst MVP v1.0 (Phase 3):** `LLM Gateway`, `Intent Classification`, уточняющие вопросы, `Query Planner`, однотабличный `Text-to-SQL` (DuckDB), `SQLGlot` AST fail-closed, изолированное выполнение `SEC-028`, `Result Validation` и сверка чисел, `Evidence & Reproducibility`, версионируемый `ChartSpec`, интерактивные визуализации, `Saved Analyses`, базовый tamper-evident audit trail.
- **За пределами MVP:** `Text-to-Python` (`MOD-13`), мультиагентная оркестрация, множественные коннекторы БД, продвинутый ML/AutoML, enterprise-биллинг и SAML SSO.

---

## 5. Подтвержденные инженерные принципы

1. Модульный монолит без преждевременных микросервисов и multi-agent систем.
2. Детерминированные вычисления; запрет выдуманных чисел LLM (`AIR-002`).
3. Безопасность и приватность по замыслу (`Security & Privacy by Design`).
4. Документирование security-меры **не** означает, что она технически реализована — обязательны реализация и верификация тестами/spike.
5. Неразрушающие операции над данными и версионирование артефактов.
6. Экономически управляемая интеграция LLM (`LLM Gateway`, лимиты, маршрутизация).

---

## 6. Подтверждение статуса репозитория и условия старта Phase 1

- **Статус репозитория:** строго **documentation-only**. Код приложения, зависимости, миграции БД, backend/frontend-модули и Docker-инфраструктура **не созданы**.
- **Условия безопасного старта Phase 1 — Architecture & Foundation:**
  1. Утверждены все блокеры Phase 1 (`OD-001`, `OD-002`, `OD-003`, `OD-004`, `OD-007`, `OD-009`, `OD-012` — **выполнено** в Task 0.3).
  2. Подтверждена целостность `v1.0.0-baseline` автоматической проверкой (ID, ссылки, трассируемость, отсутствие противоречий).
  3. В Phase 1 включается **DuckDB Security Feasibility Spike** (см. `ADR-007`, `SEC-028`) и проектирование **transactional outbox** (`ADR-003`) до перехода к Phase 2/M1.
  4. **Phase 1 не начата** и запускается только отдельной задачей.

---

## 7. Утверждённые архитектурные решения Phase 2 — Dataset Ingestion (`TASK 2.4`, 2027-01-02)

> **Источник утверждения:** явное утверждение Project Owner в диалоге `TASK 2.4 — MASTER IMPLEMENTATION` на базе baseline `dc8e4c0335ab1d77de5d7b86d30dbb2485760094`. Открытые решения `OD-006`, `OD-008` и `OD-014` остаются **`OPEN`** и настоящим разделом **не** изменяются.

| ID | Статус | Краткая формулировка утверждённого решения |
|---|---|---|
| **ING-DEC-01** | **APPROVED** | Промежуточный нетерминальный статус **`processed`** (`uploaded → validating → converting → processed`; будущая `TASK 2.5`: `processed → profiling → ready`), без фиктивного `profile_json`/`quality_report_json`/`quality_score`. |
| **ING-DEC-02** | **APPROVED** | Option A — scoped Internal Ingestion API (`/internal/v1/ingestion/*`) внутри `apps/api`; полная изоляция `workers/taskiq_worker` от PG, `StorageBackend` и signing-ключей capability. |
| **ING-DEC-03** | **APPROVED** | Zero-copy для загруженного `.parquet` (`parquet_storage_key = raw_storage_key`), сохранение исходных `sha256`/`file_size_bytes`, обязательный ref-check перед любым `delete_object()`. |
| **ING-DEC-04** | **APPROVED** | Аддитивные `max_attempts` и `dead_lettered_at` в `public.outbox_events`; `ada_outbox_dispatcher` получает `UPDATE` только на `dead_lettered_at` (не на `max_attempts`); потолок `ingestion_generation_count`. |
| **ING-DEC-05** | **APPROVED** | Три разделённых криптографических домена (`JWT_SIGNING_KEY`, `INGESTION_HMAC_*`, API-only `INGESTION_CAPABILITY_*`), capability tokens и **fail-closed** Redis replay protection (`SET NX EX 90`) плюс сетевая изоляция. |
| **ING-DEC-06** | **APPROVED** | Стартовые лимиты: `max_attempts=3`, `max_total_generations=10`, `processing_timeout=180s`, `lease_ttl=60s`, `heartbeat=15s`, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000`. |
