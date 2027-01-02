# Архитектура безопасности (Security Architecture)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `21_SECURITY_ARCHITECTURE.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Связанные требования** | `SEC-001`–`SEC-028`, `AC-SEC-001`–`AC-SEC-028` ([08_SECURITY_AND_PRIVACY_REQUIREMENTS.md](./08_SECURITY_AND_PRIVACY_REQUIREMENTS.md)) |
| **Диаграмма** | [07_security_boundary_diagram.md](./architecture/diagrams/07_security_boundary_diagram.md) |

> **Критическое замечание:** Данный документ описывает *целевую* архитектуру защиты. **Наличие архитектурного документа само по себе НЕ доказывает безопасность системы.** Ни один контроль не считается реализованным до написания кода и успешного прохождения верифицирующих тестов.

---

## 1. Модель границ доверия (Trust Boundaries `TB-0`–`TB-5`)

| Граница | Содержимое | Модель угроз / Векторы | Основные контрмеры |
|---|---|---|---|
| **TB-0** | Браузер и внешняя сеть | Подделка запросов, XSS, CSRF, brute-force, вредоносные файлы, prompt injection в вопросах | TLS, Security Headers (`CSP`, `HSTS`, `X-Content-Type-Options`), строгий `CORS`, rate limiting |
| **TB-1** | FastAPI API Perimeter | Обход AuthZ, IDOR, mass assignment, path traversal, zip-bomb в upload, раскрытие ошибок | `AuthN` (JWT/cookies), deny-by-default `workspace_id`/RBAC, Pydantic `extra='forbid'`, потоковая валидация upload |
| **TB-2** | PostgreSQL, Redis, StorageBackend | Межтенантные утечки, модификация аудита, чтение чужих артефактов, pickle RCE в очереди | Scoping по `workspace_id` (опц. RLS `OD-014`), JSON-only Redis, UUID-ключи + `realpath` guard, ограниченные DB-права на `audit_events` |
| **TB-3** | Outbox Dispatcher & Taskiq Workers | Потеря задач, OOM/DoS на парсере, SQL injection от LLM, утечка PII во внешний LLM | Outbox + idempotency, лимиты строк/колонок/распаковки парсера, `SQLGlot` AST fail-closed, `Context Builder` минимизация |
| **TB-4** | **Isolated Analytics Worker (`SEC-028`)** | Недоверенный LLM SQL, чтение произвольных файлов/сети, DoS CPU/RAM, межворксpace доступ | `non-root`, `internal_only` net, read-only mount одобренных `vN`, CPU/RAM/timeout, DuckDB lockdown (после spike!) |
| **TB-5** | External LLM Provider(s) | Утечка данных клиентов, обучение на данных, prompt injection в ответе, сбои/cost spike | `Schema Context Pack` вместо сырых таблиц (`OD-010`), no-training тариф (`OD-005`), delimiters (`SEC-015`), budget caps |

---

## 2. Матрица областей безопасности (по 13 доменам)

| Домен | Требуемый контроль (`SEC`/`ADR`) | Предлагаемый архитектурный механизм |
|---|---|---|
| **Authentication** | `SEC-001`–`004`, `ADR-002` | Argon2id (поддерживаемая библиотека), короткоживущий access JWT, хешированные refresh-токены + rotation + reuse detection, CSRF при cookies, единые нейтральные ошибки |
| **Workspace ownership** | `SEC-003`, `SEC-005` | Каждый ресурс связан с `workspace_id`; сервисы принимают обязательный `WorkspaceContext` |
| **Cross-workspace isolation** | `SEC-005`–`007` | Проверка членства и принадлежности объекта `workspace_id` на каждом API- и worker-вызове; `403`/`404` на чужие ID; UUID-ключи в хранилище |
| **File upload validation** | `SEC-008`, `SEC-009`, `SEC-025` | Allowlist расширений (`.csv`, `.parquet`, `.xlsx`), magic bytes/MIME, запрет `.xlsm`/макросов, лимит размера, лимит строк/колонок, лимит коэффициента распаковки |
| **Isolated file parsing** | `SEC-025` | Парсинг и конвертация выполняются **только** в отдельном `Taskiq Worker` с таймаутом и лимитами CPU/RAM (не в процессе API) |
| **SQL AST validation** | `SEC-011`, `FR-045`–`047` | Fail-closed `SQLGlot` AST в `BCM-10`: одиночный `SELECT`/`WITH`, allowlist таблиц/колонок workspace, принудительный `LIMIT`, запрет DDL/DML и опасных функций |
| **DuckDB lockdown** | `SEC-012`, `SEC-026`, `ADR-007` | Отключение `external_access` и автоустановки/автозагрузки расширений, запрет `ATTACH`/`INSTALL`/`LOAD`/`COPY`/`EXPORT`/`PRAGMA`/`read_csv`/`read_parquet`/`glob`/`httpfs`, эфемерное соединение |
| **Analytics Worker isolation** | **`SEC-028`** | Выделенный `non-root` контейнер/процесс без неограниченного интернета, ограниченный read-only mount, CPU/RAM/timeout квоты; **gate для M2** |
| **LLM privacy** | `SEC-021`, `SEC-022`, `NFR-013` | Передача только `Schema Context Pack` и ограниченных агрегатов; no-training API (`OD-005`); политика PII-маскирования (`OD-010`) |
| **Secrets** | `SEC-018` | Секреты только через env / secret manager; отсутствие ключей в репозитории/фронтенде/логах; шифрование credentials будущих коннекторов |
| **Audit integrity** | `SEC-019`, `SEC-027`, `FR-083`, `FR-093` | **Фундамент реализован (`TASK 1.10`):** append-only таблица `audit_events` (без FK на `users`/`workspaces`), триггеры на `UPDATE`/`DELETE`/`TRUNCATE`, SHA-256 `hash-chain` с `pg_advisory_xact_lock`, ручная роль `ada_audit_writer` (`SELECT`/`INSERT` only). `AC-FR-083` частично покрыт (события `dataset.*`/`sql.*` и `FR-093` — будущие задачи); честная оговорка о DBA/superuser |
| **Rate limiting** | `SEC-004`, `AIR-012` | Счетчики в Redis: auth-эндпоинты, upload, AI-запросы, плюс дневные/месячные лимиты LLM-токенов |
| **Resource exhaustion** | `FR-049`, `SEC-025`, `SEC-028` | Таймауты HTTP/worker/SQL, лимиты размера/строк/колонок/zip-bomb, квоты хранилища и concurrency, `LIMIT` на выдачу строк |

---

## 3. Честное разделение статусов безопасности

### 1. Обязательные требования безопасности (Required Controls)
`SEC-001`–`SEC-028` (зафиксированы в `v1.0.0-baseline` + `SEC-028` в Task 0.3).

### 2. Предлагаемые архитектурные механизмы (Proposed Mechanisms)
6 trust boundaries `TB-0`–`TB-5`, `BCM-10` (`SQLGlot` AST), выделенный `Analytics Worker` (`SEC-028`), `hash-chain` в `audit_events`, `Transactional Outbox`, `StorageBackend` с `realpath` guard и atomic writes, `ChartSpec` без JS/HTML.

### 3. Контроли, которые еще НЕ реализованы (Not Yet Implemented)
**100% технических контролей.** На этапе Task 1.1 существует только документация; код, конфигурации контейнеров, SQL-миграции и автотесты отсутствуют.

### 4. Необходимые тесты и проверки реализуемости (Security Feasibility Tests)
- **DuckDB Security Feasibility Spike** (**выполнен в `TASK 1.11`**, `ADR-007`, [43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md](./43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md)): на `DuckDB 2.0.1` + `PyArrow 27.0.0` подтверждён **Option B** (trusted PyArrow load → Arrow registration → `enable_external_access=false` + `lock_configuration=true`). Production `Analytics Worker` (`SEC-028`) и `OD-006` остаются незавершёнными / открытыми.
- **Adversarial SQL & DuckDB Regression Suite** (`AC-SEC-011`, `012`, `026`, `028`).
- **Cross-Workspace Isolation / IDOR Suite** (`AC-SEC-005`, `006`, `007`).
- **Prompt Injection & Data Exfiltration Suite** (`AC-AIR-007`, `AC-SEC-015`, `016`, `021`).
- **Malformed Upload / Zip-Bomb / CSV Injection Suite** (`AC-SEC-008`, `009`, `025`).
- **Python Sandbox Escape Suite** (`AC-SEC-013`, `014`) — обязательно до включения `MOD-13` в Phase 4.

### 5. Отложенные будущие решения (Deferred Future Decisions)
- **`OD-005`** — выбор LLM-провайдера, BYOK и no-training контракта (Phase 3).
- **`OD-006`** — технология изолированного Python sandbox (Phase 4).
- **`OD-008`** — политика многолистовых XLSX (Phase 2).
- **`OD-010`** — детальная политика PII-маскирования и сроков хранения (Phase 3).
- **`OD-014`** — добавление PostgreSQL Row-Level Security поверх сервисного scoping (Phase 4).
