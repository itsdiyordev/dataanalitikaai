# Проектирование компонентов Backend (Backend Component Design)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `17_BACKEND_COMPONENT_DESIGN.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Технологии** | Python 3.12+, FastAPI, Pydantic v2, Taskiq, Redis, SQLGlot, DuckDB, Polars |
| **Диаграмма** | [03_backend_component_architecture.md](./architecture/diagrams/03_backend_component_architecture.md) |

---

## 1. Слоистая структура внутри каждого модуля

Каждый доменный модуль `BCM-XX` модульного монолита строится по единому предсказуемому шаблону (удобно для разработки с AI-агентами в Antigravity IDE):

```text
modules/<module_name>/
  router.py        # Тонкий FastAPI транспорт: схемы запроса/ответа, DI, AuthZ dependency
  schemas.py       # Pydantic v2 DTO (вход/выход API, внутренние контракты)
  service.py       # Бизнес-логика и оркестрация (не знает деталей HTTP/FastAPI)
  repository.py    # Доступ к PostgreSQL (только параметризованные запросы, scoped по workspace_id)
  ports.py         # Интерфейсы (Protocol/ABC) внешних зависимостей при необходимости
  errors.py        # Стабильные доменные коды ошибок (i18n-friendly)
```

> *Примечание:* выше приведена архитектурная схема организации кода; сами файлы `.py` в Task 1.1 **не создаются**.

---

## 2. Реестр 15 логических модулей backend (`BCM-01`–`BCM-15`)

| ID | Модуль | Покрытые `MOD` | Ответственность и границы | Владение данными |
|---|---|---|---|---|
| **BCM-01** | **Identity & Authentication** | `MOD-02` | Регистрация, вход, logout, Argon2id, короткоживущие access JWT, хешированные refresh-токены + rotation + reuse detection, rate limiting, CSRF (при cookies), порт `AuthProvider` (OIDC-ready, `ADR-002`) | `refresh_tokens`, auth-часть `users` |
| **BCM-02** | **User Management** | `MOD-01` | Профиль пользователя, смена пароля, просмотр/отзыв активных сессий, деактивация/мягкое удаление аккаунта (`FR-003`) | Профильные поля `users` |
| **BCM-03** | **Workspace Management** | `MOD-29` | Персональный workspace по умолчанию (M1), проверка членства и RBAC-политик на каждом запросе, квоты хранилища и LLM-бюджета; готовность к организациям Phase 4 | `workspaces`, `workspace_memberships` |
| **BCM-04** | **Dataset Management** | `MOD-05`, `MOD-06`, `MOD-07` | **Основа реестра реализована (`TASK 2.1`):** `datasets` и `dataset_versions` (`0007_create_dataset_registry`), составные FK изоляции, `DatasetRepository`, `DatasetRegistryService`, машина состояний `FR-014`. Upload/парсеры/профилирование/качество — следующие задачи Phase 2 | `datasets`, `dataset_versions` |
| **BCM-05** | **File Upload** | `MOD-04` | Потоковый прием CSV/Parquet/XLSX, валидация расширения/MIME/magic bytes/размера/строк/колонок/zip-bomb/без макросов, preview параметров парсинга, санитизация имен, постановка задачи нормализации через outbox | Транзитные staging-операции (передает финал в `BCM-04`/`BCM-12`) |
| **BCM-06** | **Data Source Registry** | `MOD-23` (future) | Унифицированный реестр источников данных: в M1/M2 — только `duckdb_file` (зарегистрированные `dataset_versions` workspace); в Phase 5 — read-only SQL-коннекторы с SSRF-защитой и allowlist | `data_sources` |
| **BCM-07** | **Analysis Orchestration** | `MOD-09`, `MOD-10`, `MOD-16` | Сессии анализа, постановка задач `analysis_jobs`, координация шагов M2-пайплайна в worker (`analysis_steps`), `Result Validation` (техническая, sanity, сверка чисел с текстом `AIR-002`), сохранение `Evidence Graph` и `Saved Analyses`, обратная связь | `analysis_sessions`, `analysis_jobs`, `analysis_steps`, `execution_runs` |
| **BCM-08** | **LLM Gateway** | Cross-cutting | Провайдеро-независимый слой AI: `Provider Adapter`, `Model Router`, `Prompt Registry` (версии), `Structured Output Validator` (Pydantic), `Token & Cost Tracking`, retry/timeout/fallback, защита от утечки сырых данных (`SEC-021`) | `prompt_versions`, `llm_usage_records` |
| **BCM-09** | **Query Planning** | `MOD-11`, `MOD-12` | Построение типизированного `AnalysisPlan` из intent + `Schema Context Pack` + качества, проверка достаточности данных, генерация DuckDB SQL (1 таблица в M2), ограниченный retry ≤ 2 для безопасных синтаксических ошибок | `query_artifacts` (черновик/план) |
| **BCM-10** | **SQL Validation** | `MOD-14` | Обязательный fail-closed шлюз `SQLGlot` AST: allowlist только `SELECT`/`WITH`, allowlist таблиц/колонок текущего `workspace_id`, запрет DDL/DML/`ATTACH`/`INSTALL`/`LOAD`/`COPY`/`EXPORT`/`PRAGMA`/файловых и сетевых функций, принудительный `LIMIT`, логирование блокировок | Валидационный статус и `reason_code` в `query_artifacts` |
| **BCM-11** | **Visualization Management** | `MOD-18` | Детерминированный подбор и Pydantic-валидация версионируемого канонического `ChartSpec` (`schema_version`, без JS/HTML, `ADR-004`), привязка к `result_artifact` и `evidence_references` | `visualizations` |
| **BCM-12** | **Artifact Management** | Cross-cutting | Единая точка доступа к `StorageBackend` (`ADR-005`): логические ключи, атомарная запись (`temp → final`), SHA-256 контрольные суммы, проверка целостности, авторизованная потоковая выдача, orphan cleanup, учет квот | `result_artifacts` и ссылки на файловые артефакты |
| **BCM-13** | **Report Management** | `MOD-22` | Экспорт таблицы CSV/JSON (с защитой от CSV Formula Injection `SEC-009`), Markdown-экспорт анализа (P1); задел под многосекционный конструктор и расписание в Phase 5 | `reports` |
| **BCM-14** | **Audit Logging** | `MOD-28` | **Основа реализована (`TASK 1.10`):** append-only таблица `audit_events`, SHA-256 `hash-chain` (`sha256-v1`) с `pg_advisory_xact_lock`, триггеры, роль `ada_audit_writer`, интеграция `auth.*` и `workspace.access.denied`; без секретов и сырых таблиц. Верификация/UI/экспорт (`FR-084`/`FR-085`/`FR-093`) — Phase 4 | `audit_events` |
| **BCM-15** | **Settings & Localization** | `MOD-01` (`ADR-006`) | Валидация языковых настроек (`en` default / `ru`), каталог стабильных кодов ошибок/статусов, определение `response_language` для `BCM-07`/`BCM-08` без дублирования бизнес-логики | Настройки локали/часового пояса в `users` / `workspaces` |

---

## 3. Синхронные vs Асинхронные операции

| Операция | Режим | Причина / Механизм |
|---|---|---|
| Login, logout, refresh, `/me`, обновление профиля/языка | **Sync (REST)** | Быстрый OLTP (< 100–300 ms Target) |
| Списки датасетов, карточка, метаданные, preview первых строк (из готового Parquet/кэша) | **Sync (REST)** | Быстрое чтение с пагинацией |
| Инициация загрузки файла (`POST /uploads`) | **Sync прием + Async обработка** | API проверяет лимиты/magic bytes, стримит в staging, атомарно пишет `job + outbox_event` и возвращает `202` |
| Парсинг CSV/XLSX, конвертация в Parquet, Profiling, Data Quality | **Async (Taskiq Worker)** | Тяжелые I/O и CPU операции; прогресс стримится через SSE |
| Аналитический вопрос к AI (`POST .../questions`) | **Async (Taskiq + Analytics Worker)** | Многошаговый LLM + DuckDB пайплайн; `202` + SSE |
| Ручной просмотр сохраненного анализа (`Saved Analyses`) | **Sync (REST)** | Чтение готового `Evidence Graph` без вызова LLM |
| Экспорт небольшого результата (CSV/JSON/MD до порога) | **Sync stream** | Мгновенная потоковая отдача с CSV escaping |
| Крупный экспорт / будущие PDF-отчеты / orphan cleanup / reconciliation | **Async (Taskiq Worker)** | Не блокирует API-пул |

---

## 4. Инфраструктурные порты (Dependency Inversion)

| Порт | Интерфейс | Реализация M1/M2 | Будущая реализация |
|---|---|---|---|
| `AuthProvider` | Аутентификация и проверка внешних токенов | `LocalAuthProvider` (Argon2id + JWT) | `OIDCAuthProvider` (Phase 4–6) |
| `StorageBackend` | `put_atomic`, `get_stream`, `delete`, `exists`, `verify_checksum`, `list_orphans` | `LocalFsStorageAdapter` (`ADR-005`) | `S3CompatibleStorageAdapter` |
| `JobDispatch` | Постановка задачи в транзакции через `outbox_events` | `PostgresOutboxDispatcher` → `Taskiq/Redis` | Тот же контракт с несколькими worker-пулами |
| `AnalyticsExecutor` | `execute(validated_sql, authorized_dataset_refs, limits)` | `IsolatedDuckDBWorkerClient` (`SEC-028`) | `ExternalDBExecutor` (`MOD-23`), `PythonSandboxExecutor` (`MOD-13`, gated) |
| `LLMProvider` | `generate_structured(prompt, schema, params)` | Адаптер выбранного провайдера (`OD-005`) | Мультипровайдер / local OpenAI-compatible |

---

## 5. Фоновая обработка и надежная диспетчеризация (`ADR-003`)

Полная диаграмма: [06_transactional_outbox_sequence.md](./architecture/diagrams/06_transactional_outbox_sequence.md).

### 5.1 Жизненный цикл задачи (`analysis_jobs`)
`pending_dispatch` → `queued` → `running` → (`succeeded` | `needs_clarification` | `failed` | `timed_out` | `cancelled`).

### 5.2 Решение проблемы «PostgreSQL COMMIT успешен, Redis недоступен»
1. API в **одной** транзакции PostgreSQL создает `analysis_jobs (status='pending_dispatch', idempotency_key=...)` и `outbox_events (status='pending')`.
2. API возвращает `202 Accepted` со статусом **`pending_dispatch`** (не заявляя ложно, что задача уже принята Redis).
3. `Outbox Dispatcher` выбирает готовые записи (`SELECT ... FOR UPDATE SKIP LOCKED`), публикует сообщение в Redis (`Taskiq`) и только после `ACK` отмечает `published` / `queued`.
4. При сбое Redis увеличиваются `attempts` и `next_attempt_at` (экспоненциальный backoff с jitter); задача остается в PostgreSQL и будет доставлена после восстановления Redis.

### 5.3 Идемпотентность, retries, graceful shutdown, DLQ и reconciliation
- **Идемпотентность:** уникальный `idempotency_key` на задачу; worker перед исполнением выполняет атомарный `claim` в PostgreSQL. Повторная доставка уже выполняемой/завершенной задачи получает `ACK` без повторного запуска.
- **Retries:** только для транзиентных ошибок (временная недоступность брокера/LLM HTTP 429/5xx). Ошибки валидации файлов, SQL-security и невалидных данных **не** ретраятся.
- **Graceful shutdown:** обработка `SIGTERM`/`SIGINT` — прекращение приема новых сообщений, завершение текущих задач в пределах `grace_period`, безопасный перевод незавершенных задач для reconciliation.
- **Dead-letter (`failed_jobs`):** после исчерпания попыток или фатального сбоя пишется запись в `failed_jobs` (`job_id`, `task_type`, `error_code`, санированное сообщение, `trace_id`, `attempts`) для диагностики и ручного перезапуска.
- **Reconciliation process:** периодическая фоновая задача находит зависшие `pending_dispatch` (слишком старые) и `running` (превысившие heartbeat/TTL), повторно ставит в outbox либо переводит в `failed`/`timed_out` с аудитом.

---

## 6. Целевое разделение прав модулей (Anti-Coupling Rules)
- Роутеры не импортируют `repository.py` напрямую — только `service.py`.
- Внешние SDK (`openai`/`anthropic`/`boto3`/`duckdb`) изолированы внутри адаптеров портов, не в доменных сервисах.
- Любая операция над `workspace`-ресурсами требует явного аргумента `workspace_context: WorkspaceContext` (не полагается на глобальное состояние).
