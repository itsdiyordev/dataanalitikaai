# Архитектура БД и данных (Database & Data Architecture)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `19_DATABASE_AND_DATA_ARCHITECTURE.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Хранилища** | PostgreSQL (OLTP метаданные), Redis (транзиентный слой), Local StorageBackend → будущий S3 (`ADR-005`), DuckDB + Parquet (`ADR-007`/`ADR-008`) |
| **Примечание** | SQL-миграции **не создаются**. Типы полей концептуальные (будут уточнены в Phase 1). |

---

## 1. Распределение владения данными по компонентам

| Категория данных | Хранилище-владелец | Формат | Примечание |
|---|---|---|---|
| Пользователи, workspace, членства, роли | **PostgreSQL** | Реляционные таблицы | Источник истины AuthZ |
| Хеши refresh-токенов | **PostgreSQL** | Реляционная таблица (`refresh_tokens`) | Только хеши, никогда plaintext |
| Метаданные датасетов, версий, профилей, качества, lineage | **PostgreSQL** | Реляционные таблицы + компактный JSONB | Без сырых строк таблиц |
| Задачи, шаги, outbox, DLQ (`failed_jobs`) | **PostgreSQL** | Реляционные таблицы | Устойчивое состояние очереди (`ADR-003`) |
| Evidence Graph (план, SQL, run, ссылки, объяснения, `ChartSpec`) | **PostgreSQL** (+ артефакты таблиц в Storage) | Реляционные + JSONB | Строгая привязка к `dataset_version` |
| Промпты и учет LLM-токенов/стоимости | **PostgreSQL** | `prompt_versions`, `llm_usage_records` | База для cost ledger |
| Журнал аудита (`audit_events`) | **PostgreSQL** | Append-only + hash-chain | Tamper-evident (`SEC-019`/`027`) |
| Очередь сообщений Taskiq, rate limit, SSE pub/sub | **Redis** | Ephemeral / AOF | Не является источником истины |
| Исходные файлы (CSV/Parquet/XLSX), staging, нормализованные Parquet `vN`, `result_artifacts`, экспорты | **StorageBackend** (`Local FS` → `S3`) | Бинарные / Parquet / JSON / CSV | **Запрещено хранить в PostgreSQL** |
| Временные вычисления SQL | **Analytics Worker (DuckDB)** | Ephemeral in-memory | Состояние удаляется после запроса |

---

## 2. Концептуальная ER-диаграмма (PostgreSQL)

```mermaid
erDiagram
    users ||--o{ refresh_tokens : "owns"
    users ||--o{ workspace_memberships : "has"
    workspaces ||--o{ workspace_memberships : "includes"
    workspaces ||--o{ data_sources : "owns"
    workspaces ||--o{ datasets : "owns"
    workspaces ||--o{ analysis_sessions : "owns"
    workspaces ||--o{ reports : "owns"
    workspaces ||--o{ audit_events : "scopes"
    workspaces ||--o{ llm_usage_records : "tracks"

    datasets ||--o{ dataset_versions : "versions"
    dataset_versions ||--o| dataset_versions : "parent_version"
    data_sources ||--o{ dataset_versions : "registers"

    analysis_sessions ||--o{ analysis_jobs : "spawns"
    dataset_versions ||--o{ analysis_sessions : "context_pin"
    analysis_jobs ||--o{ analysis_steps : "contains"
    analysis_jobs ||--o{ outbox_events : "dispatches"
    analysis_jobs ||--o{ query_artifacts : "produces"
    analysis_jobs ||--o{ llm_usage_records : "incurs"

    query_artifacts ||--o{ execution_runs : "executed_as"
    dataset_versions ||--o{ execution_runs : "queried_on"
    execution_runs ||--o{ result_artifacts : "materializes"
    result_artifacts ||--o{ visualizations : "renders"
    prompt_versions ||--o{ llm_usage_records : "used_by"
    prompt_versions ||--o{ query_artifacts : "generated_with"
```

---

## 3. Спецификация концептуальных сущностей (20 таблиц)

| Таблица | PK | Ключевые FK | Tenant / Ownership | Важные индексы / Unique constraints | Retention / Примечание |
|---|---|---|---|---|---|
| `users` | `id` (UUID) | — | Global identity | `UNIQUE(email_normalized)` | Хранит `password_hash` (Argon2id), `locale` (`en`/`ru`), `auth_provider`, `external_subject_id`, `status` |
| `refresh_tokens` | `id` (UUID) | `user_id` | User-scoped | `UNIQUE(token_hash)`, `idx(user_id, family_id, revoked_at)` | Очистка просроченных после TTL |
| `workspaces` | `id` (UUID) | `owner_user_id` | Корневой tenant | `idx(owner_user_id)` | `type` (`personal`/`organization`), квоты хранения и токенов |
| `workspace_memberships` | `id` (UUID) | `workspace_id`, `user_id` | `workspace_id` | `UNIQUE(workspace_id, user_id)` | `role` (`ROLE-01`..`ROLE-04`); M1: 1 owner-членство |
| `data_sources` | `id` (UUID) | `workspace_id` | `workspace_id` | `UNIQUE(workspace_id, name)` | M1/M2: `duckdb_file`; Phase 5: read-only SQL + encrypted secret ref |
| `datasets` | `id` (UUID) | `workspace_id`, `created_by` | `workspace_id` | `idx(workspace_id, status, updated_at)` | Название, описание, теги, ссылка на `current_version_id` (для новых сессий) |
| `dataset_versions` | `id` (UUID) | `dataset_id`, `workspace_id`, `parent_version_id`, `data_source_id` | `workspace_id` | `UNIQUE(dataset_id, version_number)` | **Неизменяема**: `raw_storage_key`, `parquet_storage_key`, `sha256`, `row_count`, `col_count`, `schema_json`, `profile_json`, `quality_report_json`, `quality_score`, `lineage_spec` |
| `analysis_sessions` | `id` (UUID) | `workspace_id`, `user_id`, `pinned_dataset_version_id` | `workspace_id` | `idx(workspace_id, user_id, updated_at)` | Заголовок, признак `is_saved`, заметки; пинит исходную `dataset_version` |
| `analysis_jobs` | `id` (UUID) | `workspace_id`, `session_id`, `requested_by` | `workspace_id` | `UNIQUE(workspace_id, idempotency_key)`, `idx(status, updated_at)` | `job_type`, `status`, `attempts`, `max_attempts`, `error_code`, `trace_id`, `cancel_requested_at` |
| `analysis_steps` | `id` (UUID) | `job_id`, `workspace_id` | `workspace_id` | `UNIQUE(job_id, step_order)` | `step_type` (`intent`/`plan`/`sql`/`validate`/`execute`/`verify`/`explain`/`chart`), `status`, `latency_ms`, `payload_json` |
| `query_artifacts` | `id` (UUID) | `job_id`, `workspace_id`, `prompt_version_id` | `workspace_id` | `idx(job_id, version)` | `plan_version`, `analysis_plan_json`, `candidate_sql`, `validated_sql`, `validation_status`, `validation_reason` |
| `execution_runs` | `id` (UUID) | `workspace_id`, `query_artifact_id`, `dataset_version_id` | `workspace_id` | `idx(workspace_id, created_at)` | `executor_type` (`duckdb_worker`), `status`, `latency_ms`, `row_count`, `truncated`, `result_summary_hash`, `error_code` |
| `result_artifacts` | `id` (UUID) | `workspace_id`, `execution_run_id` | `workspace_id` | `UNIQUE(storage_key)`, `idx(execution_run_id)` | `storage_key`, `format` (parquet/json/csv), `sha256`, `byte_size`, `validation_flags_json` |
| `visualizations` | `id` (UUID) | `workspace_id`, `result_artifact_id`, `session_id` | `workspace_id` | `idx(session_id, created_at)` | `chart_spec_schema_version`, `chart_spec_json` (версионируемый), `is_saved` |
| `reports` | `id` (UUID) | `workspace_id`, `created_by` | `workspace_id` | `idx(workspace_id, updated_at)` | P1: экспортируемые снимки; Phase 5: многосекционные отчеты и расписание |
| `audit_events` | `event_id` (UUID) | `workspace_id` (nullable для global auth), `actor_user_id` | `workspace_id` | `idx(workspace_id, created_at)`, `idx(action_type, status)`, `idx(trace_id)` | **Append-only**; `prev_hash`, `entry_hash` (`SEC-027`); retention по политике (`OD-010`) |
| `outbox_events` | `id` (UUID) | `job_id` | Infra | `idx(status, next_attempt_at)` (partial на `pending`) | Очистка старых `published` после retention |
| `failed_jobs` | `id` (UUID) | `job_id`, `workspace_id` | `workspace_id` / Infra | `idx(resolved_at, created_at)` | DLQ-записи: `task_type`, `error_code`, safe message, `trace_id`, `attempts` |
| `prompt_versions` | `id` (UUID) | — | Global / Config | `UNIQUE(prompt_key, semver)` | Семантический реестр промптов, статус (`active`/`archived`), хеш шаблона |
| `llm_usage_records` | `id` (UUID) | `workspace_id`, `job_id`, `prompt_version_id` | `workspace_id` | `idx(workspace_id, created_at)` | `provider`, `model_id`, `stage`, `input_tokens`, `output_tokens`, `estimated_cost_usd`, `latency_ms`, `status` |

*Допущение по типам:* UUID для PK предотвращают перечисление ID в API; `timestamptz` (UTC) для всех меток времени; `numeric` (не float) для стоимости токенов. Окончательные DDL-типы фиксируются в Phase 1.

---

## 4. Локальное хранилище и надежность артефактов (`ADR-005`)

Иерархия логических ключей (никогда не содержит пользовательских имен файлов):
- Staging: `staging/{workspace_id}/{upload_uuid}.tmp`
- Исходный загруженный файл: `workspaces/{workspace_id}/datasets/{dataset_id}/v{ver}/source.bin` *(read-only)*
- Нормализованный Parquet: `workspaces/{workspace_id}/datasets/{dataset_id}/v{ver}/data.parquet` *(immutable)*
- Артефакт результата: `workspaces/{workspace_id}/runs/{execution_run_id}/result.parquet` *(или `.json`)*
- Экспорт: `workspaces/{workspace_id}/exports/{export_uuid}.{ext}`

### Жизненный цикл и гарантии надежности
1. **Atomic write:** запись в `.tmp` → `fsync` → атомарный `rename` на целевой ключ.
2. **Safe finalization:** статус `dataset_version` становится `Ready` в PostgreSQL **только** после успешного `rename` и записи `sha256` + `byte_size`.
3. **Checksums & integrity:** SHA-256 проверяется при повторном чтении критических артефактов и тестах восстановления.
4. **Orphan cleanup:** периодическая фоновая задача удаляет `.tmp` старше TTL и файлы, на которые нет ссылок в БД.
5. **Safe deletion:** проверка ссылок (например, предупреждение о сохраненных анализах), пометка в БД, затем удаление из `StorageBackend` и обновление квоты workspace.
6. **Quotas:** проверка `current_usage + incoming_size <= workspace.storage_quota_bytes` до финализации.

---

## 5. Архитектура воспроизводимости (Evidence Graph)

```text
Dataset (id)
  └── DatasetVersion (vN, sha256, schema_hash)  <-- НЕ переключается молча на vN+1!
        └── AnalysisSession (pinned_dataset_version_id)
              └── AnalysisJob (id, user_question, locale)
                    ├── PromptVersion (semver) + LLMUsageRecord (provider, model_id, cost)
                    ├── QueryArtifact (plan_version, analysis_plan, validated_sql)
                    └── ExecutionRun (query_run_id, stats, result_summary_hash)
                          └── ResultArtifact (storage_key, sha256, validation_flags)
                                ├── Visualization (chart_spec.schema_version, chart_spec_json)
                                └── Verified Explanation (AIR-002 checked numbers)
```

---

## 6. Распределение ролей DuckDB / Polars / Pandas
- **Polars (по умолчанию для ingest/простых преобразований):** быстрая и безопасная потоковая нормализация CSV/Parquet, контроль типов и памяти.
- **DuckDB (OLAP / SQL-движок):** детерминированные аналитические запросы поверх Parquet внутри изолированного `Analytics Worker` (`SEC-028`), профилирование больших таблиц.
- **Pandas (точечно, при необходимости):** только там, где сторонняя библиотека (например, XLSX-парсер или будущие `statsmodels`/`scikit-learn` в Phase 5–6) требует DataFrame.
