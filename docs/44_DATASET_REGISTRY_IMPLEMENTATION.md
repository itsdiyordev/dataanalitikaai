# Dataset Registry & Versioning Foundation (TASK 2.1)

> **Статус:** Реализована основа реестра датасетов и неизменяемого версионирования (`MOD-05`, `ADR-008`, `FR-014`/`FR-018`/`FR-019` база) в модуле `apps/api/src/autonomous_data_analyst/modules/datasets/` с миграцией `0007_create_dataset_registry`.
> **Вне области TASK 2.1:** Upload API, парсеры CSV/Parquet/XLSX (`OD-008` остаётся **`OPEN`**), профилирование, оценка качества, Taskiq-задачи, DuckDB execution (`SEC-028` не завершён), frontend UI, PostgreSQL RLS (`OD-014` остаётся **`OPEN`**). **File Analyst MVP (M1) ещё НЕ функционален.**

---

## 1. Схема БД и миграция `0007_create_dataset_registry`

Цепочка Alembic:
`0001_create_outbox_events` → `0002_create_identity_auth_tables` → `0003_add_refresh_token_families` → `0004_workspaces_and_memberships` → `0005_enforce_workspace_owner_fk` → `0006_create_audit_events` → **`0007_create_dataset_registry`**.

Миграции `0001`–`0006` не изменялись.

### `public.datasets`
| Колонка | Тип | Ограничения |
|---|---|---|
| `id` | `UUID PK` | Уникальный ID датасета |
| `workspace_id` | `UUID NOT NULL` | `FK workspaces.id ON DELETE CASCADE` |
| `created_by` | `UUID NULL` | `FK users.id ON DELETE SET NULL` |
| `name` | `VARCHAR(200) NOT NULL` | `CHECK length(btrim(name)) > 0` |
| `description` | `TEXT NULL` | Опциональное описание |
| `tags` | `JSONB NOT NULL` | `DEFAULT '[]'`, `CHECK jsonb_typeof(tags) = 'array'`, `CHECK octet_length(tags::text) <= 4096` |
| `status` | `VARCHAR(32) NOT NULL` | `CHECK IN ('active', 'archived', 'deleted')` |
| `current_version_id` | `UUID NULL` | Составной FK `fk_datasets_current_version_scope`: `(id, workspace_id, current_version_id) → dataset_versions(dataset_id, workspace_id, id)` |
| `deleted_at` | `TIMESTAMPTZ NULL` | `CHECK (status = 'deleted' AND deleted_at IS NOT NULL) OR (status <> 'deleted' AND deleted_at IS NULL)` |
| `created_at` / `updated_at` | `TIMESTAMPTZ NOT NULL` | Серверные метки времени UTC |

Ограничения и индексы: `uq_datasets_id_workspace`, `ix_datasets_workspace_status_updated`, `ix_datasets_workspace_name`.

### `public.dataset_versions`
| Колонка | Тип | Ограничения |
|---|---|---|
| `id` | `UUID PK` | Уникальный ID версии |
| `dataset_id` | `UUID NOT NULL` | Часть составного FK `fk_dataset_versions_dataset_workspace` |
| `workspace_id` | `UUID NOT NULL` | `(dataset_id, workspace_id) → datasets(id, workspace_id) ON DELETE CASCADE` |
| `version_number` | `INTEGER NOT NULL` | `CHECK > 0`, `UNIQUE (dataset_id, version_number)` |
| `parent_version_id` | `UUID NULL` | Составной self-FK `fk_dataset_versions_parent_scope`: `(dataset_id, workspace_id, parent_version_id) → dataset_versions(dataset_id, workspace_id, id)` |
| `original_filename` | `VARCHAR(255) NOT NULL` | `CHECK length(btrim(original_filename)) > 0` (basename без разделителей пути) |
| `file_format` | `VARCHAR(16) NOT NULL` | `CHECK IN ('csv', 'parquet', 'xlsx')` |
| `raw_storage_key` / `parquet_storage_key` | `VARCHAR(512) NULL` | Частичные уникальные индексы (`WHERE ... IS NOT NULL`) |
| `file_size_bytes` | `BIGINT NULL` | `CHECK >= 0` |
| `sha256` | `VARCHAR(64) NULL` | `CHECK` 64 hex символа нижнего регистра |
| `row_count` / `col_count` | `BIGINT / INTEGER NULL` | `CHECK >= 0` |
| `status` | `VARCHAR(32) NOT NULL` | `CHECK IN ('uploaded', 'validating', 'converting', 'profiling', 'ready', 'failed')` |
| `error_code` | `VARCHAR(64) NULL` | Безопасный код ошибки при `status = 'failed'` |
| `schema_json` / `profile_json` / `quality_report_json` / `lineage_spec` | `JSONB NULL` | Проверка `jsonb_typeof` на уровне БД |
| `quality_score` | `NUMERIC(5,2) NULL` | `CHECK 0..100` |
| `created_at` | `TIMESTAMPTZ NOT NULL` | UTC |

Обратимость: `downgrade()` сначала удаляет `fk_datasets_current_version_scope`, затем `dataset_versions` и `datasets`, не затрагивая таблицы Phase 1.

---

## 2. Изоляция workspace и безопасность

- Каждый метод `DatasetRepository` требует явный `workspace_id` — **незащищённых unscoped-методов нет**.
- Каждый метод `DatasetRegistryService` требует проверенный `WorkspaceContext` (`modules/workspaces/context.py`), никогда не доверяя сырому клиентскому `workspace_id`.
- Доступ к чужому `dataset_id` или `version_id` возвращает единую ошибку `404 DATASET_NOT_FOUND` / `DATASET_VERSION_NOT_FOUND` без раскрытия существования чужих сущностей.
- PostgreSQL составные FK исключают cross-workspace и cross-dataset ссылки для `dataset_versions`, `current_version_id` и `parent_version_id`.
- **PostgreSQL RLS (`OD-014`):** не реализован, остаётся **`OPEN`**.

---

## 3. Конкурентность, неизменяемость и транзакции

- `DatasetRepository` и `DatasetRegistryService` **никогда не делают `commit()` или `rollback()` самостоятельно** (транзакцией владеет вызывающий слой). После `IntegrityError` / `DuplicateVersionNumberError` вызывающий код обязан явно выполнить `await session.rollback()` перед дальнейшими операциями с сессией.
- Порядок блокировок (без deadlock): сначала `SELECT ... FROM datasets WHERE id = :id AND workspace_id = :ws FOR UPDATE`, затем `SELECT ... FROM dataset_versions ... FOR UPDATE` (`get_version_for_update()`).
- Уникальный индекс `uq_dataset_versions_dataset_version_number` служит финальной защитой PostgreSQL (конфликт транслируется в `DuplicateVersionNumberError`).
- Машина состояний `FR-014`: `uploaded → validating → converting → profiling → ready` (или `failed` с любого незавершённого шага). **`ready` и `failed` являются терминальными и неизменяемыми** — запрет защищён как в `DatasetRegistryService.transition_version_status()`, так и в `DatasetRepository.update_version_processing_state()`.
- Переход в `ready` разрешён только при наличии всех обязательных метаданных целостности: `parquet_storage_key`, `sha256`, `file_size_bytes`, `row_count`, `col_count`.
- В `current_version_id` можно продвинуть только версию в статусе `ready`, принадлежащую тому же `(dataset_id, workspace_id)`.

---

## 4. Покрытие тестами

- `apps/api/tests/unit/test_datasets_unit.py`: валидация полей/тегов/имени файла/ключей/`sha256`/`quality_score`/`error_code`, матрицы допустимых переходов состояний.
- `apps/api/tests/integration/test_datasets_integration.py` (реальный PostgreSQL 18): миграция `0006 → 0007 → 0006 → 0007` с сохранением данных Phase 1, все составные FK (`dataset_versions`, `current_version_id`, `parent_version_id`), уникальность `(dataset_id, version_number)` и storage keys, `CHECK` `deleted_at`/`status`, изоляция workspace, конкурентная вставка 10 версий (`1..10`), конкурентный `set_current_version()`, неизменяемость `READY`/`FAILED` на уровне сервиса и репозитория, проверка всех обязательных полей для `READY`, поведение транзакции после `IntegrityError` (`PendingRollbackError` → явный `rollback()` → восстановление сессии), мягкое удаление, откат транзакции.
- `apps/api/tests/unit/test_alembic_config.py`: head `0007_create_dataset_registry`, 7 ревизий, наличие составных FK в `Base.metadata`.

---

## 5. Известные ограничения и отложенные задачи

- **Hard-delete датасета с активным `current_version_id`:** `fk_datasets_current_version_scope` использует `ON DELETE NO ACTION`; перед физическим удалением строки датасета требуется сбросить `current_version_id = NULL` (в обычной работе используется мягкое удаление `status = 'deleted'`).
- **Отложенная функциональность (следующие задачи Phase 2+):** Upload API, парсеры CSV/Parquet/XLSX (`OD-008` **`OPEN`**), Taskiq ingest-воркеры, Profiling/Data Quality, production DuckDB Analytics Worker (`SEC-028` не завершён), ECharts, Frontend страницы датасетов, LLM/AI, `OD-006`/`OD-014` (`OPEN`).
