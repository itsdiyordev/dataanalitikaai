# Base Audit Trail Foundation (TASK 1.10)

> **Статус:** Реализован базовый фундамент append-only, hash-chained журнала аудита (`FR-083`, `SEC-019`, `BCM-14`, `MOD-28`, `modules/audit/`).
> **Важная граница области:** `AC-FR-083` покрывает только **фундамент** и текущие события аутентификации/авторизации. Полный сценарий из четырёх событий (загрузка датасета, блокировка SQL, удаление датасета) **НЕ завершён**, пока не будут реализованы модули File Analyst и SQL execution. Возможности Phase 4 (`FR-084`, `FR-085`, `FR-093`, Audit Center UI, поиск/фильтрация, экспорт CSV/JSON, retention policy, публичная проверка целостности) **НЕ реализованы**.

---

## 1. Схема таблицы `public.audit_events` (миграция `0006_create_audit_events`)

Цепочка Alembic:
`0001_create_outbox_events` → `0002_create_identity_auth_tables` → `0003_add_refresh_token_families` → `0004_workspaces_and_memberships` → `0005_enforce_workspace_owner_fk` → **`0006_create_audit_events`**.

| Колонка | Тип | Ограничения / назначение |
|---|---|---|
| `event_id` | `UUID PK` | Уникальный идентификатор события |
| `actor_user_id` | `UUID NULL` | Инициатор; `NULL` для анонимных попыток входа. **Без FK** (история сохраняется при удалении пользователя) |
| `workspace_id` | `UUID NULL` | Область workspace; `NULL` для глобальных событий аутентификации/ограничения. **Без FK** (история сохраняется при удалении workspace) |
| `timestamp` | `TIMESTAMPTZ NOT NULL` | Серверное время UTC (нормализуется до микросекунд) |
| `action_type` | `VARCHAR(64) NOT NULL` | Стабильное имя действия (`CHECK` непустое) |
| `resource_type` | `VARCHAR(64) NOT NULL` | Тип ресурса (`CHECK` непустое) |
| `resource_id` | `VARCHAR(128) NULL` | Ограниченный идентификатор ресурса (без email/JWT/IP) |
| `status` | `VARCHAR(16) NOT NULL` | `CHECK IN ('allowed', 'blocked', 'failed')` |
| `trace_id` | `VARCHAR(128) NULL` | Серверный идентификатор трассировки запроса |
| `metadata` | `JSONB NOT NULL` | `DEFAULT '{}'`, `CHECK jsonb_typeof(metadata) = 'object'`, `CHECK octet_length(metadata::text) <= 4096` |
| `chain_scope_key` | `VARCHAR(64) NOT NULL` | `'global'` при `workspace_id IS NULL`, иначе `'workspace:' \|\| workspace_id::text` (`CHECK`) |
| `chain_position` | `BIGINT NOT NULL` | `CHECK > 0`, строго последовательная позиция внутри `chain_scope_key` |
| `prev_hash` | `VARCHAR(64) NOT NULL` | `sha256` hex предыдущей записи (`'0' * 64` для первой записи) |
| `entry_hash` | `VARCHAR(64) NOT NULL` | `sha256` hex канонической сериализации записи |
| `hash_version` | `VARCHAR(16) NOT NULL` | `CHECK = 'sha256-v1'` |

Индексы и уникальность:
- `uq_audit_events_scope_position`: `UNIQUE (chain_scope_key, chain_position)`
- `ix_audit_events_workspace_timestamp`: `(workspace_id, timestamp)`
- `ix_audit_events_action_status`: `(action_type, status)`
- `ix_audit_events_trace_id`: `(trace_id)`

---

## 2. Каталог событий

### Интегрированы в TASK 1.10
| `action_type` | `status` | `workspace_id` | Источник |
|---|---|---|---|
| `auth.registration.succeeded` | `allowed` | `NULL` (`global`) | `AuthService.register()` |
| `auth.login.succeeded` | `allowed` | `NULL` (`global`) | `AuthService.login()` |
| `auth.login.failed` | `failed` | `NULL` (`global`) | `AuthService.login()` |
| `auth.logout.succeeded` | `allowed` | `NULL` (`global`) | `AuthService.logout()` |
| `auth.refresh.succeeded` | `allowed` | `NULL` (`global`) | `AuthService.refresh()` |
| `auth.refresh.replay_detected` | `blocked` | `NULL` (`global`) | `AuthService.refresh()` |
| `auth.rate_limit.exceeded` | `blocked` | `NULL` (`global`) | `AuthService._enforce_rate_limit()` |
| `workspace.access.denied` | `blocked` | `workspace.id` или `NULL` (`global` при неизвестном/отсутствующем workspace) | `WorkspaceService` |

### Зарезервированы для будущих задач (НЕ интегрированы)
- `dataset.uploaded` (File Analyst MVP)
- `dataset.deleted` (File Analyst MVP)
- `sql.execution.blocked` (DuckDB / SQLGlot)
- `sql.execution.allowed` (DuckDB / SQLGlot)

Контракт для будущих модулей: вызвать `AuditRecorder.record_event(session, AuditEventInput(...))` **внутри той же PostgreSQL транзакции**, что и бизнес-изменение (для успешных операций), либо явно закоммитить запись перед выбросом доменного исключения безопасности (для заблокированных/отклонённых операций).

---

## 3. Алгоритм канонического хеширования (`sha256-v1`)

1. **Genesis hash:** `'0' * 64` для `chain_position = 1` в каждом `chain_scope_key`.
2. **Области цепочек (`chain_scope_key`):**
   - `workspace_id IS NULL` → `'global'`
   - `workspace_id IS NOT NULL` → `'workspace:<uuid>'`
3. **Каноническая сериализация (`modules/audit/hashing.py`):**
   - Все неизменяемые поля: `action_type`, `actor_user_id`, `chain_position`, `chain_scope_key`, `event_id`, `hash_version`, `metadata`, `prev_hash`, `resource_id`, `resource_type`, `status`, `timestamp` (`YYYY-MM-DDTHH:MM:SS.ffffffZ`), `trace_id`, `workspace_id`.
   - `json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")`.
   - `entry_hash = hashlib.sha256(canonical_bytes).hexdigest()`.

---

## 4. Конкурентность и транзакционная безопасность

- Перед чтением последней записи цепочки `AuditRepository.acquire_chain_lock()` выполняет `SELECT pg_advisory_xact_lock(:key)` с детерминированным signed 64-bit ключом из SHA-256(`"ada:audit:chain:" + chain_scope_key`).
- Уникальное ограничение `uq_audit_events_scope_position` страхует от дублирования позиций даже при гипотетической коллизии 64-битного ключа.
- Репозиторий и `AuditService` **никогда не делают `commit()` или `rollback()` самостоятельно**.
- **Порядок блокировок в `AuthService.refresh()`:** `family_id` lookup → `refresh_token_families FOR UPDATE` → `refresh_tokens FOR UPDATE` → `pg_advisory_xact_lock('global')`. Обратной зависимости нет (deadlock исключён).
- Сбой записи обязательного аудита в `register`/`login`/`refresh`/`logout` откатывает бизнес-транзакцию и возвращает `500 AUDIT_WRITE_FAILED` без утечки SQL/секретов.

---

## 5. Защита append-only, привилегии PostgreSQL и ограничения

1. **Триггеры PostgreSQL:** `trg_audit_events_no_update_delete` (`BEFORE UPDATE OR DELETE`) и `trg_audit_events_no_truncate` (`BEFORE TRUNCATE`) вызывают `public.prevent_audit_events_mutation()` с `ERRCODE = 'restrict_violation'`.
   - **Ограничение:** триггеры — дополнительный рубеж; суперпользователь или владелец таблицы может их отключить или удалить.
2. **Ограниченная роль `ada_audit_writer`:** [02_create_audit_writer_role.sql](../infra/postgres/02_create_audit_writer_role.sql) (ручной DBA-скрипт без паролей):
   - Разрешено: `USAGE` на `public`, `SELECT` и `INSERT` на `public.audit_events`.
   - Запрещено: `UPDATE`, `DELETE`, `TRUNCATE`, владение таблицей, `SUPERUSER`.
3. **Модель наследования runtime-роли (`TASK 1.10.1`, PostgreSQL 16+ / 18):**
   - Runtime-роль приложения (`ada_api_runtime`) остаётся **`NOINHERIT`**, `NOSUPERUSER`, `NOCREATEDB`, `NOCREATEROLE` — это защищает от случайного наследования привилегий любых будущих ролей.
   - Членство выдаётся явно с параметрами:
     ```sql
     GRANT ada_audit_writer TO ada_api_runtime
         WITH INHERIT TRUE, SET FALSE;
     ```
   - `INHERIT TRUE` позволяет обычным запросам API выполнять `SELECT` и `INSERT` на `public.audit_events` без вызова `SET ROLE`.
   - `SET FALSE` явно запрещает переключение в роль `ada_audit_writer` через `SET ROLE ada_audit_writer`.
   - Запрещены `UPDATE`, `DELETE`, `TRUNCATE` и `SET ROLE ada_audit_writer`.
4. **Production vs Dev:**
   - В production API обязан подключаться под **non-owner, non-superuser** login-ролью с `GRANT ada_audit_writer TO ... WITH INHERIT TRUE, SET FALSE`. Роль миграций должна быть отдельной.
   - В локальной разработке / CI с ролью владельца БД настоящая изоляция привилегий не обеспечивается; модель прав проверяется интеграционным тестом `test_runtime_role_inherits_audit_privileges_and_denies_set_role` через отдельное non-owner login-подключение.
5. **Приватность и валидация JSON (`TASK 1.10.1`):**
   - В `audit_events` запрещены сырые email, пароли, хеши паролей, JWT, refresh-токены, CSRF, cookies, API/signing keys, IP-адреса, тела запросов, сырые датасеты и полные результаты SQL (валидация ключей и шаблонов значений + запрет вложенных объектов + лимит 4096 байт).
   - Неконечные значения с плавающей точкой (`NaN`, `Infinity`, `-Infinity`) явно отклоняются как в `AuditEventInput` (`allow_inf_nan=False` + проверка `math.isfinite()`), так и защитно в каноническом JSON-сериализаторе (`allow_nan=False`). Допустимые значения: `str`, `int`, конечный `float`, `bool`, `None`.
   - Регрессионные тесты: `test_audit_input_and_canonical_json_reject_non_finite_floats`, `test_audit_event_input_accepts_valid_scalar_metadata` и `test_runtime_role_inherits_audit_privileges_and_denies_set_role`.

---

## 6. Отложенная функциональность (Phase 4)

- Audit Center UI, поиск/фильтрация (`FR-084`), экспорт CSV/JSON и retention policy (`FR-085`), публичный endpoint проверки целостности цепочки (`FR-093`), PostgreSQL RLS (`OD-014`).
