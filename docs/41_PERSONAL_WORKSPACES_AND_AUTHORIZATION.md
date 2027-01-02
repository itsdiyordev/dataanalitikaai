# Personal Workspace, Membership & Authorization Context Foundation (TASK 1.9)

> **Статус:** Реализована минимальная инфраструктура персонального workspace, членства и контекста авторизации (`FR-086`, `MOD-29`, `modules/workspaces/`).
> **Вне области (Phase 4 / будущие задачи):** командные организации и приглашения (`FR-087`), квоты/биллинг (`FR-088`), полная матрица ролей RBAC (`admin`/`analyst`/`viewer`), Base Audit (`TASK 1.10`), DuckDB execution (`TASK 1.11`), PostgreSQL RLS (`OD-014` остается `OPEN`), UI управления workspace.

---

## 1. Архитектура и разделение AuthN / AuthZ

```text
Bearer JWT
  -> get_current_user() -> AuthenticatedUser  (modules/identity — ТОЛЬКО AuthN)
  -> get_current_workspace_context() -> WorkspaceContext  (modules/workspaces — AuthZ по БД)
```

- **`AuthenticatedUser` и JWT не содержат `workspace_id` или ролей.**
- **Заголовки переопределения (например, `X-Workspace-ID`) не поддерживаются и игнорируются.**
- **Отсутствие циклических зависимостей:** `modules/identity/` зависит только от узкого протокола `PersonalWorkspaceProvisioner` (`identity/ports.py`). Конкретный `WorkspaceProvisioningService` создается в `bootstrap/app.py`.

| Файл | Назначение |
|---|---|
| `modules/workspaces/models.py` | ORM `Workspace` (`workspaces`), `WorkspaceMembership` (`workspace_memberships`) |
| `modules/workspaces/context.py` | `WorkspaceRole` (`OWNER="owner"`), frozen `WorkspaceContext`, `require_workspace_role()` |
| `modules/workspaces/errors.py` | `WorkspaceAccessDeniedError` (`403`), `WorkspacePermissionDeniedError` (`403`), `WorkspaceProvisioningError` (`500`) |
| `modules/workspaces/repository.py` | `WorkspaceRepository` (методы никогда не коммитят caller-owned сессию) |
| `modules/workspaces/service.py` | `WorkspaceProvisioningService` + `WorkspaceService` (`resolve_personal_context`, `authorize_workspace_access`) |
| `modules/workspaces/dependencies.py` | `get_current_workspace_context()`, `require_workspace_owner()` |
| `modules/workspaces/schemas.py` | Pydantic DTO `WorkspaceResponse`, `WorkspaceEnvelope` |
| `modules/workspaces/router.py` | `GET /api/v1/workspaces/current` |

---

## 2. Схема БД и миграция `0004_workspaces_and_memberships`

- **Цепочка Alembic:** `0001_create_outbox_events` → `0002_create_identity_auth_tables` → `0003_add_refresh_token_families` → **`0004_workspaces_and_memberships`**.
- **Миграции `0001`–`0003` не изменялись.**
- **`workspaces`:** `id` (UUID PK), `name` (non-empty), `workspace_type` (`CHECK = 'personal'`), `owner_user_id` (FK `users.id ON DELETE CASCADE`), `status` (`active`/`disabled`), `created_at`, `updated_at`, `UNIQUE(id, owner_user_id)`, частичный индекс **`uq_workspaces_personal_owner`** (не более 1 персонального workspace на пользователя).
- **`workspace_memberships`:** `id` (UUID PK), `workspace_id` (FK `workspaces.id ON DELETE CASCADE`), `user_id` (FK `users.id ON DELETE CASCADE`), `role` (`CHECK = 'owner'`), `status` (`active`/`inactive`), `created_at`, `updated_at`, `UNIQUE(workspace_id, user_id)`, частичный индекс **`uq_workspace_memberships_active_owner`** (не более 1 активного `owner` на workspace).
- **Backfill существующих пользователей:** транзакционно создает один `personal` workspace (`Personal Workspace` / `Персональное пространство` по `users.locale`) и одно активное членство `owner` для каждого существующего пользователя без затрагивания паролей, refresh-токенов или `outbox_events`.
- **Обратимость:** `downgrade()` удаляет `workspace_memberships` и `workspaces`, не изменяя `users`, `refresh_token_families`, `refresh_tokens` или `outbox_events`.

---

## 3. Атомарная транзакция регистрации (`FR-086`)

`AuthService.register()` в **одной** транзакции PostgreSQL:
1. Создает `User` (`flush()`, проверка уникальности email в БД).
2. Вызывает `PersonalWorkspaceProvisioner.provision_personal_workspace()` (`Workspace` + `WorkspaceMembership(role='owner')`, `flush()`).
3. Выполняет **ровно один `await session.commit()`**.

При сбое провизионирования `await session.rollback()` откатывает нового пользователя — частичные состояния (`User` без workspace или workspace без `owner`-членства) невозможны. Дубликат email падает до провизионирования.

---

## 4. API Контракт

| Метод и путь | Описание | Ответы |
|---|---|---|
| `GET /api/v1/workspaces/current` | Возвращает персональный workspace текущего пользователя и эффективную роль (`owner`), с `meta.trace_id` и `meta.api_version="v1"` | `200`, `401`, `403` |

Ошибки `WORKSPACE_ACCESS_DENIED` не раскрывают существование чужих workspace.

---

## 5. Изоляция тенантов и ограничения

- **Обязательная проверка членства:** `WorkspaceService.authorize_workspace_access(session, user_id, workspace_id)` проверяет активное членство и совпадение `owner_user_id` для `personal`.
- **Fail-closed при сбоях инварианта:** отсутствие workspace, несколько personal workspace, `status='disabled'`, отсутствующее/неактивное членство или неподдерживаемая роль → `403 WORKSPACE_ACCESS_DENIED`. Автоматического создания workspace при обычных запросах **нет**.
- **PostgreSQL RLS (`OD-014`):** **НЕ реализован** (остается `OPEN`). Изоляция обеспечивается на уровне приложения и проверяется интеграционными тестами.
- **Роль `owner`:** единственная реализованная роль в TASK 1.9; многопользовательский RBAC (`FR-087`) и приглашения отложены до Phase 4.
