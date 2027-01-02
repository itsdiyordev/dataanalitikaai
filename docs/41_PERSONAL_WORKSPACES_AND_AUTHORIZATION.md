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

## 2. Схема БД и миграции `0004_workspaces_and_memberships` → `0005_enforce_workspace_owner_fk`

- **Цепочка Alembic:** `0001_create_outbox_events` → `0002_create_identity_auth_tables` → `0003_add_refresh_token_families` → `0004_workspaces_and_memberships` → **`0005_enforce_workspace_owner_fk`**.
- **Миграции `0001`–`0004` не изменялись.**
- **`workspaces`:** `id` (UUID PK), `name` (non-empty), `workspace_type` (`CHECK = 'personal'`), `owner_user_id` (FK `users.id ON DELETE CASCADE`), `status` (`active`/`disabled`), `created_at`, `updated_at`, `UNIQUE(id, owner_user_id)` (`uq_workspaces_id_owner`), частичный индекс **`uq_workspaces_personal_owner`** (не более 1 персонального workspace на пользователя).
- **`workspace_memberships`:** `id` (UUID PK), `workspace_id`, `user_id`, `role` (`CHECK = 'owner'`), `status` (`active`/`inactive`), `created_at`, `updated_at`, `UNIQUE(workspace_id, user_id)`, частичный индекс **`uq_workspace_memberships_active_owner`** (не более 1 активного `owner` на workspace), индекс `ix_workspace_memberships_user_status`.
- **Составной внешний ключ владения (`TASK 1.9.1`, миграция `0005_enforce_workspace_owner_fk`):**
  - `fk_workspace_memberships_workspace_owner`:
    `FOREIGN KEY (workspace_id, user_id) REFERENCES workspaces(id, owner_user_id) ON DELETE CASCADE`.
  - **Инвариант на уровне БД:** для каждой записи `workspace_memberships` гарантируется `workspace_id = workspaces.id AND user_id = workspaces.owner_user_id`, включая случай, когда активная запись владельца переведена в `inactive` (другой пользователь не может получить `owner`-членство даже при отсутствии активного владельца).
  - **Замена дублирующих FK:** прежние одиночные FK `fk_workspace_memberships_workspace_id_workspaces` и `fk_workspace_memberships_user_id_users` заменены составным FK без дублирования каскадных ограничений; удаление `workspaces` каскадно удаляет `workspace_memberships`, а удаление `users` каскадно удаляет `workspaces` и транзитивно `workspace_memberships`.
  - **Безопасный upgrade / downgrade:** перед созданием ограничения `0005` проверяет отсутствие несогласованных исторических строк (без молчаливого переписывания/удаления) и явно завершается ошибкой `integrity_constraint_violation` при обнаружении нарушений. При `downgrade()` восстанавливаются два одиночных FK ревизии `0004` и удаляется `fk_workspace_memberships_workspace_owner`.
- **Backfill существующих пользователей (`0004`):** транзакционно создает один `personal` workspace (`Personal Workspace` / `Персональное пространство` по `users.locale`) и одно активное членство `owner` для каждого существующего пользователя без затрагивания паролей, refresh-токенов или `outbox_events`.
- **Обратимость:** `downgrade()` из `0005` возвращает ограничения `0004`; `downgrade()` из `0004` удаляет `workspace_memberships` и `workspaces`, не изменяя `users`, `refresh_token_families`, `refresh_tokens` или `outbox_events`.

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

- **Двойная защита (БД + приложение):**
  - **PostgreSQL (`TASK 1.9.1`):** составной FK `fk_workspace_memberships_workspace_owner` гарантирует, что членство в `personal` workspace может принадлежать только его фактическому `owner_user_id`.
  - **Приложение (`WorkspaceService`):** `authorize_workspace_access(session, user_id, workspace_id)` и `resolve_personal_context(session, user_id)` сохраняют явные fail-closed проверки `workspace.owner_user_id == user_id`, активности workspace, активности членства и допустимой роли. Ограничение БД дополняет проверки авторизации и не заменяет их.
- **Fail-closed при сбоях инварианта:** отсутствие workspace, несколько personal workspace, `status='disabled'`, отсутствующее/неактивное членство или неподдерживаемая роль → `403 WORKSPACE_ACCESS_DENIED`. Автоматического создания workspace при обычных запросах **нет**.
- **PostgreSQL RLS (`OD-014`):** **НЕ реализован** (остается `OPEN`). Изоляция обеспечивается на уровне приложения и целостностью схемы БД и проверяется интеграционными тестами.
- **Роль `owner`:** единственная реализованная роль в TASK 1.9 / 1.9.1; многопользовательский RBAC (`FR-087`) и приглашения отложены до Phase 4.
