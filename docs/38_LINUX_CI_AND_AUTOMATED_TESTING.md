# Linux CI Foundation & Automated Integration Testing (TASK 1.7.5)

> **Статус:** Реализована конфигурация GitHub Actions Linux CI (`.github/workflows/ci.yml`).
> **Область:** Только автоматическая валидация и интеграционное тестирование на `ubuntu-24.04`. Production deployment, CD, Terraform, Kubernetes и новые бизнес-функции **НЕ** реализованы.
> **Важное уточнение:** Локальный репозиторий сейчас не имеет коммитов и настроенных `remote`, поэтому реальный запуск workflow на GitHub-hosted runner **еще не выполнялся** (подтверждены YAML-синтаксис, Compose-конфигурация и SHA actions).

---

## 1. Назначение и архитектура workflow

Файл [.github/workflows/ci.yml](../.github/workflows/ci.yml) обеспечивает воспроизводимую проверку всех реализованных компонентов платформы на чистых виртуальных машинах **GitHub-hosted `ubuntu-24.04`**:

```mermaid
flowchart LR
    TRIG["pull_request / push(main) / workflow_dispatch"] --> C["compose-validate"]
    TRIG --> A["api"]
    TRIG --> W["taskiq-worker"]
    TRIG --> D["outbox-dispatcher (+ full E2E)"]
    TRIG --> F["frontend"]
    C --> G["ci-required (CI Required Checks)"]
    A --> G
    W --> G
    D --> G
    F --> G
```

| Job ID | Display Name | Тайм-аут | Что проверяет |
|---|---|---|---|
| `compose-validate` | `Compose & Boundaries` | 10 мин | `docker compose config --quiet` с `.env.example`, валидность JSON-схемы `packages/contracts`, пустые `dependencies` у `workers/analytics_worker`, эфемерный старт/healthcheck/`down -v` для `PG 18.7` + `Redis 8.12.2` |
| `api` | `API (FastAPI + PG + Redis + Storage)` | 15 мин | `uv lock --check`, `uv sync --frozen --all-groups`, `ruff check`, `ruff format --check`, `mypy src`, `alembic upgrade head`/`current`, `pytest -v -rs -W default` с реальными PG 18.7, Redis 8.12.2 и POSIX-проверками хранилища |
| `taskiq-worker` | `Taskiq Worker (Redis + Linux SIGTERM)` | 15 мин | Изолированный `.venv`, `uv lock --check`, `ruff`, `mypy src`, **только Redis** (без PostgreSQL), `pytest -v -rs -W default` (Redis Streams, `XAUTOCLAIM`, PEL-пагинация, нативный Linux `SIGTERM`) |
| `outbox-dispatcher` | `Outbox Dispatcher & Full E2E (Linux SIGTERM)` | 20 мин | Три раздельных `.venv` (`outbox_dispatcher`, `taskiq_worker --no-dev`, `api --no-dev` только для Alembic), `ruff`, `mypy src`, `alembic upgrade head`, `pytest -v -rs -W default` (concurrency, ограниченная роль `ada_outbox_dispatcher`, классификация исходов Redis, сквозной E2E `PG → Dispatcher → Redis → Taskiq Worker`, failure injection, нативный Linux `SIGTERM`) |
| `frontend` | `Frontend (Next.js + Vitest + Playwright)` | 15 мин | `Node.js 26`, `pnpm` из `packageManager` (`12.31.0`), `pnpm install --frozen-lockfile`, кэш Playwright Chromium, `lint`, `typecheck`, `test` (Vitest), `build`, `test:e2e` (Playwright) |
| `ci-required` | `CI Required Checks` | 5 мин | Единый обязательный gate: завершается с кодом `1`, если любой из 5 upstream jobs не в статусе `success` |

---

## 2. Триггеры и безопасность

- **Триггеры:** `pull_request`, `push` в ветку `main`, ручной `workflow_dispatch`.
- **`pull_request_target`:** **не используется**.
- **`permissions`:** минимальные на уровне workflow — `contents: read`.
- **`concurrency`:** `ci-${{ github.workflow }}-${{ github.ref }}` с `cancel-in-progress: true`.
- **Секреты:** в workflow нет ни одной ссылки на `secrets.*`; форки не получают никаких привилегий или токенов записи.
- **Эфемерные учетные данные:** в каждой job, запускающей Compose, пароли генерируются через `openssl rand -hex 24`, маскируются через `::add-mask::`, пишутся в `$RUNNER_TEMP/<job>.env` под `umask 077` и удаляются в шаге `if: always()`.
- **Изоляция переменных окружения:** `DATABASE_URL` передается **только** шагу `alembic upgrade head`. Шагу `pytest` передаются только `TEST_DATABASE_URL` / `TEST_REDIS_URL` (для `taskiq-worker` — **только** `TEST_REDIS_URL`, без PostgreSQL). Это предотвращает утечку настроек в unit-тесты.
- **Никакого `continue-on-error: true` на обязательных проверках:** разрешен только на шагах загрузки отчетов (`actions/upload-artifact`), чтобы сбой загрузки не маскировал реальный результат тестов.

---

## 3. Закрепленные версии GitHub Actions (Full Commit SHAs)

Все SHA получены напрямую через `git ls-remote`:

| Action | Тег | Commit SHA | Примечание |
|---|---|---|---|
| `actions/checkout` | `v4.2.2` | `11bd71901bbe5b1630ceea73d27597364c9af683` | Легковесный тег |
| `astral-sh/setup-uv` | `v7.2.1` | `803947b9bd8e9f986429fa0c5a41c367cd732b41` | `version: "0.14.0"` |
| `actions/setup-node` | `v4.4.0` | `49933ea5288caeca8642d1e84afbd3f7d6820020` | `node-version: "26"`, `cache: "pnpm"` |
| `pnpm/action-setup` | `v4.1.0` | `a7487c7e89a18df4991f7f222e4898a00d66ddda` | Peeled commit SHA (`^{}`) аннотированного тега; читает `packageManager` из `package.json` |
| `actions/cache` | `v4.2.3` | `5a3ec84eff668545956fd18022155c47e93e2684` | Кэш `~/.cache/ms-playwright` |
| `actions/upload-artifact` | `v4.6.2` | `ea165f8d65b6e75b540449e92b4886f43607fa02` | `retention-days: 7` |

При обновлении actions используйте свежий `git ls-remote --tags` и обновляйте SHA вместе с комментарием тега.

---

## 4. Изоляция сред и lockfile-политика

- **Python (`uv 0.14.0`, Python `3.12`):** каждый сервис (`apps/api`, `workers/taskiq_worker`, `workers/outbox_dispatcher`) проверяется командой `uv lock --check` и синхронизируется через `uv sync --frozen` в собственный `.venv`.
- **`outbox-dispatcher` job:** даже при запуске сквозного E2E-теста все три среды остаются физически раздельными (`workers/outbox_dispatcher/.venv`, `workers/taskiq_worker/.venv`, `apps/api/.venv` только для запуска `alembic upgrade head`).
- **`workers/analytics_worker/`:** `compose-validate` явно проверяет, что `project.dependencies` остается пустым (`[]`) — граница `SEC-028` / `ADR-007` сохранена.
- **Frontend (`pnpm`):** используется `pnpm install --frozen-lockfile`; версия `pnpm@12.31.0` берется из корневого [package.json](../package.json).

---

## 5. Docker Compose и известное ограничение

CI использует выделенный одноразовый [infra/docker/compose.ci.yml](../infra/docker/compose.ci.yml) (`postgres:18.7-alpine`, `redis:8.12.2-alpine`, без фиксированных `name:`/`container_name:`), поэтому `down -v --remove-orphans` **не** может затронуть dev-тома `ada_postgres_dev_data` / `ada_redis_dev_data`. Файл [infra/docker/compose.dev.yml](../infra/docker/compose.dev.yml) в `compose-validate` проверяется только read-only командой `config --quiet`. Каждая job:
1. использует свой `-p "ada-ci-${GITHUB_RUN_ID}-<job>"` и временный env-файл;
2. ждет готовности через `up -d --wait`;
3. в `if: always()` выполняет `down -v --remove-orphans` и удаляет env-файл.

**Известное ограничение:** при параллельном локальном запуске нескольких CI-джоб через `act` на одном Docker-хосте могут конфликтовать порты по умолчанию (`5432`/`6379`), если не переопределять `POSTGRES_PORT`/`REDIS_PORT`. На GitHub-hosted runners каждая job получает отдельную чистую VM. Детали аудита: [39_CI_WORKFLOW_SECURITY_AND_VALIDATION.md](./39_CI_WORKFLOW_SECURITY_AND_VALIDATION.md).

---

## 6. Что проверяется нативно на Linux (`ubuntu-24.04`)

| Проверка | Поведение на Windows (ранее) | Поведение на Linux в CI |
|---|---|---|
| `SIGTERM` для Taskiq Worker (`test_worker_e2e.py`, `test_delivery_semantics.py`) | Использовался `CTRL_BREAK_EVENT` / `taskkill` | Нативный `proc.send_signal(signal.SIGTERM)` |
| `SIGTERM` для Outbox Dispatcher (`test_outbox_e2e_redis.py`) | Использовался `CTRL_BREAK_EVENT` / `taskkill` | Нативный `proc.send_signal(signal.SIGTERM)` |
| Symlink escape (`test_security_rejects_invalid_keys_and_symlink_escapes`) | Fallback через `monkeypatch` без прав на symlink | Реальный OS `link_path.symlink_to(...)` |
| Блокировки временных файлов (`test_storage_hardening.py`) | `msvcrt.locking` | `fcntl.flock` |
| Сырьевой root-symlink / broken-symlink тесты | `monkeypatch` `_is_reparse_or_symlink` | Также остаются `monkeypatch` (тесты не менялись в TASK 1.7.5) |
| Psycopg 3 async event loop | Требуется `SelectorEventLoop` | Нативный Linux `epoll` |

---

## 7. Отчеты, кэширование и артефакты

- **Кэширование:**
  - `uv`: `enable-cache: true`, ключ по `uv.lock` соответствующего пакета (или `**/uv.lock` для `outbox-dispatcher`).
  - `pnpm`: встроенный кэш `actions/setup-node` (`cache: "pnpm"`).
  - Playwright: `actions/cache` для `~/.cache/ms-playwright` по ключу `playwright-${{ runner.os }}-${{ hashFiles('pnpm-lock.yaml') }}` (при cache hit всё равно выполняется `playwright install-deps chromium`).
- **Сводки (`$GITHUB_STEP_SUMMARY`):** компактные счетчики `tests / failures / errors / skipped / duration` из JUnit XML через stdlib `xml.etree.ElementTree`, без дампов окружения и логов.
- **Артефакты (retention: 7 дней):**
  - `api-junit-report` (`apps/api/test-results/api-junit.xml`)
  - `taskiq-worker-junit-report` (`workers/taskiq_worker/test-results/worker-junit.xml`)
  - `outbox-dispatcher-junit-report` (`workers/outbox_dispatcher/test-results/dispatcher-junit.xml`)
  - `frontend-playwright-failure-artifacts` (только при падении frontend job)
- Файлы `.env`, дампы БД/Redis, строки подключения и датасеты **никогда** не загружаются в артефакты.

---

## 8. Branch Protection (рекомендация для GitHub)

Настройки GitHub в рамках этой задачи **не** изменялись. После подключения удаленного репозитория рекомендуется настроить защиту ветки `main` с обязательным status check:

- **`CI Required Checks`** (агрегирует `compose-validate`, `api`, `taskiq-worker`, `outbox-dispatcher`, `frontend`).

При необходимости отдельных проверок можно также отметить display names всех пяти job из раздела 1.

---

## 9. Как запустить CI впервые

Поскольку локальный git сейчас не содержит коммитов и `remote`:

1. Создать коммит текущего состояния и подключить GitHub-репозиторий (`origin`).
2. Отправить ветку `main` (`git push -u origin main`) или открыть Pull Request.
3. При необходимости запустить вручную: вкладка **Actions → CI → Run workflow** (`workflow_dispatch`).
4. Убедиться, что в `$GITHUB_STEP_SUMMARY` отображаются нулевые `failures`, `errors` и `skipped` (ожидаемо для всех 3 Python-сьютов на Linux при доступных PG и Redis).
