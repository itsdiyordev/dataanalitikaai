# GitHub Actions Workflow Validation & Security Hardening (TASK 1.7.5.1)

> **Статус:** Выполнен аудит и точечное усиление [.github/workflows/ci.yml](../.github/workflows/ci.yml) и изоляции CI Compose ([infra/docker/compose.ci.yml](../infra/docker/compose.ci.yml)).
> **Важное уточнение:** Локальный репозиторий содержит **0 коммитов** и **0 remotes**. Реальный запуск на GitHub-hosted `ubuntu-24.04` **не выполнялся**.

---

## 1. Выявленные дефекты и внесенные исправления

| № | Категория | Проблема | Исправление |
|---|---|---|---|
| 1 | **Compose Cleanup Safety (Высокий риск для локального запуска)** | `infra/docker/compose.dev.yml` жестко задает `name:`, `container_name:`, `networks.ada_dev_internal.name`, `volumes.ada_postgres_dev_data.name` и `volumes.ada_redis_dev_data.name`. Передача `-p ada-ci-...` **не** изолирует их — `down -v --remove-orphans` при локальном запуске/прогоне через `act` удалил бы реальные dev-тома. | Создан одноразовый [infra/docker/compose.ci.yml](../infra/docker/compose.ci.yml) без фиксированных `name:` / `container_name:`. `compose.dev.yml` оставлен **без изменений** и проверяется в `compose-validate` только read-only командой `config --quiet`. |
| 2 | **Shell (`actionlint` / `ShellCheck SC2337`)** | В `compose-validate` строка `docker compose ... exec -T redis ... \| grep -qx PONG` под `set -euo pipefail` подвержена гонке `SIGPIPE` (exit 141 при раннем выходе `grep -q`). | Заменено на захват вывода `REDIS_PING="$(...)"` и проверку `[ "${REDIS_PING}" = "PONG" ]`. |
| 3 | **Least Privilege (`actions/checkout`)** | По умолчанию `actions/checkout@v4` сохраняет `GITHUB_TOKEN` в `.git/config` (`persist-credentials: true`), хотя ни одна CI-джоба не обращается к Git remote. | Во все 5 шагов `actions/checkout` добавлено `persist-credentials: false`. |
| 4 | **Expression Injection Hygiene** | В `frontend` и `ci-required` выражения `${{ steps.*.outputs.* }}`, `${{ job.status }}` и `${{ needs.*.result }}` подставлялись прямо в `run:`. | Все 7 выражений перенесены в `env:` соответствующих шагов; в `run:` теперь **0** прямых `${{ ... }}` подстановок. |

---

## 2. Версии инструментов и верификация контрольных сумм

Инструменты загружены во временный scratch-каталог сессии (в репозиторий и runtime-зависимости **не** добавлялись) и проверены по SHA-256 **до** распаковки и запуска:

| Инструмент | Версия | Архив | Проверенный SHA-256 | Источник |
|---|---|---|---|---|
| `actionlint` | `v1.7.12` (Go `1.26.1`, `windows/amd64`) | `actionlint_1.7.12_windows_amd64.zip` | `6e7241b51e6817ea6a047693d8e6fed13b31819c9a0dd6c5a726e1592d22f6e9` | `actionlint_1.7.12_checksums.txt` |
| `ShellCheck` | `v0.12.0` | `shellcheck-v0.12.0.zip` | `42c9b96f4fe8a066c2895af28eb6ddfc95cc90ec17d0b7ddb8ced40237418507` | GitHub Releases API `digest` |

---

## 3. Результаты `actionlint` и `ShellCheck`

### До исправлений
- `actionlint.exe -verbose -shellcheck shellcheck.exe .github/workflows/ci.yml` → `EXIT=1`, **1 ошибка**:
  - `.github/workflows/ci.yml:73:9`: `SC2337:warning:30:74: In pipefail mode, the exit code of grep -q/-m/-L is subject to a race.`

### После исправлений
- `actionlint.exe -verbose -shellcheck shellcheck.exe .github/workflows/ci.yml` → **`EXIT=0`**, `Found 0 parse errors`, `Found total 0 errors`.
  - Ограничение: `Rule "pyflakes" was disabled: exec: "pyflakes": executable file not found in %PATH%`.
- Отдельный прогон `shellcheck.exe --shell=bash` по **38 извлеченным `run:` скриптам**:
  - `--severity=warning` → **`EXIT=0`** (0 ошибок, 0 предупреждений).
  - `--severity=info` → `EXIT=1`: 5 ожидаемых информационных сообщений `SC1091 (info)` на строках `source "${RUNNER_TEMP}/<job>.env"` (файлы создаются в рантайме CI; не подавлялись).

---

## 4. Парсинг YAML (1.1 vs 1.2)

- Стандартный `yaml.safe_load` в PyYAML использует правила **YAML 1.1**, где неподчеркнутый ключ `on:` преобразуется в булево значение `True`.
- В обновленном валидаторе `validate_ci.py` используется `Yaml12CoreBoolSafeLoader` (с `copy.deepcopy(yaml.SafeLoader.yaml_implicit_resolvers)`), реализующий правила bool по **YAML 1.2 Core Schema** (`true`/`false` только):
  - `YAML_1_1_ON_COERCED_TO_BOOL: True`
  - `YAML_1_2_ON_KEPT_AS_STRING: True`
- Ограничение: сам по себе YAML-парсер **не** проверяет семантику GitHub Actions — для этого используются `actionlint` и `ShellCheck`.

---

## 5. Результаты Security Audit

- **Action pinning (6/6 повторно подтверждены):**
  - 4 через GitHub Releases/Git Ref REST API (`checkout@v4.2.2`, `setup-uv@v7.2.1`, `setup-node@v4.4.0`, `pnpm/action-setup@v4.1.0` — peeled commit SHA `a7487c7e89a18df4991f7f222e4898a00d66ddda`);
  - 2 через `git ls-remote` (`actions/cache@v4.2.3`, `actions/upload-artifact@v4.6.2`) — REST API вернул HTTP 403 rate limit после 4 анонимных запросов.
  - Всего в workflow: **6 уникальных / 15 `uses:`**.
- **`permissions`:** `contents: read` на уровне workflow; все 5 `checkout` имеют `persist-credentials: false`.
- **Триггеры:** `pull_request`, `push` (`main`), `workflow_dispatch`; `pull_request_target` **отсутствует**.
- **Секреты:** 0 ссылок на `secrets.*`; пароли генерируются через `openssl rand -hex 24`, маскируются `::add-mask::`, сохраняются под `umask 077` в `$RUNNER_TEMP/*.env` и удаляются в `if: always()`.
- **Инъекции в shell:** 0 прямых `${{ ... }}` в `run:` блоках.
- **Артефакты:** только санитизированные JUnit XML (и Playwright report при `failure()`), `retention-days: 7`; `continue-on-error: true` используется **только** на `actions/upload-artifact`.
- **Gate (`ci-required`):** `if: always()`, проверяет `!= "success"` через `env:` для всех 5 обязательных job — любой статус `failure`, `cancelled`, `skipped` или пустой результат приводит к `exit 1`.
- **Скан секретов и пробелов:** regex-проверка `.github/workflows/ci.yml` и `infra/docker/compose.ci.yml` на токены/приватные ключи/хардкод паролей, LF, отсутствие trailing whitespace и ведущих табов — **PASS**.

---

## 6. Анализ безопасности очистки Docker Compose

Сравнение `docker compose -p ada-ci-probe --env-file .env.example -f <file> config --format json`:

| Поле | `infra/docker/compose.dev.yml` | `infra/docker/compose.ci.yml` |
|---|---|---|
| `name` | `ada-ci-probe` (переопределяется) | `ada-ci-probe` |
| `networks` | `ada_dev_internal` (**фиксировано!**) | `ada-ci-probe_ci_internal` |
| `volumes` | `ada_postgres_dev_data`, `ada_redis_dev_data` (**фиксированы!**) | `ada-ci-probe_postgres_ci_data`, `ada-ci-probe_redis_ci_data` |
| `container_name` | `ada-dev-postgres`, `ada-dev-redis` (**фиксированы!**) | `None` (генерируется Docker по `-p`) |

**Ограничение для параллельного `act` / локальных запусков:** порты на хосте по умолчанию (`5432`, `6379`) могут конфликтовать, если запускать несколько CI-джоб одновременно на одном Docker-хосте без переопределения `POSTGRES_PORT` / `REDIS_PORT`. На GitHub-hosted runners каждая job работает в отдельной VM.

---

## 7. Сводка локальных команд и exit codes

| Команда | Exit Code | Итог |
|---|---|---|
| `actionlint.exe -verbose -shellcheck shellcheck.exe .github/workflows/ci.yml` | `0` | 0 ошибок (после фикса `SC2337`) |
| `shellcheck.exe --shell=bash --severity=warning` (38 скриптов) | `0` | 0 ошибок, 0 предупреждений |
| `shellcheck.exe --shell=bash --severity=info` (38 скриптов) | `1` | 5 ожидаемых `SC1091 (info)` на runtime `source` |
| `python validate_ci.py` (YAML 1.2, security, AST, secrets, whitespace, contracts, `analytics_worker`) | `0` | `STATIC_AUDIT_V2_PASS` |
| `docker compose --env-file .env.example -f infra/docker/compose.dev.yml config --quiet` | `0` | OK |
| `docker compose -p ada-ci-probe --env-file .env.example -f infra/docker/compose.ci.yml config --quiet` | `0` | OK |
| `git.exe ls-remote` (`actions/cache@v4.2.3`, `actions/upload-artifact@v4.6.2`) | `0` | SHA совпали |
| `git.exe diff --check` | `0` | Чисто (0 коммитов, все файлы untracked) |
| `pyflakes` (внутри `actionlint`) | **NOT EXECUTED** | Не установлен в среде |
| GitHub-hosted `ubuntu-24.04` запуск | **NOT EXECUTED** | Нет коммитов и нет `remote` |

---

## 8. Процедура первого запуска на GitHub-hosted Linux

1. Создать первый коммит и настроить GitHub `remote` (`origin`) — в TASK 1.7.5.1 это **не** выполнялось.
2. Выполнить `git push -u origin main`, открыть PR или запустить **Actions → CI → Run workflow**.
3. Проверить в `$GITHUB_STEP_SUMMARY` фактические счетчики тестов, отсутствие `skipped` и зеленый статус `CI Required Checks`.
4. Настроить защиту ветки `main` с обязательным status check **`CI Required Checks`**.
