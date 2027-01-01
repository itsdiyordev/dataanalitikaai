# Архитектура развертывания (Deployment Architecture)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `23_DEPLOYMENT_ARCHITECTURE.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Диаграмма** | [08_deployment_architecture.md](./architecture/diagrams/08_deployment_architecture.md) |
| **Примечание** | Dockerfile и Docker Compose на этапе Task 1.1 **не создаются** |

---

## 1. Размещение компонентов (Dev / Initial Single-Host MVP)

| Компонент | Где исполняется | Сетевой сегмент | Примечание / Изоляция |
|---|---|---|---|
| **Next.js App (Browser JS)** | Браузер пользователя | Public client | Рендерит UI и Apache ECharts; не хранит секреты |
| **Reverse Proxy (TLS edge)** | Контейнер (staging/prod) | `edge_net` ↔ internet | Terminates TLS, security headers, SSE proxy (no buffering), rate limit |
| **frontend** | Контейнер Next.js | `edge_net` | SSR/App Router, `non-root` |
| **api** | Контейнер FastAPI | `edge_net` + `internal_net` | `non-root`; доступ к PG, Redis, `app_storage` (`rw`) |
| **postgres** | Контейнер PostgreSQL | `internal_net` only | Named volume для данных БД; недоступен извне; регулярный backup к Phase 4 (`NFR-017`) |
| **redis** | Контейнер Redis | `internal_net` only | Недоступен извне; пароль/ACL в prod; JSON-only |
| **outbox-dispatcher** | Контейнер Python relay | `internal_net` only | `non-root`; доступ только к PG и Redis |
| **taskiq-worker** | Контейнер Python worker | `internal_net` + controlled egress к LLM API | `non-root`; доступ к PG, Redis, `app_storage` (`rw`), внутреннему каналу к `analytics-worker` |
| **analytics-worker** | Отдельный контейнер `non-root` | **`isolated_net` (без egress в интернет!)** | `read-only` rootfs, `read-only` mount `app_storage` (только одобренные артефакты), лимиты CPU/RAM/PIDs, DuckDB lockdown (`SEC-028`) |
| **app_storage** | Docker named volume (`Local StorageBackend`) | Host mount | `rw` для `api`/`taskiq-worker`, `ro` для `analytics-worker`; никаких прямых статических ссылок |

---

## 2. Ключевые операционные параметры (целевые ориентиры для Phase 1+)

- **Health & Readiness:** `/health` (liveness) и `/ready` (проверка подключения к PG/Redis/storage) на API и worker-сервисах (`NFR-030`).
- **Логирование:** структурированный JSON в stdout с `trace_id`, `workspace_id`, `module`, `latency_ms`, `status`; без секретов и сырых строк таблиц (`SEC-020`).
- **Конфигурация и секреты:** только через переменные окружения / secret manager (в dev — локальный `.env`, **не** коммитится в git, `SEC-018`).
- **Graceful shutdown:** обработка `SIGTERM` во всех worker-ах и `outbox-dispatcher` с `stop_grace_period`.
- **Backup/DR (к Phase 4):** ежедневный `pg_dump` + бэкап `app_storage` (либо S3 versioning при переходе в облако); целевые ориентиры `RPO ≤ 24 h`, `RTO ≤ 4 h` с обязательным тестом восстановления (`NFR-017`).

---

## 3. Совместимость с будущим Production (Multi-Host / Cloud)

| Переход | Что меняется | Что НЕ меняется |
|---|---|---|
| **Local FS → S3-compatible object storage** | Новая реализация `StorageBackend` + env-конфиг (`ADR-005`) | Вся доменная логика, PostgreSQL-ключи, frontend |
| **Single-host → Horizontal Scaling** | Несколько реплик `api`, `taskiq-worker`, `analytics-worker` (за S3) | Контракты API, outbox, идемпотентность |
| **Внешние БД (Phase 5)** | Отдельный egress allowlist только к одобренным хостам через `SSRF Guard` | `analytics-worker` и `LLM Gateway` остаются изолированы |
| **Python Sandbox (Phase 4, `OD-006`)** | Отдельный microVM/gVisor/managed sandbox сервис | Контракт `AnalyticsExecutor` / API |
| **MLflow & ML Workers (Phase 6)** | Отдельная очередь Taskiq (`ml_queue`) + сервис MLflow с изоляцией артефактов | Ядро аналитики и метаданных |

---

## 4. Что НЕ строится на этапе Phase 1–3
- Kubernetes / Helm / Service Mesh.
- Multi-region active-active кластеры.
- Отдельные базы данных на каждый сервис.
- Self-hosted MinIO community как обязательная зависимость (`ADR-005`).
