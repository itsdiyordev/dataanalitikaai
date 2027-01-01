# Диаграмма 2 — C4 Container Architecture

> **Назначение:** показывает основные контейнеры / runtime-процессы платформы и протоколы взаимодействия между ними.
> **Связанные документы:** [16_SYSTEM_ARCHITECTURE.md](../../16_SYSTEM_ARCHITECTURE.md), [22_API_AND_INTERNAL_CONTRACTS.md](../../22_API_AND_INTERNAL_CONTRACTS.md), [23_DEPLOYMENT_ARCHITECTURE.md](../../23_DEPLOYMENT_ARCHITECTURE.md).

```mermaid
flowchart LR
    Browser["Browser<br/>(Next.js / React / TypeScript<br/>Apache ECharts, i18n EN/RU)"]
    API["FastAPI Backend<br/>(Modular Monolith API Process,<br/>Python 3.12+, /api/v1)"]
    PG["PostgreSQL<br/>(Метаданные, auth, jobs, outbox,<br/>evidence, audit, LLM usage)"]
    Redis["Redis<br/>(Taskiq broker, rate limits,<br/>transient SSE pub/sub)"]
    Outbox["Outbox Dispatcher<br/>(Relay process:<br/>outbox_events -> Redis)"]
    TaskiqW["Taskiq Workers<br/>(Upload parsing, Parquet, profiling,<br/>data quality, AI orchestration, cleanup)"]
    AnalyticsW["Analytics Worker<br/>(Isolated non-root runtime,<br/>DuckDB lockdown, read-only mount,<br/>SEC-028, no unrestricted net)"]
    Storage["Local Storage Backend<br/>(StorageBackend adapter:<br/>staging, raw, Parquet, artifacts;<br/>ADR-005)"]
    LLM["External LLM Provider(s)<br/>(Phase 3 / M2, OD-005 OPEN)"]

    Browser -->|"HTTPS REST /api/v1<br/>+ SSE job/analysis events"| API
    API -->|"SQL (OLTP, транзакции,<br/>запись jobs + outbox_events)"| PG
    API -->|"Rate limit / SSE subscribe"| Redis
    API -->|"Stream read/write (staging,<br/>authorized artifact download)"| Storage

    Outbox -->|"Poll / claim unpublished<br/>outbox_events"| PG
    Outbox -->|"Publish Taskiq message<br/>(idempotency key)"| Redis

    Redis -->|"Deliver jobs"| TaskiqW
    TaskiqW -->|"Update job/step/evidence/<br/>audit state"| PG
    TaskiqW -->|"Atomic write temp -> final<br/>+ SHA-256"| Storage
    TaskiqW -->|"Publish SSE progress"| Redis
    TaskiqW -->|"Internal execution request<br/>(validated SQL + artifact refs)"| AnalyticsW
    TaskiqW -->|"HTTPS structured outputs<br/>(через LLM Gateway)"| LLM

    AnalyticsW -->|"Read-only approved Parquet<br/>(restricted mount)"| Storage
```

## Пояснения по границам
- **API Process** никогда не выполняет тяжелый парсинг файлов, профилирование или LLM-вызовы синхронно.
- **Analytics Worker** не имеет доступа к PostgreSQL, секретам LLM и неограниченной внешней сети (`SEC-028`).
- **Outbox Dispatcher** гарантирует доставку задач из PostgreSQL в Redis даже при временном падении Redis (`ADR-003`).
