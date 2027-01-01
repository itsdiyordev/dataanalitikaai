# Диаграмма 6 — Transactional Outbox Sequence (Надежная диспетчеризация)

> **Назначение:** показывает решение проблемы «транзакция PostgreSQL закоммитилась, но публикация в Redis упала» без потери задач и без дублирующей обработки (`ADR-003`, `FR-092`).
> **Связанные документы:** [17_BACKEND_COMPONENT_DESIGN.md](../../17_BACKEND_COMPONENT_DESIGN.md), [19_DATABASE_AND_DATA_ARCHITECTURE.md](../../19_DATABASE_AND_DATA_ARCHITECTURE.md), [ADR-003](../adr/ADR-003-task-queue.md).

```mermaid
sequenceDiagram
    autonumber
    participant API as "FastAPI API"
    participant PG as "PostgreSQL"
    participant Disp as "Outbox Dispatcher"
    participant Redis as "Redis (Taskiq Broker)"
    participant Worker as "Taskiq Worker"
    participant Rec as "Reconciliation Job"

    API->>PG: BEGIN TX
    API->>PG: INSERT analysis_jobs (status=pending_dispatch, idempotency_key)
    API->>PG: INSERT outbox_events (status=pending, payload, next_attempt_at)
    API->>PG: COMMIT TX
    API-->>API: API возвращает 202 (status=pending_dispatch), НЕ обещает Redis ack

    loop Polling / Relay cycle
        Disp->>PG: SELECT ... FOR UPDATE SKIP LOCKED (status=pending, due)
        Disp->>Redis: Publish task message (job_id, idempotency_key)
        alt Redis доступен
            Redis-->>Disp: ACK
            Disp->>PG: UPDATE outbox_events SET status=published, published_at=now()
            Disp->>PG: UPDATE analysis_jobs SET status=queued
        else Redis недоступен / таймаут
            Disp->>PG: UPDATE outbox_events SET attempts+=1, next_attempt_at=backoff, last_error=...
            Note over Disp,PG: Задача НЕ потеряна! Будет отправлена после восстановления Redis
        end
    end

    Redis->>Worker: Deliver task (at-least-once)
    Worker->>PG: Atomic claim job (check status + idempotency_key)
    alt Уже выполняется или завершена (дубль доставки)
        Worker-->>Redis: ACK (skip duplicate side effects)
    else Новая задача
        Worker->>PG: UPDATE analysis_jobs SET status=running
        Worker->>Worker: Execute with timeout & retries
        alt Успех
            Worker->>PG: UPDATE analysis_jobs SET status=succeeded
        else Исчерпаны retries / фатальная ошибка
            Worker->>PG: INSERT failed_jobs (DLQ record, trace_id, safe error)
            Worker->>PG: UPDATE analysis_jobs SET status=failed
        end
    end

    Rec->>PG: Периодический поиск зависших jobs (pending_dispatch/running > TTL)
    Rec->>PG: Re-enqueue outbox или перевод в failed/dead_letter + alert
```

## Гарантии надежности
- Семантика доставки: **at-least-once** (outbox → Redis) + **idempotent consumer** (атомарный claim в PostgreSQL) = **effectively-once** побочные эффекты.
- При падении Redis API честно возвращает `pending_dispatch`, а dispatcher автоматически досылает задачу после восстановления брокера.
