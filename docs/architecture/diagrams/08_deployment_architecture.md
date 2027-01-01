# Диаграмма 8 — Deployment Architecture (Dev / Single-Host MVP и рост в Production)

> **Назначение:** показывает предлагаемую топологию развертывания для разработки/initial single-host MVP (Docker Compose) и путь миграции к multi-host production без переписывания кода.
> **Связанные документы:** [23_DEPLOYMENT_ARCHITECTURE.md](../../23_DEPLOYMENT_ARCHITECTURE.md), [ADR-005](../adr/ADR-005-file-storage.md), [ADR-007](../adr/ADR-007-analytical-execution-security.md).

```mermaid
flowchart TB
    subgraph ClientSide["Клиент (Browser)"]
        FEClient["Next.js Hydrated App<br/>(Apache ECharts Canvas/SVG)"]
    end

    subgraph Host["Single-Host Dev / MVP (Docker Compose Topology)"]
        Proxy["Reverse Proxy (TLS edge in staging/prod)<br/>(Security headers, rate limit, SSE proxy)"]

        subgraph NetEdge["Docker Network: edge_net"]
            FE["frontend container<br/>(Next.js SSR/App Router)"]
            API["api container<br/>(FastAPI, non-root)"]
        end

        subgraph NetInt["Docker Network: internal_net (no direct internet)"]
            PG["postgres container<br/>(PostgreSQL + named volume)"]
            Redis["redis container<br/>(Redis + AOF/ephemeral)"]
            Disp["outbox-dispatcher container<br/>(Python relay, non-root)"]
            TW["taskiq-worker container<br/>(Python worker, non-root;<br/>egress только к LLM API)"]
            AW["analytics-worker container<br/>(non-root, internal_only net,<br/>read-only storage mount,<br/>CPU/RAM limits; SEC-028)"]
        end

        VolData["Named Volume: app_storage<br/>(Local StorageBackend:<br/>rw для api/taskiq-worker,<br/>ro для analytics-worker)"]
    end

    ExtLLM["External LLM Provider API<br/>(HTTPS egress только из taskiq-worker)"]

    FEClient -->|"HTTPS"| Proxy
    Proxy --> FE
    Proxy -->|"/api/v1"| API
    API --> PG
    API --> Redis
    API -->|"rw"| VolData
    Disp --> PG
    Disp --> Redis
    TW --> Redis
    TW --> PG
    TW -->|"rw"| VolData
    TW -->|"HTTPS"| ExtLLM
    TW -->|"Internal RPC/queue<br/>(validated SQL only)"| AW
    AW -.->|"ro (only approved vN)"| VolData
```

## Совместимость с будущим production
- Замена `app_storage` на **S3-compatible object storage** происходит исключительно переключением реализации `StorageBackend` (`ADR-005`), без изменения доменной логики.
- Сеть `internal_net` разделяет публичный периметр и внутренние хранилища/воркеры; `analytics-worker` не получает исходящего доступа в интернет.
- При росте нагрузки `api`, `taskiq-worker` и `analytics-worker` масштабируются горизонтально (при условии подключения S3-compatible хранилища для multi-host).
- *Примечание:* Dockerfile и Docker Compose на этапе Task 1.1 **не создаются**.
