# Диаграмма 7 — Security Boundary Diagram (Границы доверия)

> **Назначение:** показывает границы доверия (trust boundaries) и места выполнения аутентификации, авторизации, валидации, минимизации данных и изоляции.
> **Связанные документы:** [21_SECURITY_ARCHITECTURE.md](../../21_SECURITY_ARCHITECTURE.md), [08_SECURITY_AND_PRIVACY_REQUIREMENTS.md](../../08_SECURITY_AND_PRIVACY_REQUIREMENTS.md).

```mermaid
flowchart TB
    subgraph TB0["TB-0: Недоверенная внешняя зона (Internet / Client)"]
        Browser["Browser Client<br/>(Untrusted input, XSS-risk)"]
    end

    subgraph TB1["TB-1: Периметр API (TLS, Edge, Security Headers)"]
        API["FastAPI API<br/>(Auth JWT/Cookie, CSRF, Rate Limit,<br/>Deny-by-default RBAC/workspace_id,<br/>Upload ext/magic/size checks, CSV escaping)"]
    end

    subgraph TB2["TB-2: Доверенное ядро данных и метаданных"]
        PG["PostgreSQL<br/>(workspace_id scoping, hashed refresh,<br/>append-only tamper-evident audit_events,<br/>app DB role без UPDATE/DELETE на аудит)"]
        Redis["Redis<br/>(Private net, JSON only, no pickle)"]
        Store["Local StorageBackend<br/>(UUID keys, realpath guard, atomic writes,<br/>SHA-256, no path leakage)"]
    end

    subgraph TB3["TB-3: Зона фоновой оркестрации (Non-root)"]
        Disp["Outbox Dispatcher"]
        Worker["Taskiq Workers<br/>(Isolated file parser: rows/cols/zip-bomb,<br/>SQLGlot AST fail-closed validator,<br/>LLM Gateway: data minimization)"]
    end

    subgraph TB4["TB-4: Жесткий контур исполнения (SEC-028, Untrusted SQL)"]
        AW["Isolated Analytics Worker<br/>(non-root, NO unrestricted network,<br/>read-only mount approved vN only,<br/>CPU/RAM/timeout quotas,<br/>DuckDB lockdown — spike required!)"]
    end

    subgraph TB5["TB-5: Внешний недоверенный AI-сервис"]
        LLM["External LLM Provider(s)<br/>(No DB/FS/secrets access;<br/>Schema Context Pack + bounded aggregates;<br/>no-training tariff; OD-005/OD-010)"]
    end

    Browser -->|"HTTPS + Auth + CSRF"| API
    API -->|"Parameterized SQL + ws_id"| PG
    API -->|"Private net"| Redis
    API -->|"Logical key only"| Store
    Disp -->|"Claim / Publish"| PG
    Disp --> Redis
    Redis --> Worker
    Worker -->|"Scoped state"| PG
    Worker -->|"Logical key + atomic"| Store
    Worker -->|"HTTPS minimized payload<br/>(SEC-015 delimiters, SEC-021)"| LLM
    LLM -.->|"Untrusted JSON/SQL"| Worker
    Worker -->|"Validated SQL + vN ref ONLY"| AW
    AW -->|"Read-only approved Parquet"| Store
```

## Принцип нулевого доверия к AI
1. Все, что приходит от **браузера** (файлы, заголовки колонок, вопросы) и от **LLM** (JSON, планы, SQL, подписи графиков, текст), считается **недоверенным**.
2. Между `Worker` и `Analytics Worker` действует двойная защита: `SQLGlot` AST allowlist (`TB-3`) + физически ограниченный процесс/контейнер исполнения (`TB-4`, `SEC-028`).
3. *Важно:* диаграмма описывает целевую архитектуру защиты; сама документация **не** доказывает, что контроли уже реализованы.
