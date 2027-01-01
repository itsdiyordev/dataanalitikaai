# Диаграмма 1 — C4 System Context

> **Назначение:** показывает границы системы **Autonomous AI Data Analyst Platform** и ее внешние акторы и зависимости (включая будущие фазы 5–6).
> **Связанные документы:** [16_SYSTEM_ARCHITECTURE.md](../../16_SYSTEM_ARCHITECTURE.md), [23_DEPLOYMENT_ARCHITECTURE.md](../../23_DEPLOYMENT_ARCHITECTURE.md).

```mermaid
flowchart TB
    User["End User / Data Analyst<br/>(ROLE-01, ROLE-02; далее ROLE-03..05)"]
    Platform["Autonomous AI Data Analyst Platform<br/>(Web UI, API, Workers, Isolated Analytics, DB)"]
    LLM["External LLM Provider(s)<br/>(Phase 3 / M2, через LLM Gateway;<br/>провайдер: OD-005 OPEN)"]
    ExtDB["Future External SQL Databases<br/>(Phase 5, MOD-23, read-only;<br/>PostgreSQL в первую очередь)"]
    ExtS3["Future S3-Compatible Object Storage<br/>(Multi-host / Production,<br/>ADR-005, провайдер отложен)"]
    IdP["Future Enterprise OIDC IdP<br/>(Phase 4-6, FR-007,<br/>совместимо по ADR-002)"]

    User -->|"HTTPS: загрузка файлов, вопросы,<br/>графики, отчеты, экспорт"| Platform
    Platform -->|"HTTPS (минимизированные метаданные<br/>и агрегаты, Schema Context Pack;<br/>SEC-021, OD-010)"| LLM
    Platform -.->|"TLS read-only SQL + SSRF guard<br/>(Phase 5, MOD-23)"| ExtDB
    Platform -.->|"S3 API через StorageBackend<br/>(Production, ADR-005)"| ExtS3
    User -.->|"OIDC SSO (Phase 4-6)"| IdP
    Platform -.->|"Token verification (Phase 4-6)"| IdP
```

## Пояснения
- Сплошные стрелки — взаимодействия **MVP (M1/M2)**.
- Пунктирные стрелки — будущие точки интеграции (**Phase 4–6**), не требующие перепроектирования ядра.
- Внешний LLM-провайдер **не** имеет доступа к БД, хранилищу файлов или внутренним API (`SEC-016`).
