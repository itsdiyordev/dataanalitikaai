# Диаграмма 3 — Backend Component Architecture (Modular Monolith)

> **Назначение:** показывает 15 логических модулей FastAPI backend (`BCM-01`–`BCM-15`), инфраструктурные порты и строгое направление зависимостей (без циклов).
> **Связанные документы:** [17_BACKEND_COMPONENT_DESIGN.md](../../17_BACKEND_COMPONENT_DESIGN.md), [24_ARCHITECTURE_TRACEABILITY_MATRIX.md](../../24_ARCHITECTURE_TRACEABILITY_MATRIX.md).

```mermaid
flowchart TB
    subgraph Foundation["Фундамент и кросс-срез (Core & Cross-Cutting)"]
        BCM14["BCM-14 Audit Logging<br/>(MOD-28, append-only tamper-evident)"]
        BCM15["BCM-15 Settings & Localization<br/>(MOD-01, ADR-006 i18n)"]
    end

    subgraph Identity["Доступ и тенантность"]
        BCM01["BCM-01 Identity & Auth<br/>(MOD-02, ADR-002)"]
        BCM02["BCM-02 User Management<br/>(MOD-01)"]
        BCM03["BCM-03 Workspace Management<br/>(MOD-29)"]
    end

    subgraph DataDomain["Домен данных"]
        BCM05["BCM-05 File Upload<br/>(MOD-04)"]
        BCM04["BCM-04 Dataset Management<br/>(MOD-05, MOD-06, MOD-07)"]
        BCM06["BCM-06 Data Source Registry<br/>(MOD-23 future, duckdb_file M1/M2)"]
        BCM12["BCM-12 Artifact Management<br/>(Parquet, result, evidence refs)"]
    end

    subgraph AnalyticsAI["Домен анализа и AI (M2)"]
        BCM07["BCM-07 Analysis Orchestration<br/>(MOD-09, MOD-10, MOD-16)"]
        BCM08["BCM-08 LLM Gateway<br/>(Provider Adapter, Router, Prompt Reg.)"]
        BCM09["BCM-09 Query Planning<br/>(MOD-11, MOD-12)"]
        BCM10["BCM-10 SQL Validation<br/>(MOD-14, SQLGlot AST fail-closed)"]
        BCM11["BCM-11 Visualization Management<br/>(MOD-18, ChartSpec v1)"]
        BCM13["BCM-13 Report Management<br/>(MOD-22, export)"]
    end

    subgraph Ports["Порты / Адаптеры (Dependency Inversion)"]
        PStore["StorageBackend Port<br/>(Local FS / future S3)"]
        PQueue["JobDispatch / Outbox Port<br/>(PostgreSQL outbox -> Taskiq)"]
        PExec["AnalyticsExecutor Port<br/>(Isolated Analytics Worker)"]
        PLLM["LLMProvider Port<br/>(OpenAI / Anthropic / Gemini / Local)"]
    end

    BCM01 --> BCM14
    BCM02 --> BCM01
    BCM02 --> BCM15
    BCM03 --> BCM01
    BCM03 --> BCM14

    BCM05 --> BCM03
    BCM05 --> BCM04
    BCM05 --> BCM12
    BCM05 --> PQueue
    BCM04 --> BCM03
    BCM04 --> BCM12
    BCM04 --> BCM14
    BCM06 --> BCM04
    BCM06 --> BCM03
    BCM12 --> PStore

    BCM07 --> BCM03
    BCM07 --> BCM04
    BCM07 --> BCM06
    BCM07 --> BCM08
    BCM07 --> BCM09
    BCM07 --> BCM10
    BCM07 --> BCM11
    BCM07 --> BCM12
    BCM07 --> BCM14
    BCM07 --> BCM15
    BCM07 --> PQueue
    BCM07 --> PExec

    BCM08 --> PLLM
    BCM08 --> BCM14
    BCM09 --> BCM08
    BCM09 --> BCM04
    BCM10 --> BCM06
    BCM10 --> BCM14
    BCM11 --> BCM12
    BCM13 --> BCM07
    BCM13 --> BCM12
    BCM13 --> BCM11
```

## Инварианты архитектуры
- **Ациклический граф (DAG):** циклы между модулями запрещены (контролируется import-linter в Phase 1).
- **Единый шлюз AI:** только `BCM-08` обращается к `LLMProvider Port`.
- **Единый шлюз хранения:** только `BCM-12` (и staging-адаптер в `BCM-05` через `BCM-12`) обращается к `StorageBackend Port`.
- **Единый шлюз валидации:** никакой SQL не попадает в `AnalyticsExecutor Port` в обход `BCM-10`.
