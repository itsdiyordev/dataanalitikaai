# Диаграмма 4 — Data Flow Architecture (Жизненный цикл датасета)

> **Назначение:** показывает полный поток обработки данных от загрузки файла до детерминированных аналитических запросов.
> **Связанные документы:** [19_DATABASE_AND_DATA_ARCHITECTURE.md](../../19_DATABASE_AND_DATA_ARCHITECTURE.md), [ADR-005](../adr/ADR-005-file-storage.md), [ADR-008](../adr/ADR-008-dataset-storage-and-versioning.md).

```mermaid
flowchart LR
    U["Upload<br/>(CSV / Parquet / XLSX)<br/>API stream + size check"]
    V["Validation<br/>(allowlist ext, magic bytes,<br/>zip-bomb ratio, no macros,<br/>max rows/cols; SEC-008/025)"]
    S["Staging Storage<br/>(temp key, UUID,<br/>atomic write + SHA-256)"]
    P["Isolated Parser &<br/>Parquet Conversion<br/>(Taskiq worker, sanitize names,<br/>OD-008 XLSX policy OPEN)"]
    DV["Immutable Parquet<br/>Dataset Version<br/>(workspaces/ws/ds/vN/data.parquet<br/>+ raw file preserved)"]
    PR["Data Profiling<br/>(types, NULL %, cardinality,<br/>histograms, Schema Context Pack)"]
    DQ["Data Quality Engine<br/>(missing, dupes, mixed types,<br/>outliers, data_quality_score)"]
    ST["Storage + PostgreSQL<br/>(artifact SHA-256 in PG,<br/>dataset_version status=Ready)"]
    AN["Analytics Execution<br/>(Isolated Analytics Worker,<br/>DuckDB read-only over vN,<br/>SQLGlot validated SQL)"]

    U --> V
    V -->|"Invalid -> reject +<br/>safe error + audit"| REJ["Rejected / Cleanup"]
    V -->|"Valid"| S
    S -->|"Outbox -> Redis -> Worker"| P
    P -->|"Parse fail -> DLQ/Failed +<br/>temp cleanup"| REJ
    P -->|"Atomic finalize"| DV
    DV --> PR
    PR --> DQ
    DQ --> ST
    DV --> AN
    ST -->|"Authorized ref<br/>(workspace_id + vN)"| AN
```

## Принципы владения данными
- **Исходный файл** сохраняется как отдельный read-only артефакт (согласно политике retention `OD-010`) и **никогда** не перезаписывается.
- **Нормализованный Parquet (`dataset_version`)** неизменяем; неразрушающая очистка (`MOD-08`, P1) создает `vN+1` и запись `lineage`.
- **PostgreSQL** хранит только метаданные, ключи `storage_key`, контрольные суммы `SHA-256`, профили и отчеты качества — **никаких бинарных файлов**.
