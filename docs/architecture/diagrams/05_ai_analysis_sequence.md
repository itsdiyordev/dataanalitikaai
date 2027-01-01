# Диаграмма 5 — AI Analysis Sequence Diagram (M2 Analytical Workflow)

> **Назначение:** показывает полный сквозной сценарий M2 от вопроса пользователя до валидированного результата, визуализации и Evidence, включая уточняющие вопросы и обработку ошибок.
> **Связанные документы:** [20_AI_AND_ANALYTICS_ARCHITECTURE.md](../../20_AI_AND_ANALYTICS_ARCHITECTURE.md), [22_API_AND_INTERNAL_CONTRACTS.md](../../22_API_AND_INTERNAL_CONTRACTS.md).

```mermaid
sequenceDiagram
    autonumber
    actor User as "User (Browser)"
    participant API as "FastAPI API"
    participant PG as "PostgreSQL"
    participant Disp as "Outbox Dispatcher + Redis"
    participant Worker as "Taskiq Worker (Orchestrator)"
    participant LLM as "LLM Gateway -> Provider"
    participant Val as "SQLGlot Validator"
    participant AW as "Analytics Worker (DuckDB)"
    participant RV as "Result Validator"
    participant Store as "StorageBackend"

    User->>API: POST /api/v1/analysis-sessions/{id}/questions
    API->>PG: Authz check + Tx(analysis_job + outbox_event)
    API-->>User: 202 Accepted (job_id, status=pending_dispatch)
    User->>API: GET /api/v1/jobs/{job_id}/events (SSE)

    Disp->>PG: Claim unpublished outbox_event
    Disp->>Worker: Publish job to Redis (idempotency_key)
    Worker->>LLM: Step 1: Intent Classification (structured JSON)

    alt Неоднозначный / вне области / injection
        LLM-->>Worker: intent=clarification_needed | unsupported
        Worker->>PG: Save analysis_step + status=needs_clarification
        Worker-->>User: SSE clarification options (no SQL executed)
    else Аналитический запрос (single-table DuckDB)
        Worker->>PG: Step 2: Context Retrieval (Schema Context Pack + DQ + vN)
        Worker->>LLM: Step 3: Query Planning (AnalysisPlan JSON)
        Worker->>LLM: Step 4: Text-to-SQL (DuckDB SQL candidate)
        Worker->>Val: Step 5: SQLGlot AST allowlist + table/col check + LIMIT

        alt SQL отклонен (security / syntax)
            Val-->>Worker: Rejected (reason_code)
            Worker->>PG: Audit blocked event (if security)
            Note over Worker,LLM: Retry <= 2 only for benign syntax/type errors;<br/>NO retry for security violations
        else SQL одобрен
            Val-->>Worker: Validated SQL
            Worker->>AW: Step 6: Execute (validated SQL + read-only vN ref)
            alt Timeout / OOM / runtime error
                AW-->>Worker: Execution error (safe code)
                Worker->>PG: Save query_run(failed/timed_out) + audit
                Worker-->>User: SSE honest error (no hallucinated numbers)
            else Успешное выполнение
                AW-->>Worker: Tabular result + execution stats
                Worker->>Store: Save result_artifact (atomic + SHA-256)
                Worker->>RV: Step 7: Tech + sanity validation
                Worker->>LLM: Step 8: Explanation (bounded validated aggregates only)
                Worker->>RV: Step 9: Number Consistency Check (AIR-002)
                alt Число не совпало с таблицей
                    RV-->>Worker: Mismatch -> 1 regen or deterministic template
                end
                Worker->>Worker: Step 10: Build versioned ChartSpec (schema_version)
                Worker->>PG: Step 11: Persist Evidence Graph + audit + status=completed
                Worker-->>User: SSE completed (analysis_run + ChartSpec + Evidence)
            end
        end
    end
```

## Ключевые гарантии
- **Ни одно число** не попадает пользователю без детерминированного расчета в `Analytics Worker` и проверки `Result Validator` (`AIR-002`, `FR-054`).
- **Нарушения безопасности SQL** не уходят на retry — они немедленно блокируются и пишутся в `audit_events` (`SEC-011`, `SEC-019`).
