# `analytics_worker` — Изолированный контур DuckDB (Placeholder, `SEC-028`)

> **Статус:** только граница каталога (TASK 1.2). Реализация **не** начата.

- **Назначение:** изолированное, эфемерное, `read-only` исполнение **только** валидированного `SQLGlot`-запроса поверх одобренных Parquet-артефактов (`ADR-007`, `SEC-028`).
- **Жесткие правила изоляции (Security Boundary `TB-4`):**
  1. **Запрещено** импортировать привилегированные модули/конфигурацию из `apps/api`.
  2. **Запрещено** передавать `POSTGRES_*`, `REDIS_*`, `JWT_*` или `LLM_*` секреты в окружение этого воркера.
  3. **Запрещен** неограниченный доступ к внешней сети (`isolated_net`).
  4. Файловая система монтируется в `read-only` режиме только к одобренным артефактам.
  5. Выполнение strictly `non-root` с лимитами CPU/RAM и таймаутом запроса.
  6. Взаимодействие осуществляется исключительно через ограниченный внутренний контракт (`docs/22_API_AND_INTERNAL_CONTRACTS.md`).
- **Предусловие реализации:** обязателен **DuckDB Security Feasibility Spike** (совместимость `enable_external_access=false` с доверенным чтением Parquet).
- **Связанные документы:** [20_AI_AND_ANALYTICS_ARCHITECTURE.md](../../docs/20_AI_AND_ANALYTICS_ARCHITECTURE.md), [21_SECURITY_ARCHITECTURE.md](../../docs/21_SECURITY_ARCHITECTURE.md).
