# `analytics_worker` — DuckDB Security Feasibility Spike (`TASK 1.11`, `ADR-007`)

> **Статус:** выполнен **только** изолированный технический spike безопасности DuckDB (`docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md`). Это **НЕ** production `Analytics Worker`. `SEC-028` **не** завершён.

- **Рекомендованная архитектура для Phase 2 (Option B):** доверенный загрузчик читает одобренный Parquet через `PyArrow` (`pyarrow==27.0.0`) → регистрирует Arrow-таблицу в эфемерном in-memory соединении `DuckDB` (`duckdb==2.0.1`) с `enable_external_access=false`, отключёнными автоустановкой/автозагрузкой/community-расширениями и `lock_configuration=true` **до** выполнения SQL.
- **Разрешённые прямые зависимости (проверяются в CI):** строго `duckdb==2.0.1` и `pyarrow==27.0.0`.
- **Жёсткие правила изоляции (`TB-4`, `SEC-028`):**
  1. **Запрещено** импортировать `apps/api` (`autonomous_data_analyst`), `fastapi`, `sqlalchemy`, `psycopg`, `redis`, `jwt`, `argon2`, `taskiq`, LLM SDK.
  2. **Запрещено** передавать `POSTGRES_*`, `REDIS_*`, `JWT_*` или `LLM_*` секреты в окружение воркера.
  3. Production worker обязан запускаться как отдельный `non-root` процесс/контейнер без неограниченной сети, с `read-only` mount только к авторизованным артефактам, квотами CPU/RAM и жёстким `query_timeout`.
  4. Поверх блокировки DuckDB для production SQL по-прежнему обязательны fail-closed `SQLGlot` AST-валидация (`SEC-011`) и OS-уровневая изоляция.
- **Связанные документы:** [docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md](../../docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md), [ADR-007](../../docs/architecture/adr/ADR-007-analytical-execution-security.md), [20_AI_AND_ANALYTICS_ARCHITECTURE.md](../../docs/20_AI_AND_ANALYTICS_ARCHITECTURE.md), [21_SECURITY_ARCHITECTURE.md](../../docs/21_SECURITY_ARCHITECTURE.md).
