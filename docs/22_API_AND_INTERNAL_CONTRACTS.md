# Контракты API и внутренние интерфейсы (API & Internal Contracts)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `22_API_AND_INTERNAL_CONTRACTS.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Примечание** | Концептуальные контракты; эндпоинты и OpenAPI-код **не реализованы** |

---

## 1. Архитектура публичного REST API

- **Версионирование:** префикс пути `/api/v1/...`. Ломающие изменения требуют `/api/v2`.
- **Аутентификация:** короткоживущий access JWT (`Authorization: Bearer` или `HttpOnly`/`Secure`/`SameSite` cookie + CSRF-токен при cookie-режиме, `ADR-002`).
- **Авторизация:** deny-by-default проверка на каждом защищенном endpoint (`user_id` + членство в `workspace_id` + роль). Чужие ресурсы возвращают `403` или `404` (без раскрытия существования чужих ID).
- **Валидация запросов:** строгие Pydantic v2 схемы (лимиты длин, enum-значения, запрет лишних полей где критично).
- **Correlation ID:** заголовок `X-Request-Id` / `trace_id` принимается (санируется) или генерируется API, возвращается в ответе и пробрасывается в `outbox_events`, `Taskiq`, `Analytics Worker`, `LLM Gateway` и `audit_events`.
- **Идемпотентность:** мутирующие операции запуска задач (`POST /uploads`, `POST .../questions`) принимают заголовок `Idempotency-Key` (уникален в пределах `workspace_id`). Повторный запрос с тем же ключом возвращает существующий `job_id`.
- **Пагинация:** `limit` (default 25, max 100) + `cursor` (для больших списков и предпросмотра строк) или `offset` (для небольших каталогов).

### 1.1 Единый формат ответа (Response Envelope) и ошибок

```json
{
  "data": { "id": "uuid", "status": "Ready" },
  "meta": { "trace_id": "req_01j...", "api_version": "v1" }
}
```

Для списков добавляется `meta.pagination`: `{ "limit": 25, "has_more": true, "next_cursor": "..." }`.

Стандартный формат ошибки (локализуется фронтендом по `error.code`, без stack traces):
```json
{
  "error": {
    "code": "SQL_VALIDATION_REJECTED",
    "message": "Query blocked by read-only security policy.",
    "details": { "reason": "FORBIDDEN_STATEMENT" },
    "retryable": false
  },
  "meta": { "trace_id": "req_01j..." }
}
```

### 1.2 Контракт SSE (`GET /api/v1/jobs/{job_id}/events`)
- Тип контента: `text/event-stream`, обязательная AuthZ-проверка принадлежности `job_id` текущему `workspace_id`.
- Типы событий: `job.status`, `job.step`, `job.clarification`, `job.completed`, `job.failed`, `heartbeat` (каждые 15 с).
- Поддержка переподключения по `Last-Event-ID`; при недоступности SSE клиент делает polling `GET /api/v1/jobs/{job_id}`.

```text
id: 7
event: job.step
data: {"job_id":"uuid","step":"sql_validation","status":"succeeded","trace_id":"req_01j..."}
```

---

## 2. Группы эндпоинтов `/api/v1`

| Группа | Базовый путь | Основные операции (концептуально) | Режим |
|---|---|---|---|
| **Authentication** | `/api/v1/auth` | `POST /register`, `POST /login`, `POST /refresh`, `POST /logout` | Sync |
| **Users** | `/api/v1/users` | `GET /me`, `PATCH /me` (имя, `locale` `en`/`ru`, tz), `POST /me/password`, `GET /me/sessions`, `DELETE /me/sessions/{id}`, `DELETE /me` (P1) | Sync |
| **Workspaces** | `/api/v1/workspaces` | `GET /`, `GET /{ws_id}`, `GET /{ws_id}/usage` (квоты), *(Phase 4: members/roles)* | Sync |
| **Datasets** | `/api/v1/workspaces/{ws_id}/datasets` | `POST /uploads` (`202`), `GET /`, `GET /{ds_id}`, `PATCH /{ds_id}`, `DELETE /{ds_id}`, `GET /{ds_id}/versions`, `GET /{ds_id}/preview` | Upload: Async (`202`); остальное: Sync |
| **Dataset Profiling & Quality** | `/api/v1/workspaces/{ws_id}/datasets/{ds_id}/versions/{ver}` | `GET /profile`, `GET /quality` | Sync (читает готовый расчет) |
| **Analysis Sessions** | `/api/v1/workspaces/{ws_id}/analysis-sessions` | `POST /`, `GET /`, `GET /{session_id}`, `PATCH /{session_id}`, `DELETE /{session_id}`, `POST /{session_id}/questions` (`202`) | Вопрос: Async (`202`) |
| **Analysis Jobs** | `/api/v1/workspaces/{ws_id}/jobs` | `GET /{job_id}`, `GET /{job_id}/events` (SSE), `POST /{job_id}/cancel`, `POST /{job_id}/feedback` (P1) | Sync / SSE |
| **Artifacts** | `/api/v1/workspaces/{ws_id}/artifacts` | `GET /{artifact_id}/metadata`, `GET /{artifact_id}/download` (authorized stream, CSV escaping) | Sync stream |
| **Visualizations** | `/api/v1/workspaces/{ws_id}/visualizations` | `GET /{viz_id}` (возвращает версионируемый `ChartSpec`), `PATCH /{viz_id}` (смена совместимого типа) | Sync |
| **Saved Analyses** | `/api/v1/workspaces/{ws_id}/saved-analyses` | `POST /`, `GET /`, `GET /{id}` (открывает исторический `Evidence Graph` на исходной `vN`), `DELETE /{id}` | Sync |
| **Audit Records** | `/api/v1/workspaces/{ws_id}/audit-events` | `GET /` (фильтры, `ROLE-04`/`05`, Phase 4), `GET /integrity-check` (`FR-093`, Phase 4), `POST /export` | Sync / Async |

---

## 3. Внутренние контракты (Internal Contracts)

### 3.1 API ↔ PostgreSQL Outbox ↔ Dispatcher ↔ Redis ↔ Taskiq Worker

```json
{
  "outbox_event_id": "uuid",
  "job_id": "uuid",
  "workspace_id": "uuid",
  "task_type": "dataset.ingest_and_profile | analysis.run_m2 | artifact.cleanup",
  "idempotency_key": "ws:hash",
  "trace_id": "req_01j...",
  "payload_version": "1.0",
  "payload": { "dataset_id": "uuid", "version_number": 1 }
}
```
- **Запрещено** передавать сырые бинарные файлы, пароли или открытые JWT в сообщениях Redis.
- **Сериализация:** строго JSON (никакого `pickle`!).

### 3.2 Taskiq Worker ↔ Isolated Analytics Worker (`AnalyticsExecutor`)

Запрос:
```json
{
  "execution_run_id": "uuid",
  "workspace_id": "uuid",
  "trace_id": "req_01j...",
  "validated_sql": "SELECT category, SUM(revenue) AS total FROM ds_v1 GROUP BY 1 ORDER BY 2 DESC LIMIT 100",
  "authorized_datasets": [
    {
      "alias": "ds_v1",
      "dataset_version_id": "uuid",
      "storage_key": "workspaces/<ws>/datasets/<ds>/v1/data.parquet",
      "expected_sha256": "..."
    }
  ],
  "limits": { "timeout_seconds": 30, "memory_limit_mb": 1024, "threads": 2, "max_rows": 1000 }
}
```
Ответ:
```json
{
  "execution_run_id": "uuid",
  "status": "succeeded",
  "row_count": 12,
  "truncated": false,
  "latency_ms": 184,
  "result_storage_key": "workspaces/<ws>/runs/<run_id>/result.parquet",
  "result_summary_hash": "sha256:...",
  "columns": [{ "name": "category", "dtype": "VARCHAR" }, { "name": "total", "dtype": "DOUBLE" }],
  "error_code": null
}
```
- `Analytics Worker` повторно проверяет, что `storage_key` принадлежит указанному `workspace_id` и находится внутри разрешенного read-only mount. *(Если результат возвращает в памяти для малых таблиц, лимит размера ответа жестко ограничивается.)*

### 3.3 `LLM Gateway` ↔ `LLMProvider` Adapter
- Вход: `provider_profile`, `model_id`, `prompt_version_id`, `system_instructions`, `untrusted_data_block` (`SEC-015` — `Schema Context Pack` / ограниченные агрегаты), `response_json_schema`, `response_language` (`en`/`ru`), `timeout_seconds`, `max_output_tokens`.
- Выход: `parsed_json`, `input_tokens`, `output_tokens`, `latency_ms`, `provider_request_id`, `finish_reason`, `error_code`.

### 3.4 `Artifact Management` ↔ `StorageBackend`
Методы порта:
- `put_atomic(logical_key, stream, max_bytes) -> StoredObjectMeta(key, sha256, byte_size)`
- `open_read_stream(logical_key) -> AsyncByteStream`
- `verify_checksum(logical_key, expected_sha256) -> bool`
- `delete_object(logical_key) -> None`
- `exists(logical_key) -> bool`
- `list_prefix(prefix) -> AsyncIterator[str]` *(для orphan cleanup)*

Контракт гарантирует: физические пути локальной ФС **никогда** не выходят наружу из реализации адаптера (`ADR-005`).
