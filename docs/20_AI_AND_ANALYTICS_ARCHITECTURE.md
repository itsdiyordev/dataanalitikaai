# Архитектура AI и аналитического исполнения (AI & Analytics Architecture)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `20_AI_AND_ANALYTICS_ARCHITECTURE.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Диаграммы** | [05_ai_analysis_sequence.md](./architecture/diagrams/05_ai_analysis_sequence.md), [07_security_boundary_diagram.md](./architecture/diagrams/07_security_boundary_diagram.md) |
| **Ограничения MVP** | **Без** multi-agent оркестрации; **без** `Text-to-Python` (`MOD-13` отключен до верифицированного sandbox, `OD-006` — **OPEN**) |

---

## 1. Архитектура провайдеро-независимого `LLM Gateway` (`BCM-08`)

`LLM Gateway` — единственный внутренний модуль, имеющий право выполнять исходящие вызовы к внешним или локальным LLM.

| Подкомпонент | Ответственность | Ключевые контракты / Политики |
|---|---|---|
| **Provider Adapter** | Изолирует SDK и HTTP-форматы конкретных провайдеров (OpenAI / Anthropic / Gemini / local OpenAI-compatible; выбор — `OD-005` **OPEN**) | Единый интерфейс `generate_structured(request) -> GatewayResponse` |
| **Model Router** | Выбирает модель/профиль по этапу пайплайна (`intent`, `plan`, `sql`, `explain`), языку и сложности (база для cost-aware routing в Phase 3–4+) | Настраиваемые правила в конфиге; не захардкожено в сервисах |
| **Intent Classifier** | Классифицирует вопрос пользователя до планирования (`descriptive_sql`, `comparison`, `trend_time_series`, `distribution`, `data_quality_question`, `clarification_needed`, `unsupported`, `potential_injection`) | Pydantic `IntentResult` + порог уверенности |
| **Context Builder** | Собирает минимально необходимый `Schema Context Pack` (`internal_name`, `display_name`, типы, описания, агрегированные статистики, `quality_issues`, `schema_hash`) | **Запрет** отправки полных сырых таблиц (`SEC-021`, `OD-010`) |
| **Query Planner** | Преобразует `IntentResult` и контекст в типизированный `AnalysisPlan` (`plan_version`, цель, колонки, фильтры, агрегации, допущения, режим исполнения) | Валидация существования колонок в схеме до генерации SQL |
| **Prompt Registry** | Хранит шаблоны системных промптов с семантическими версиями (`prompt_key`, `semver`, хеш, `response_language` EN/RU) | Синхронизация с таблицей `prompt_versions`; запрет тихих правок без смены версии (`AIR-010`) |
| **Structured Output Validator** | Проверяет JSON-ответ LLM через строгие Pydantic v2 схемы | При ошибке схемы — ограниченный retry (`≤ 2`) с сообщением валидации |
| **Token & Cost Tracking** | Пишет `input_tokens`, `output_tokens`, `estimated_cost_usd`, `provider`, `model_id`, `stage`, `latency_ms` в `llm_usage_records` | Контроль per-request и per-workspace бюджета (`AIR-012`, `OD-011`) |
| **Retry & Timeout Policies** | Таймауты на вызов, экспоненциальный backoff для HTTP 429/5xx, опциональный fallback | Нет ретраев на ошибки политики/безопасности или превышение бюджета |
| **AI Error Handling** | Преобразует сбои провайдера в безопасные `error_code` (`LLM_TIMEOUT`, `LLM_RATE_LIMITED`, `BUDGET_EXCEEDED`, `INVALID_AI_OUTPUT`) | Никаких выдуманных fallback-ответов (`NFR-008`) |

---

## 2. Ограниченный аналитический пайплайн M2 (без multi-agent)

Детерминированный конечный автомат (state machine) в `Taskiq Worker` (`BCM-07`), **не** свободный цикл автономного агента:

1. **User Question** (`POST /api/v1/analysis-sessions/{id}/questions`) → проверка AuthZ и постановка `analysis_job + outbox_event`.
2. **Intent Classification** (`BCM-08`) → при `clarification_needed` / `unsupported` / `potential_injection` пайплайн останавливается и возвращает честное уточнение/отказ (SQL не запускается).
3. **Context Retrieval** (`BCM-04`, `BCM-08`) → чтение `Schema Context Pack` и `quality_report` именно **прикрепленной** `pinned_dataset_version_id`.
4. **Query Planning** (`BCM-09`) → создание `AnalysisPlan` + проверка наличия всех нужных колонок и критических проблем качества.
5. **Text-to-SQL** (`BCM-09`) → генерация одного read-only DuckDB SQL (в M2 — **одна таблица**; multi-table `JOIN` — P1 `FR-041`).
6. **SQL AST Validation** (`BCM-10`, `SQLGlot`) → fail-closed allowlist `SELECT`/`WITH`, проверка разрешенных таблиц/колонок workspace, принудительный `LIMIT`, блокировка запрещенных команд/функций (`SEC-011`, `SEC-026`). При нарушении **безопасности** — немедленная блокировка и аудит (retry запрещен). При безопасной синтаксической/типовой ошибке — ≤ 2 retry с санированной ошибкой.
7. **Analytics Worker** (`SEC-028`) → исполнение валидированного SQL в изолированном non-root DuckDB рантайме поверх read-only Parquet `vN` с лимитами CPU/RAM/timeout.
8. **Result Validation** (`BCM-07`, `MOD-16`) → проверка 0 строк, `NULL`/`NaN`/`Inf`, усечения `LIMIT`, sanity-предупреждений (`partial_period`, `fan_out_risk`), сохранение `result_artifact` (atomic + SHA-256).
9. **Insight Generation (Explanation)** (`BCM-08`) → LLM получает **только** ограниченные валидированные агрегаты/выборку и `response_language` (`ADR-006`) и формирует текстовое объяснение.
10. **Number Consistency Check (`AIR-002`, `FR-054`)** → детерминированный сверщик проверяет, что числа в объяснении соответствуют выводу `Analytics Worker`. При расхождении — 1 перегенерация или детерминированный шаблон-резюме (непроверенный текст **никогда** не уходит пользователю!).
11. **ChartSpec** (`BCM-11`, `ADR-004`) → детерминированный подбор и валидация версионируемого `ChartSpec` (`schema_version`, без JS/HTML).
12. **Evidence and Reproducibility** (`BCM-07`, `BCM-12`, `BCM-14`) → запись полного Evidence Graph в PostgreSQL, аудит-событие и SSE `job.completed`.

> **Абсолютный запрет:** AI **не** имеет прямого доступа к PostgreSQL, локальной ФС, секретам или произвольным инструментам (`SEC-016`). **Python execution (`MOD-13`) отключен** до утверждения `OD-006` и верификации sandbox (`SEC-013`/`014`).

---

## 3. Архитектура изолированного `Analytics Worker` (`SEC-028`, `ADR-007`)

**Принцип:** LLM-сгенерированный SQL считается **недоверенным вводом**. `SQLGlot` + настройки DuckDB снижают риск, но сами по себе **не** являются полной границей изоляции.

| Требование изоляции | Архитектурный механизм |
|---|---|
| **Отдельный runtime** | Выделенный процесс/контейнер `analytics-worker`, отделенный от API и от `taskiq-worker` |
| **Непривилегированный пользователь** | Выполнение строго от `non-root` UID/GID |
| **Сетевая изоляция** | Отсутствие неограниченного доступа в интернет (`internal_only` Docker network без egress наружу) |
| **Ограниченная ФС** | `read-only` rootfs (кроме ограниченного temp при необходимости) + `read-only` mount только одобренного каталога артефактов |
| **Авторизованные артефакты** | Worker получает не произвольный путь от пользователя/LLM, а логический ref/токен, сопоставленный с одобренной `dataset_version` текущего `workspace_id` |
| **Квоты ресурсов** | Контейнерные лимиты CPU/RAM + DuckDB `memory_limit`, `threads`, жесткий `query_timeout` (Target 30 s) |
| **DuckDB Lockdown** | Запрет `ATTACH`, `DETACH`, `INSTALL`, `LOAD`, `COPY`, `EXPORT`, `PRAGMA`, `read_csv`/`read_parquet`/`read_json`/`glob`/`httpfs`, отключение автоустановки/автозагрузки расширений (`SEC-026`) |
| **Эфемерность** | Новое чистое in-memory соединение на каждый запрос (или сброс состояния); никакого разделения mutable state между workspace (`OD-009`) |

---

## 4. Обязательный DuckDB Security Feasibility Spike (Phase 1 / старт Phase 2)

До реализации `MOD-15` в Phase 2 выполняется **проверочный технический spike**, который должен экспериментально доказать:
1. Одобренный Parquet-датасет безопасно загружается доверенным загрузчиком.
2. Приложение регистрирует только разрешенные именованные источники/views.
3. Произвольный путь к файлу на хосте/в контейнере (`SELECT * FROM '/etc/passwd'`, `read_parquet('/other_ws/...')`) гарантированно отклоняется.
4. Неавторизованный внешний доступ (HTTP/HTTPS) заблокирован.
5. **Критическая проверка:** не конфликтует ли `enable_external_access=false` с доверенным чтением Parquet. Если конфликтует — фиксируется и тестируется безопасная альтернатива (например: чтение Parquet через trusted `Polars`/PyArrow reader в read-only режиме → передача Arrow-таблицы в DuckDB → затем `enable_external_access=false` + `lock_configuration=true` **до** выполнения недоверенного SQL!).

> **Результат spike (`TASK 1.11`, `docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md`):** экспериментально подтверждено на `DuckDB 2.0.1` + `PyArrow 27.0.0`, что прямой `read_parquet()` при `enable_external_access=false` блокируется (Option A), а **Option B** (trusted PyArrow load + `conn.register()` + `enable_external_access=false` + `lock_configuration=true`) работает и блокирует произвольные ФС/HTTP/расширения. Production `Analytics Worker` (`SEC-028`) остаётся задачей следующих фаз.

---

## 5. Задел под AI-инженерную эволюцию (Phase 3–4+, не в M1)
- `prompt_versions` и `llm_usage_records` уже заложены в схеме БД (`19_DATABASE_AND_DATA_ARCHITECTURE.md`) для поддержки **Prompt Registry**, **LLM Cost Ledger**, **Cost-Aware Model Routing**, **Query Complexity Estimator**, **AI Regression Evaluation** и **Model/Prompt Comparison** (`01_PRD`, раздел `7.1`).
