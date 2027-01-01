# Обзор междокументной согласованности (Cross-Document Consistency Review)

## Autonomous AI Data Analyst Platform — Task 0.2

| Параметр | Значение |
|---|---|
| **Документ** | `11_CROSS_DOCUMENT_CONSISTENCY_REVIEW.md` |
| **Версия** | `v1.0.0-baseline` (Task 0.3 — Project Owner Sign-Off) |
| **Проверенные документы** | `README.md`, `00`–`10` (baseline Task 0.1) |
| **Метод проверки** | Структурный аудит, автоматизированный PowerShell-аудит ID/ссылок/диапазонов, архитектурное и security-ревью |

---

## 1. Общая оценка согласованности Task 0.1

Baseline Task 0.1 имел сильную структуру, уникальные ID без дублей и нулевое число битых ссылок. Однако критический аудит выявил **9 конкретных проблем согласованности и полноты**, которые необходимо было устранить до перехода к Phase 1.

---

## 2. Выявленные проблемы и принятые меры

| # | Серьезность | Проблема в Task 0.1 | Где обнаружена | Решение в Task 0.2 |
|---|---|---|---|---|
| **1** | **High** | **Циклическая зависимость `MOD-25 ↔ MOD-26`** | `04_FUNCTIONAL_MODULE_CATALOG.md` | Устранена: `MOD-25` зависит от `MOD-05` и `MOD-15`; `MOD-26` зависит от `MOD-25`. |
| **2** | **High** | **Форвардная фазовая зависимость `FR-055` (Phase 3) от `FR-050` (Phase 4 sandbox)** | `02_SOFTWARE_REQUIREMENTS_SPECIFICATION.md` | Разделено: описательная статистика/корреляции DuckDB SQL в Phase 3 late (`FR-048`), расширенные Python/SciPy расчеты — только после `FR-050` в Phase 4. |
| **3** | **High** | **Устаревшая рекомендация MinIO как default** | `06_NFR`, `09_RISKS_AND_OD` | Пересмотрена (`ADR-005`, `OD-007`): **Local Filesystem Storage Adapter** за абстракцией `StorageBackend` + будущий S3-compatible адаптер. |
| **4** | **High** | **Чрезмерное заявление об «абсолютной неизменяемости» аудита** | `01_PRD`, `02_SRS`, `04_MOD`, `05_MVP`, `08_SEC` | Заменено на **append-only и tamper-evident** с явной оговоркой о возможностях DBA/superuser и добавлением `FR-093`, `SEC-027`. |
| **5** | **Medium** | **Неполная детализация DuckDB lockdown и лимитов загрузки** | `08_SECURITY_AND_PRIVACY_REQUIREMENTS.md` | Добавлены `SEC-025` (лимиты строк/колонок, коэффициент распаковки, изоляция парсера, без макросов) и `SEC-026` (запрет `ATTACH`/`INSTALL`/`LOAD`/`COPY`/`read_csv`/`read_parquet`/`glob`/`httpfs` + security regression tests). |
| **6** | **Medium** | **Пробелы трассируемости `FR ↔ US` (21 FR), `P0 ↔ MVP` (23 неявных) и отсутствие индивидуальных `AC-AIR` / `AC-SEC`** | `03_USER_ROLES`, `05_MVP_SCOPE`, `07_AC` | Все 93 `FR` явно покрыты в `US-001`–`US-026`, все 48 `P0 FR` явно перечислены в `05_MVP_SCOPE`, добавлены `AC-AIR-001`–`012` и `AC-SEC-001`–`027` + таблица верификации `NFR`/`UXR`/`KPI`. |
| **7** | **Medium** | **Не было явного требования по локализации i18n и DLQ/graceful shutdown worker** | `02_SRS`, `09_RISKS_AND_OD` | Добавлены `FR-091` (EN default + RU перевод, `ADR-006`) и `FR-092` (`Taskiq + Redis`, retries/backoff/idempotency/graceful shutdown/DLQ, `ADR-003`). |
| **8** | **Low** | **В `04_MOD` упоминался `LLM Gateway`, не входящий в список `MOD-01`–`MOD-30`** | `04_FUNCTIONAL_MODULE_CATALOG.md` | Явно помечен в заголовке каталога как сквозной инфраструктурный сервис (вместе со `StorageBackend` и `Task Queue`). |
| **9** | **Low** | **Неполный состав полей `Evidence & Reproducibility` и `ChartSpec`** | `01_PRD`, `02_SRS`, `06_NFR` | `AIR-009` и `NFR-035` дополнены всеми 13 полями; `FR-058` / `ADR-004` фиксируют канонический `ChartSpec` (без одновременного Plotly + ECharts в MVP). |

---

## 3. Статус после Project Owner Sign-Off (Task 0.3)

1. Решения `OD-001`, `OD-002`, `OD-003`, `OD-004`, `OD-007`, `OD-009`, `OD-012` **утверждены** Project Owner ([15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md)); `ADR-001`–`ADR-006` = **ACCEPTED**, `ADR-007`/`ADR-008` = **ACCEPTED (PARTIAL SCOPE)**.
2. Открытыми остаются 7 решений будущих фаз: `OD-005`, `OD-006`, `OD-008`, `OD-010`, `OD-011`, `OD-013`, `OD-014`.
3. Добавлено требование изоляции DuckDB `SEC-028` / `AC-SEC-028` и обязательный **DuckDB Security Feasibility Spike** (Phase 1/2), поскольку одного `SQLGlot` + конфигурационных флагов недостаточно.
4. Целевые значения `KPI-001`–`KPI-012` и `NFR-001`–`NFR-004` остаются непроверенными ориентирами до запуска Phase 2–4 и golden eval benchmark (`OD-013`).
5. **Оговорка:** документирование мер безопасности **не** означает их техническую реализацию — код отсутствует.
