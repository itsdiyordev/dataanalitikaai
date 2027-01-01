# Архитектура Frontend (Frontend Architecture)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `18_FRONTEND_ARCHITECTURE.md` |
| **Версия** | `v1.1.0-arch-draft` (Task 1.1 — Architecture Design Only) |
| **Технологии** | Next.js (App Router), React, TypeScript (strict), Apache ECharts, i18n (`en` default / `ru`) |
| **Связанные документы** | [01_PRODUCT_REQUIREMENTS_DOCUMENT.md](./01_PRODUCT_REQUIREMENTS_DOCUMENT.md) (`UXR-001`–`UXR-014`), [ADR-004](./architecture/adr/ADR-004-visualization.md), [ADR-006](./architecture/adr/ADR-006-localization.md) |

---

## 1. Структура маршрутизации (Next.js App Router)

Используется маршрутизация с явной защитой приватной зоны `(app)` и публичной зоны `(auth)`.

| Маршрут | Зона | Модуль FE | Назначение | Фаза |
|---|---|---|---|---|
| `/login`, `/register` | Public | `FEM-01` | Вход и регистрация (единые нейтральные ошибки, переключатель языка) | Phase 1 |
| `/` → redirect | — | — | Редирект на `/dashboard` (если авторизован) или `/login` | Phase 1 |
| `/dashboard` | Auth | `FEM-02` | Обзор workspace, empty state onboarding, недавние датасеты/анализы, статус фоновых задач | M1 (Phase 2) |
| `/datasets` | Auth | `FEM-03` | Каталог датасетов: поиск, фильтры, статусы, качество, действия | M1 (Phase 2) |
| `/datasets/upload` *(или modal)* | Auth | `FEM-04` | Upload Wizard: выбор файла, preview параметров парсинга, прогресс валидации | M1 (Phase 2) |
| `/datasets/[datasetId]` | Auth | `FEM-05` | Вкладки `Overview & Preview`, `Profile`, `Data Quality`, `Versions`, (`Cleaning` — P1) | M1 (Phase 2) |
| `/workspace` и `/workspace/[sessionId]` | Auth | `FEM-06`–`FEM-11` | 3-панельный `Analysis Workspace`: контекст схемы / поток вопросов / инспекция (таблица, график, SQL, Evidence) | M1 (каркас) / M2 (AI) |
| `/saved` | Auth | `FEM-12` | Каталог сохраненных анализов (`Saved Analyses`) и открытие без вызова LLM | M2 (Phase 3) |
| `/settings` | Auth | `FEM-13` | Профиль, активные сессии, смена пароля, выбор языка (`EN`/`RU`), (будущие настройки workspace/audit/connectors) | Phase 1 / Phase 4–5 |
| `/reports`, `/audit`, `/connectors`, `/ml` | Auth | Future | Зарезервированные разделы навигации (скрыты/disabled в MVP) | Phase 4–6 |

---

## 2. Логические модули Frontend (`FEM-01`–`FEM-14`)

| ID | Модуль | Ответственность |
|---|---|---|
| **FEM-01** | Auth & Session Client | Формы входа/регистрации, перехват `401` с однократным refresh-запросом, logout, защита маршрутов (как UX, не замена серверной AuthZ) |
| **FEM-02** | Dashboard | KPI-карточки, empty state, список последних датасетов/анализов, компактный трекер фоновых задач |
| **FEM-03** | Dataset Catalog | Таблица/карточки датасетов, сортировка, поиск, фильтр статусов, удаление с подтверждением |
| **FEM-04** | Upload Wizard | Drag-and-drop, предпросмотр разделителя/кодировки/листов (`OD-008`), валидация размеров до отправки (UX), отображение прогресса SSE |
| **FEM-05** | Dataset Profiling & Quality UI | Статистики колонок, гистограммы распределений (ECharts), список `quality_issues` (`Info`/`Warning`/`Critical`), формула `data_quality_score`, preview строк |
| **FEM-06** | Analysis Workspace Shell | 3-панельный адаптивный layout (`UXR-005`): (1) контекст/схема, (2) диалог/шаги, (3) инспекция результата; на планшете/мобильном — вкладки |
| **FEM-07** | Query Preview | Раскрываемый SQL-блок (read-only в MVP; редактирование — P1), статус `Validated Read-Only`, копирование, флаги усечения |
| **FEM-08** | Results Presentation | Виртуализированная/пагинированная таблица результатов, форматирование чисел/дат с учетом локали, индикатор `truncated`, скачивание CSV/JSON |
| **FEM-09** | ECharts Visualization Adapter | Единственный компонент, знающий про `Apache ECharts`: преобразует версионируемый `ChartSpec` (`schema_version`) в безопасные опции ECharts; **не** выполняет JS-коллбеки из API; переключатель совместимых типов, экспорт PNG/SVG (P1), табличный fallback (`UXR-013`) |
| **FEM-10** | Evidence & Reproducibility Panel | Отображение 13+ полей доказательной базы: версия датасета, план, SQL, `query_run_id`, предупреждения качества/валидации, `model_provider`/`model_id`, `prompt_version`, `schema_version` графика |
| **FEM-11** | Clarification & Feedback UI | Отображение уточняющих вопросов (`needs_clarification`), вариантов ответа, оценок `thumbs up/down` (P1) |
| **FEM-12** | Saved Analyses | Список сохраненных карточек, поиск, заметки, открытие исторического снимка **на оригинальной `dataset_version`** |
| **FEM-13** | Settings & Localization (`i18n`) | Профиль, сессии, переключатель языка (`en` default / `ru`), загрузка словарей перевода |
| **FEM-14** | API Client & SSE Hook Layer | Типизированный клиент из OpenAPI (`REST /api/v1`), единый обработчик `error_code` → локализованное сообщение, `useJobEvents(jobId)` с reconnect и fallback polling |

---

## 3. Разделение ответственности Frontend vs Backend

| Задача | Frontend | Backend |
|---|---|---|
| Аутентификация и проверка прав | Скрывает недоступные кнопки, направляет на `/login` | **Единственный** источник истины (`401`/`403`/`404`) |
| Валидация файлов и форм | Быстрые UX-проверки (пустой файл, расширение) | **Строгая** валидация magic bytes, zip-bomb, строк/колонок, имен |
| Расчеты, профили, агрегации | Только форматирование отображения (rounding/locale) | **100%** детерминированных вычислений |
| Построение графиков | Рендеринг готового `ChartSpec` через `Apache ECharts` | Подбор и валидация `ChartSpec` (`schema_version`) |
| Обработка ошибок и локализация | Маппинг стабильного `error_code` в текст `en`/`ru` | Возврат стабильных `error_code`, `trace_id`, безопасных параметров |
| Состояние долгих задач | Подписка на SSE + восстановление статуса после перезагрузки | Сохранение истинного состояния в PostgreSQL + пуш через Redis |

---

## 4. Взаимодействие с API и обновления долгих задач

- **REST (`/api/v1`):** JSON over HTTPS, `credentials: include` (при HttpOnly cookies) или Bearer token согласно конфигурации `ADR-002`. Типы TypeScript генерируются из FastAPI OpenAPI-спецификации на этапе Phase 1+.
- **SSE (`GET /api/v1/jobs/{job_id}/events`):** односторонний поток прогресса (не требует тяжелого двустороннего WebSocket в MVP).
  - События: `job.status`, `job.step`, `job.clarification`, `job.completed`, `job.failed`, `heartbeat`.
  - **Надежность переподключения:** при обрыве SSE клиент переподключается с `Last-Event-ID` либо запрашивает текущий снимок `GET /api/v1/jobs/{job_id}` (истина всегда в PostgreSQL!). При невозможности SSE в корпоративной сети срабатывает автоматический **fallback на polling** (2–5 с).
- **Отмена задачи:** кнопка `Cancel` вызывает `POST /api/v1/jobs/{job_id}/cancel`.

---

## 5. Локализация (`ADR-006`, `OD-012`), доступность и состояния UI
- **Default locale:** `en`; перевод: `ru`. Все строки UI живут в i18n-словарях (никакого хардкода в компонентах).
- **Состояния загрузки:** пошаговые индикаторы этапов (`UXR-009`), без «вечных спиннеров».
- **Состояния ошибок:** человекочитаемый локализованный текст + `trace_id` + кнопка следующего действия (`UXR-010`); никаких stack traces.
- **Безопасность рендеринга:** строгий запрет `dangerouslySetInnerHTML` без санитизации; AI-ответы/ячейки/подписи графиков рендерятся как безопасный текст (`SEC-010`).
- **Доступность (`UXR-013`, `NFR-024`–`025`):** клавиатурная навигация, фокус, ARIA-labels, табличная альтернатива каждому графику, статус не кодируется только цветом.
