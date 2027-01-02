# Журнал изменений документации (Changelog)

## Autonomous AI Data Analyst Platform

Все изменения версионируются без перенумерации ранее утвержденных/зафиксированных ID требований.

---

## `[0.2.0-dev-phase2 — TASK 2.4 corrective remediation]` — 2027-01-02 (TASK 2.4 — B4-B Deterministic Concurrency & C10 Thread Cancellation Safety)

> *Корректирующая ремедиация на baseline `4a48a97`. Закрыты два финальных замечания независимого ревью: детерминированное доказательство перекрытия двух `IngestionReaper` в `B4-B` (включая выявленный при 25× прогоне race Windows NTFS `DELETE_PENDING` в `LocalFilesystemStorageBackend`) и безопасный жизненный цикл временных файлов/резерваций при отмене `asyncio.to_thread()` (`BackgroundFileOperation`). `ING-DEC-01`–`ING-DEC-06` остаются `APPROVED`; `OD-006`/`OD-008`/`OD-014` остаются `OPEN`; миграции (`0011`) и `uv.lock` не менялись. TASK 2.5 не начата.*

### Исправлено и усилено (Fixed / Hardened)
- **C10 background thread cancellation safety (`workers/taskiq_worker/src/taskiq_worker/ingestion/runner.py`):** все три вызова `asyncio.to_thread()` (`csv_to_parquet`, `hash_parquet`, `validate_parquet`) переведены на `BackgroundFileOperation` + `_run_tracked_thread_op()` + `_drain_background_op()`. При `CancelledError` (включая повторные отмены) и `TimeoutError` писатель, файл и резервация остаются валидными и удерживаются до `op.task.done()`; `bg_io_escalation_seconds=2.0` используется только для логирования `worker_bg_io_cleanup_pending` и флага `cleanup_pending=True`, никогда для преждевременного освобождения.
- **B4-B deterministic Reaper concurrency (`test_ingestion_integration.py`, `local_filesystem.py`):** убрано подавление `BrokenBarrierError`, добавлена детерминированная координация завершения `TX 1` перед входом в `delete_object()`, строгие проверки `entered_parties == ["party-0", "party-1"]`, `delete_errors == []`, `len(delete_results) == 2`, `sorted([out_1, out_2]) == ["already_deleted", "deleted"]` (на POSIX дополнительно `sorted(delete_results) == [False, True]`). В `LocalFilesystemStorageBackend` закрыты два реальных race на Windows NTFS при одновременном `unlink()` (`FileNotFoundError` в `resolve(strict=True)` и `PermissionError` при исчезнувшем `DELETE_PENDING` файле) без ослабления symlink/traversal-проверок.
- **Регрессионные тесты:** добавлены детерминированные `C10-A`–`C10-E` в `workers/taskiq_worker/tests/unit/test_ingestion_worker.py` (включая блокировку писателя дольше `2.0s` и тройную отмену); `B4` и `C10` проверены по 25 последовательных прогонов.
- **Документация:** актуализированы `docs/47`, `docs/49`, `docs/50`, `docs/51` и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.4 final remediation]` — 2027-01-02 (TASK 2.4 — Final Audit Remediation: B4 Concurrency & Strict Temp Quota)

> *Финальная ремедиация на baseline `e009754` по итогам независимого аудита `TASK 2.4`. Закрыты замечания по реальной конкурентности `B4` и строгому принудительному ограничению совокупной временной квоты воркера при фактической записи (вкл. динамический рост Parquet больше CSV и очистку при `CancelledError`). `ING-DEC-01`–`ING-DEC-06` остаются `APPROVED`; `OD-006`/`OD-008`/`OD-014` остаются `OPEN`; схема миграций `0011` и `uv.lock` не менялись. TASK 2.5 не начата.*

### Исправлено и усилено (Fixed / Hardened)
- **B4 concurrency (`ingestion_reaper.py`):** в `_cleanup_one_artifact()` финальный `UPDATE ... SET status='deleted' WHERE id=:id AND status='pending_delete'` дополнен `.returning(DatasetIngestionArtifact.id)`, обеспечивая строгий единственный логический переход в `deleted` при пересечении нескольких экземпляров `IngestionReaper`.
- **Strict aggregate temp quota (`temp_store.py`, `client.py`, `runner.py`):** реализованы разделённый учёт `reserved_bytes`/`written_bytes`/`available_quota`, атомарный динамический рост `TempReservation.grow()`/`record_write()`, привязка владельца (`owner` → `PermissionError`), проверка `shutil.disk_usage` против неиспользованного резерва + прироста, `ManagedTempFile` и `QuotaEnforcedBinaryWriter` для всех записей (`.raw` и `.parquet` до записи в ОС), исправлен `close()`/`flush()` порядок в `RawIOBase` и добавлено ограниченное (`2.0s`) `asyncio.shield`-ожидание завершения фонового потока в `runner.py` перед `unlink()` при `CancelledError`/`TimeoutError`.
- **Регрессионные тесты:** добавлены реальные конкурентные сценарии `B4-A`, `B4-B`, `B4-C` (независимые сессии PG, `asyncio.Event`, `threading.Barrier`, 25 последовательных прогонов) в `apps/api/tests/integration/test_ingestion_integration.py` и `C6–C12` (вкл. реальный Parquet > CSV и отмену задачи) в `workers/taskiq_worker/tests/unit/test_ingestion_worker.py`.
- **Документация:** актуализированы `docs/47`, `docs/49`, `docs/50`, `docs/51` и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.4 audit remediation]` — 2027-01-02 (TASK 2.4 — Independent Audit Remediation: Transaction Safety, Artifact Recovery & Worker Quota)

> *Ремедиация на baseline `f12daad` по итогам независимого аудита `TASK 2.4`. Закрыты `BLOCKER-01`, `BLOCKER-02` и замечание по совокупной временной квоте воркера. Решения `ING-DEC-01`–`ING-DEC-06` не изменялись (`APPROVED`); `OD-006`, `OD-008` и `OD-014` остаются `OPEN`. TASK 2.5 не начата.*

### Исправлено и усилено (Fixed / Hardened)
- **BLOCKER-01 (`claim_attempt()` transaction rollback, `ingestion_service.py`):** введён внутренний результат `_ClaimTxOutcome`; все мутации внутри `session.begin()` (терминальный переход `failed` при `ATTEMPT_LIMIT_EXCEEDED`/`GENERATION_LIMIT_EXCEEDED` и вставка недостающего retry-события `OutboxEvent(available_at=...)` при `BACKOFF_ACTIVE`) теперь **коммитятся до** возбуждения HTTP-исключений (`409`).
- **BLOCKER-02 (`stage_parquet_artifact()` TX B + `IngestionReaper` orphan recovery):** в TX B при потере lease (или нетерминальном нарушении статуса версии) статус `pending_delete` и `last_error_code='LEASE_LOST'` **коммитятся до** возбуждения `IngestionLeaseLostError`. `IngestionReaper` расширен ограниченным сканером `_park_one_orphan_staging_artifact()` (канонический порядок блокировок `dataset_versions -> dataset_ingestion_artifacts`, `FOR UPDATE SKIP LOCKED`), обнаруживающим `staging`-артефакты с `dataset_version_id IS NULL` (после `ON DELETE SET NULL`), терминальной версией/удалённым датасетом или потерянной/истёкшей/чужой арендой, не затрагивая артефакты активного воркера; уже отсутствующие объекты переводятся в `deleted` (`ALREADY_MISSING`), финальный `UPDATE` ограничен `WHERE status = 'pending_delete'`.
- **Worker aggregate temp quota (`temp_store.py`, `runner.py`):** добавлен `TempReservation` и потокобезопасное (`threading.Lock`) атомарное резервирование совокупного объёма `WorkerTempStore.reserve()` с проверкой фактического свободного места (`shutil.disk_usage`), учётом `.raw` + `.parquet` для CSV, идемпотентным `release()` и освобождением в `finally`/`__exit__` без неограниченного реестра в памяти.
- **Регрессионные тесты:** добавлены `A1`–`A4` и `B1`–`B5` в `apps/api/tests/integration/test_ingestion_integration.py` (реальный PG 18.7 + `StorageBackend`), а также `C1`–`C5` в `workers/taskiq_worker/tests/unit/test_ingestion_worker.py`.
- **Документация:** синхронизированы `docs/47`–`51`, `docs/13_CHANGELOG.md` и `README.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.4]` — 2027-01-02 (TASK 2.4 — Master Implementation: Complete Autonomous Dataset Ingestion Pipeline)

> *Реализован полный асинхронный пайплайн инжестинга датасетов на утверждённом baseline `dc8e4c0` (`ING-DEC-01`–`ING-DEC-06` явно **APPROVED** Project Owner). Решения `OD-006` (Python sandbox), `OD-008` (XLSX) и `OD-014` (PostgreSQL RLS) остаются `OPEN`. Data Profiling, Data Quality, production DuckDB (`SEC-028`), Frontend analytics UI, S3-адаптер и LLM не реализованы.*

### Добавлено и изменено (Added / Changed)
- **Миграция `0011_dataset_ingestion_pipeline` и RBAC:** аддитивные колонки `dataset_versions` (`parquet_file_size_bytes`, `parquet_sha256`, `parser_*`, `schema_contract_version`, `ingestion_*` включая `ingestion_completed_attempt_id`/`ingestion_completed_lease_token`), CHECK/индексы, статус `'processed'`; новая таблица `dataset_ingestion_artifacts` (`FK ON DELETE SET NULL`, `staging`/`committed`/`pending_delete`/`deleted`); колонки `outbox_events` (`max_attempts`, `dead_lettered_at`) и частичные индексы; безопасный `downgrade()` с отказом при непустых активных/processed/DLQ данных. В `infra/postgres/01_create_outbox_dispatcher_role.sql` выдан `GRANT UPDATE` на `dead_lettered_at` (**без** `UPDATE` на `max_attempts`).
- **Контракты и lifecycle:** добавлены `packages/contracts/schemas/dataset_ingestion_requested.v1.json`, valid/invalid examples; в `modules/datasets/` добавлен статус `PROCESSED` (`CONVERTING → PROCESSED → PROFILING`) с защитой неизменяемости; в `AuditAction` добавлены `DATASET_INGESTION_REQUESTED`, `DATASET_INGESTION_COMPLETED`, `DATASET_INGESTION_FAILED`.
- **Outbox `available_at`, Upload TX3, Dispatcher DLQ & Routing:** добавлено поле `available_at` в `OutboxEventEnvelope` (пишется в `outbox_events.next_attempt_at`); `upload_service` атомарно в TX3 ставит `dataset.ingestion.requested` v1.0 (`generation=1`) и audit-событие при `INGESTION_DISPATCH_ENABLED`; в `workers/outbox_dispatcher/` добавлен маршрут `datasets.ingest_version` с `labels["ack_type"]="manual"`, фильтрация `dead_lettered_at IS NULL` и `mark_dead_letter()` для постоянных ошибок и `attempt_count >= max_attempts`.
- **Internal Ingestion API, безопасность и Reaper (`apps/api/`):** добавлены `ingestion_errors.py`, `ingestion_schemas.py`, `ingestion_metrics.py`, `ingestion_auth.py` (3-доменная изоляция ключей: `JWT_SIGNING_KEY`, `INGESTION_HMAC_*`, API-only `INGESTION_CAPABILITY_*`; каноническая HMAC-подпись + UUID v4 nonce ±30s + **fail-closed** Redis `SET NX EX 90`; HS256 capability token `ADA-CAP`), `ingestion_service.py` (все 7 операций `/internal/v1/ingestion/*`, канонический порядок блокировок, bounded streaming staging с проверкой SHA-256/размера до `os.link()`, durable replay-проверка до проверки аренды, `BACKOFF_ACTIVE`, `skipped_stale_generation`, zero-copy dedup/deletion), `ingestion_reaper.py` (expired leases, lost-Redis-AOF recovery, DLQ recovery, ref-checked `pending_delete` cleanup), `ingestion_router.py`. Обновлены `bootstrap/config.py` и `bootstrap/app.py`.
- **Taskiq Worker (`workers/taskiq_worker/`):** подключена локальная библиотека `tabular_processing` (`pyarrow==27.0.0`) и `httpx==0.29.0`; добавлены `settings.py` (кросс-валидация таймаутов), `ingestion/{contracts,temp_store,client,runner}.py` и задача `datasets.ingest_version` с manual `await context.ack()`, `heartbeat_loop(15s)`, startup/finally очисткой `temp_store` и строгой матрицей `XACK`.
- **Тесты:** добавлены `apps/api/tests/unit/test_ingestion_unit.py`, `apps/api/tests/integration/test_ingestion_integration.py`, `apps/api/tests/integration/test_ingestion_e2e_pipeline.py` (реальный TCP `uvicorn` + PG 18.7 + Redis 8.12.2 + `LocalFilesystemStorageBackend` + изолированный subprocess `taskiq_worker`), `workers/taskiq_worker/tests/unit/test_ingestion_worker.py`; обновлены устаревшие ожидания migration head (`0010` → `0011`) и `CONVERTING → PROCESSED → PROFILING`.
- **CI, конфиги и документация:** обновлены `.github/workflows/ci.yml` (валидация нового контракта, синхронизация изолированного `taskiq_worker` для E2E, AST/pyproject-проверка изоляции воркера), `.env.example`, `apps/api/.env.example`, `workers/taskiq_worker/.env.example`; обновлены `docs/02` (`FR-014`), `docs/07` (`AC-FR-014`), `docs/15` (§7 — `ING-DEC-01`–`06` **APPROVED**), `docs/47`–`50`, `README.md`; создан операционный runbook [51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md](./51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md).

---

## `[0.2.0-dev-phase2 — TASK 2.4.0 final remediation]` — 2027-01-02 (TASK 2.4.0 — Close Independent Review Blockers)

> ***DESIGN-ONLY** финальная ремедиация на baseline `b6e1c47` (`TASK 2.4.0`). Закрыты все 5 блокеров независимого ревью. Код приложения, миграции БД, зависимости, lockfile, Docker и CI НЕ изменялись. Все решения `ING-DEC-01`–`ING-DEC-06` остаются `PROPOSED`; `OD-006`, `OD-008` и `OD-014` остаются `OPEN`; `FR-014`/`AC-FR-014` не изменялись.*

### Исправлено в проектной спецификации (Documentation Only)
- **Blocker 1 — Idempotent `POST /complete`:** добавлены минимальные durable-поля `ingestion_completed_attempt_id` и `ingestion_completed_lease_token` (без хранения сырых capability-токенов), порядок проверки `replay check → terminal failure check → active-lease check`, стабильные коды `ATTEMPT_MISMATCH`, `LEASE_LOST`, `VERSION_ALREADY_FAILED`, `COMPLETION_PAYLOAD_MISMATCH` (`docs/48`, `docs/49`, `docs/50`).
- **Blocker 2 — Унифицированная HMAC-конфигурация:** устранены разнородные имена (`INGESTION_SERVICE_KEY*`, `INGESTION_HMAC_KEYS_JSON` заменены); введены 3 разделённых домена: User JWT (`JWT_SIGNING_KEY`), Service HMAC (`INGESTION_HMAC_ACTIVE_KEY_ID`, `INGESTION_HMAC_KEYRING_JSON` / `INGESTION_HMAC_ACTIVE_KEY`) и API-only Capability Signing (`INGESTION_CAPABILITY_ACTIVE_KEY_ID`, `INGESTION_CAPABILITY_KEYRING_JSON`), с процедурой ротации и rollback (`docs/47`–`50`).
- **Blocker 3 — Fail-closed replay protection:** Redis `SET ada:internal_nonce:{kid}:{nonce} "1" NX EX 90` строго fail-closed (`403 INTERNAL_AUTH_REPLAY`, `503 REPLAY_PROTECTION_UNAVAILABLE` без fallback на PG и без `XACK`); fresh UUID v4 nonce + timestamp (`±30s`) на каждый `claim` (`docs/48`–`50`).
- **Blocker 4 — Канонический контракт планирования:** один публичный параметр `available_at: datetime | None = None` в `OutboxEventEnvelope` (пишется в `outbox_events.next_attempt_at`), отдельно от бизнес-колонки `dataset_versions.ingestion_next_attempt_at` (`docs/47`–`50`).
- **Blocker 5 — Атомарный `Reaper`, `BACKOFF_ACTIVE` и генерации:** канонический порядок блокировок `datasets → dataset_versions (FOR UPDATE / SKIP LOCKED) → dataset_ingestion_artifacts → outbox_events`, жёсткие лимиты `ingestion_attempt_count`/`ingestion_generation_count`, `200 skipped_stale_generation`, гарантия pending-события на `409 BACKOFF_ACTIVE` (`docs/47`–`50`).
- **Матрицы будущих тестов:** добавлены стабильные ID `CI-IDEM-01..07`, `SEC-HMAC-01..10`, `SEC-REP-01..07`, `SCH-01..05`, `CONC-01..10` и `FI-01..12` в `docs/50`.
- **Трассируемость требований:** в `docs/47` §5 явно зафиксированы текущие формулировки и предлагаемые (не применённые) правки для `FR-014`/`AC-FR-014`.

---

## `[0.2.0-dev-phase2 — TASK 2.4.0 remediation]` — 2027-01-02 (TASK 2.4.0 — Architecture Remediation & Unified Implementation Blueprint)

> ***DESIGN-ONLY** ремедиация на baseline `bf1c983` (`TASK 2.4.0`). Код приложения, миграции БД, зависимости, lockfile, Docker и CI НЕ изменялись. Все решения `ING-DEC-01`–`ING-DEC-06` остаются `RECOMMENDED / PROPOSED` до явного утверждения Project Owner; `OD-006`, `OD-008` и `OD-014` остаются `OPEN`.*

### Изменено и добавлено (Documentation Only)
- **Создан [50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md):** консолидация бывших `TASK 2.4.1`–`2.4.6` в **одну** мастер-задачу с 17 разделами, графом зависимостей, матрицами безопасности (`S-01`–`S-12`) и внедрения отказов (`F-01`–`F-12`), измеримыми quality gates (15 категорий, без mock-only проверок), планом безопасной раскатки/отката и требованиями к операционному runbook.
- **Обновлён [47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md](./47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md):** детализированы `ING-DEC-01`–`ING-DEC-06` (включая точный учёт `infra/postgres/01_create_outbox_dispatcher_role.sql` — `GRANT UPDATE` на `dead_lettered_at`, запрет `UPDATE` на `max_attempts`, `JWT_SIGNING_KEY` вместо `JWT_SECRET_KEY`, математическую проверку таймаутов `ING-DEC-06`, защиту от бесконечных генераций `ingestion_generation_count`).
- **Обновлён [48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md):** добавлена полная спецификация HMAC-SHA256 (`claim` canonical signing + nonce replay `SET NX EX 60`, capability token format/claims/`kid`/`aud`/`scopes`/`exp`/skew/rotation, обязательная сетевая изоляция) и точные контракты всех 7 эндпоинтов `/internal/v1/ingestion/*`.
- **Обновлён [49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md):** единый 3-уровневый протокол retry/`XACK` (PostgreSQL как единственный планировщик бизнес-повторов; Redis PEL только для crash recovery; полная таблица решений) и **одна** строгая стратегия orphan-артефактов (`dataset_ingestion_artifacts`, `FK ON DELETE SET NULL`, запрет удаления при совпадении `raw == parquet`).
- **Обновлён `README.md`:** добавлена ссылка на `docs/50`, актуализирован статус ремедиации `TASK 2.4.0`.

---

## `[0.2.0-dev-phase2 — TASK 2.4.0]` — 2027-01-02 (TASK 2.4.0 — Dataset Ingestion Pipeline Architecture & Integration Design)

> ***DESIGN-ONLY** контрольная точка на принятом baseline `3c52e36` (`TASK 2.3.2`). Код приложения, миграции БД, зависимости, контракты и runtime-конфигурации НЕ изменялись. Решения `OD-006`, `OD-008` и `OD-014` остаются `OPEN`.*

### Добавлено (Added — Documentation Only)
- **[47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md](./47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md):** сквозная архитектура инжестинга, матрица ответственности, критические находки кода (коллизия raw vs Parquet `file_size_bytes`/`sha256`, разрыв `converting -> profiling -> ready`, изоляция `taskiq_worker` от PG/FS, отсутствие DLQ в `outbox_events`, ограничения `AuditAction`/`metadata`), границы безопасности `TB-0`–`TB-5`, план аддитивной миграции `0011`, оценка зависимостей, 9 событий/метрик наблюдаемости, реестр решений `ING-DEC-01`–`ING-DEC-06` и разбивка `TASK 2.4.1`–`2.4.6`.
- **[48_DATASET_INGESTION_EVENT_CONTRACTS.md](./48_DATASET_INGESTION_EVENT_CONTRACTS.md):** контракт `dataset.ingestion.requested` v1.0 (совместимый с `outbox_transport_envelope.v1.json`), `idempotency_key`, пропагация `correlation_id`, статическая запись `EVENT_TYPE_ROUTES`, спецификация Internal Ingestion Control & Artifact API (Option A), sequence-диаграммы.
- **[49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md):** матрица 10 обязательных сценариев отказа, согласование 3 слоёв retry/backoff (Outbox / Redis PEL `XAUTOCLAIM` / Worker), lease fencing, DLQ, защита от потери ссылки `pending_parquet_storage_key` при повторе, восстановление после рестартов и карта владения транзакциями.
- Обновлена навигация и актуальный статус в `README.md` (синхронизирован `TASK 2.3.2`, зафиксирован `DESIGN-ONLY` статус `TASK 2.4.0`).

### Вне области
- Реализация `TASK 2.4.1`–`2.4.6`, изменение миграций/зависимостей/runtime-конфигов, XLSX (`OD-008`), Data Profiling, production DuckDB (`SEC-028`), Frontend UI, LLM/AI.

---

## `[0.2.0-dev-phase2 — TASK 2.3.2]` — 2027-01-02 (TASK 2.3.2 — Final Config Validation Hardening)

> *Исправлен последний дефект валидации конфигурации в `packages/tabular_processing/src/tabular_processing/models.py`: не-ASCII символы в `quote_char` и `escape_char` теперь отклоняются на этапе создания `CsvProcessingOptions` с `ProcessingConfigInvalidError`.*

### Исправлено (Fixed)
- **`CsvProcessingOptions` (`models.py`):** `quote_char` и `escape_char` теперь должны быть одиночными печатными ASCII-символами (`isascii()`, `0x20 <= ord < 0x7f`) либо `None`; исключено попадание `UnicodeEncodeError` из `_build_special_chars_re()`.
- **Тесты (`test_limits.py`):** добавлены параметризованные проверки для `"é"`, `"§"`, `"😀"` (вне BMP), управляющих символов (`\x00`, `\x1f`, `\x7f`), валидных ASCII-символов и `None`.

---

## `[0.2.0-dev-phase2 — TASK 2.3.1]` — 2027-01-02 (TASK 2.3.1 — Independent Audit Remediation)

> *Устранены 3 замечания независимого аудита TASK 2.3 (`2307a1f`): блокер определения `header_only` при коротких чтениях/границах буфера, строгая типизированная валидация конфигурации и пред-аллокационная потоковая защита размера CSV-полей.*

### Исправлено и усилено (Fixed / Hardened)
- **Header-only detection (`csv_processor.py`):** `_read_and_validate_prefix()` теперь отличает реальный EOF от короткого чтения (`source.read() == b""`), склеивает разделённые BOM и `CRLF`, учитывает все байты против `max_input_bytes`, финализирует UTF-8 декодер при EOF и не отбрасывает данные после заголовка на границе буфера.
- **Строгая валидация конфигурации (`limits.py`, `models.py`, `schema.py`, `csv_processor.py`, `parquet_processor.py`):** явные проверки типов (запрет `bool` вместо `int`, проверка `parquet_row_group_size`, коллизий `delimiter`/`quote_char`/`escape_char`, `null_values`, `column_types`, `options`, `limits`) с единообразным `ProcessingConfigInvalidError`.
- **Потоковая защита размера CSV-полей (`csv_processor.py`):** `_StrictUtf8BoundedStream._scan_chunk()` на regex проверяет `max_csv_field_bytes`, незакрытые кавычки на EOF и запрещённые `\n`/`\r` **до** материализации Arrow `RecordBatch`.
- **Тесты:** расширены `tests/unit/test_csv_processor.py` и `tests/unit/test_limits.py` (короткие чтения, точная граница буфера, усечённый UTF-8, `max_input_bytes` после заголовка, `max_csv_field_bytes` до батча, `escape_char`/quoting, `max_parquet_output_bytes`, параметризованные невалидные конфиги).
- **Документация:** обновлены [46_CSV_PARQUET_PROCESSING_ENGINE.md](./46_CSV_PARQUET_PROCESSING_ENGINE.md), `README.md` и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.3]` — 2027-01-02 (TASK 2.3 — CSV / Parquet Processing Engine)

> *Реализована изолированная переиспользуемая библиотека **`packages/tabular_processing/`** (`pyarrow==27.0.0`, без миграций БД и без интеграции в async ingestion — TASK 2.4 не начата). TASK 2.1 и TASK 2.2 приняты (`dc0af40`).*

### Добавлено (Added)
- **Пакет `packages/tabular_processing/`:** `errors.py` (`ProcessingErrorCode`, 18 кодов), `limits.py` (`ProcessingLimits`), `models.py` (`CsvProcessingOptions`, `ProcessingResult`, `ProcessingStats`, `ColumnSchema`), `schema.py` (allowlist плоских типов Arrow, отказ nested/extension типов вкл. `ARROW:extension:name`, канонический `schema_json`), `csv_processor.py` (`pyarrow.csv.open_csv`, строгий UTF-8 + BOM + потоковый контроль кавычек, инкрементальный `ParquetWriter` `zstd`/`2.6`), `parquet_processor.py` (preflight + полный проход `iter_batches`, `page_checksum_verification=True`, Thrift/depth-лимиты), `processor.py`.
- **Тесты:** 55 unit/integration/streaming/security тестов (`pytest`), AST-проверка границ импортов.
- **CI:** добавлен 8-й обязательный job `Tabular Processing Engine` (`tabular-processing`) в `.github/workflows/ci.yml` и подключён в `CI Required Checks`.
- **Документация:** создан [46_CSV_PARQUET_PROCESSING_ENGINE.md](./46_CSV_PARQUET_PROCESSING_ENGINE.md), обновлены `README.md` и `docs/13_CHANGELOG.md`.

### Вне области
- Taskiq ingestion (TASK 2.4), XLSX (`OD-008` `OPEN`), Profiling, Data Quality, production DuckDB (`SEC-028`), Dataset list/search/preview/delete API, Frontend UI, LLM/AI.

---

## `[0.2.0-dev-phase2 — TASK 2.2 remediation round 3]` — 2027-01-02 (TASK 2.2 — Round 3 Hardening)

> *Устранены 3 оставшихся замечания P2 третьего ревью TASK 2.2 (`0dbf921`): кросс-валидация интервала продления аренды, защита активных `in_progress`-попыток при сверке и согласованная политика `pending_object_key` для `downgrade()` на реальных завершённых загрузках.*

### Исправлено и усилено (Fixed / Hardened)
- **Валидация аренды (`bootstrap/config.py`, `upload_service.py`):** добавлен `@model_validator` — при явном `UPLOAD_LEASE_RENEW_INTERVAL_SECONDS` требуется `<= UPLOAD_IDEMPOTENCY_STALE_SECONDS / 2` (например, `TTL=30s` + `interval=300s` отклоняется); добавлен защитный потолок в `_lease_renew_interval_seconds()`.
- **Защита активных попыток в `reconcile_reservation()` / `reconcile_attempt()` (`upload_service.py`):** активный `in_progress` (`expires_at > now`) без `DatasetVersion` больше **не** очищается и возвращает `("active", None)`; добавлены проверка `expected_sha256`/`expected_size_bytes` и опциональный fencing-параметр `expected_reservation_token` (`"fencing_mismatch"`).
- **Согласованная политика `mark_completed()` / `downgrade()` (`idempotency.py`):** после записи `DatasetVersion.raw_storage_key` `mark_completed()` атомарно очищает `pending_object_key = NULL`; реальные завершённые keyed-загрузки проходят `0010→0009→0008` чисто, тогда как unkeyed-загрузки намеренно блокируют `0010→0009` до архивации оператором.
- **Тесты:** добавлены `test_lease_renewal_cross_field_validation` (`test_upload_unit.py`), `test_heartbeat_extends_db_expires_at_and_blocks_reclaim`, `test_reconcile_respects_lease_expiry_and_fencing`, `test_migration_downgrade_with_real_completed_uploads` (`test_upload_integration.py`).
- **Документация:** обновлены [45_SECURE_UPLOAD_API_IMPLEMENTATION.md](./45_SECURE_UPLOAD_API_IMPLEMENTATION.md), `README.md` и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.2 remediation round 2]` — 2027-01-02 (TASK 2.2 — Round 2 Hardening)

> *Устранены 5 замечаний (3×P1, 2×P2) второго независимого ревью TASK 2.2 (`9896045`): обход pre-parse admission по невалидному `dataset_id`, гонка верификатора амбивалентного `COMMIT`, долговечное восстановление unkeyed-загрузок (аддитивная миграция `0010_upload_recovery_attempts`), продление аренды с fencing-токеном и безопасный отказ `downgrade()` в `0009`/`0010`.*

### Исправлено и усилено (Fixed / Hardened)
- **Pre-parse admission (`upload_middleware.py`):** `_UPLOAD_PATH_RE` расширен на любой сегмент `[^/]+` и опциональный trailing slash (`^/api/v1/datasets/(?:uploads|[^/]+/versions/uploads)/?$`), исключая обход `GlobalUploadAdmissionGuard` через `not-a-uuid` / неканонический UUID.
- **Гонка верификатора `COMMIT` (`upload_service.py`):** `_verify_commit_outcome_after_exception()` сначала задаёт `SET LOCAL lock_timeout` (`UPLOAD_VERIFY_LOCK_TIMEOUT_MS=5000`) и захватывает `SELECT ... FOR UPDATE` на строке резервации, ожидая завершения TX3 до проверки `dataset_versions`. При `lock_timeout`, потере fencing-токена или недоступности БД объект сохраняется (`503 UPLOAD_COMMIT_UNCERTAIN`).
- **Долговечные unkeyed-попытки (`0010_upload_recovery_attempts`, `idempotency.py`, `upload_service.py`):** добавлен `is_client_idempotent`, `idempotency_key` стал nullable с CHECK-инвариантом; каждая загрузка без заголовка получает внутреннюю долговечную запись и `pending_object_key` до `put_object()`; добавлен `reconcile_attempt(workspace_id, attempt_id)`.
- **Продление аренды (`upload_service.py`, `config.py`):** добавлен `_lease_heartbeat_loop` с атомарным `renew_lease()` (проверка `reservation_token` и `status='in_progress'`); при потере токена поток отменяется безопасно без перезаписи нового владельца.
- **Безопасный `downgrade()` (`0009` и `0010`):** вместо тихого `DELETE` миграции проверяют наличие активных/неразрешённых/unkeyed записей и прерываются с понятным `RuntimeError`.
- **Тесты:** добавлены регрессионные тесты по всем 5 пунктам в `test_upload_body_limits.py` и `test_upload_integration.py` (реальный TX3-lock wait на PostgreSQL, unkeyed recovery, lease renewal & fencing, безопасный downgrade).
- **Документация:** обновлены [45_SECURE_UPLOAD_API_IMPLEMENTATION.md](./45_SECURE_UPLOAD_API_IMPLEMENTATION.md), `README.md` и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.2 remediation]` — 2027-01-02 (TASK 2.2 — Independent Review Remediation)

> *Устранены 3 замечания P1 независимого ревью TASK 2.2 (`37c9b51`): реальная pre-parse защита multipart-тела, двухэтапные долговечные резервации идемпотентности (аддитивная миграция `0009_harden_upload_idempotency`) и безопасная обработка неопределённого `COMMIT`.*

### Исправлено и усилено (Fixed / Hardened)
- **Защита тела `multipart/form-data` до парсинга:** удалён запаздывающий `Depends(_enforce_content_length_precheck)`; добавлена фабрика `create_datasets_router(settings)` с нативными параметрами FastAPI `0.170.9` (`max_body_size` и строгие `form_limits`: `max_files=1`, `max_fields=3|0`, `max_part_size=upload_max_field_size_bytes`); добавлен минимальный `UploadAdmissionMiddleware` (`GlobalUploadAdmissionGuard`, отклонение битого/превышающего `Content-Length` с 0 прочитанных байт и единый JSON `413 UPLOAD_TOO_LARGE`).
- **Двухэтапная долговечная идемпотентность (`0009_harden_upload_idempotency`, `0008` не тронута):** Stage-1 короткая транзакция коммитит `in_progress` + `pre_stream_fingerprint` + fencing `reservation_token` до чтения файла; `pending_object_key` коммитится до вызова `StorageBackend.put_object()`; Stage-2 фиксирует `expected_sha256`, `expected_size_bytes` и финальный `request_fingerprint`; повтор `completed` хэшируется без записи дублирующего объекта (`_stream_and_hash_for_replay`).
- **Неопределённый `COMMIT` и восстановление:** добавлен `UploadCommitUncertainError` (`503`); при любом исключении во время `await session.commit()` объект не удаляется вслепую — выполняется проверка через свежую сессию PostgreSQL (`_verify_commit_outcome_after_exception`); `reconcile_reservation()` сохраняет объекты закоммиченных `DatasetVersion` и очищает только неподтверждённые orphan-объекты (при сбое удаления сохраняет `pending_object_key` в `reconciliation_required`).
- **Конфигурация (`bootstrap/config.py`):** добавлены `UPLOAD_MAX_FIELD_SIZE_BYTES` (`16384`) и `UPLOAD_MAX_GLOBAL_CONCURRENT` (`16`).
- **Тесты:** добавлен `tests/unit/test_upload_body_limits.py` (прямые ASGI-тесты лимитов и `bytes_pulled`), расширен `tests/integration/test_upload_integration.py` (миграция `0008→0009→0008→0009`, видимость резервации до публикации, конкурентность, восстановление после сбоев и амбивалентного `COMMIT`).
- **Документация:** исправлен [45_SECURE_UPLOAD_API_IMPLEMENTATION.md](./45_SECURE_UPLOAD_API_IMPLEMENTATION.md), обновлены `README.md` и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.2]` — 2027-01-02 (TASK 2.2 — Secure Dataset Upload API)

> *Реализован безопасный потоковый Upload API для **CSV** и **Apache Parquet** с долговечной идемпотентностью (`0008_create_upload_idempotency`), проверкой сигнатур и компенсирующим удалением объектов хранилища. XLSX исключён (`OD-008` остаётся `OPEN`).*

### Добавлено (Added)
- **API (`modules/datasets/router.py`):** `POST /api/v1/datasets/uploads` и `POST /api/v1/datasets/{dataset_id}/versions/uploads` (`multipart/form-data`, `require_workspace_owner`, ранний `Content-Length` pre-check, безопасный `UploadEnvelope` без `raw_storage_key` и путей ФС).
- **Потоковая загрузка и валидация (`upload_service.py`, `upload_validation.py`):** ограниченный `queue.Queue(maxsize=4)` в `StorageBackend.put_object()`, инкрементальный SHA-256, проверка имени файла, MIME allowlist, префиксная проверка CSV и `PAR1` header/footer проверка Parquet до атомарной публикации `os.link()`, компенсирующее удаление при сбоях БД/конфликтах идемпотентности.
- **Миграция Alembic `0008_create_upload_idempotency`:** таблица `upload_idempotency_keys` (`UNIQUE(workspace_id, user_id, idempotency_key)`, `expires_at` для восстановления после сбоя).
- **Зависимость:** `python-multipart==0.0.37` (для FastAPI `multipart/form-data`).
- **Настройки (`bootstrap/config.py`):** `UPLOAD_MULTIPART_OVERHEAD_BYTES`, `UPLOAD_RATE_LIMIT_WINDOW_SECONDS`, `UPLOAD_RATE_LIMIT_PER_WORKSPACE`, `UPLOAD_IDEMPOTENCY_STALE_SECONDS`, `UPLOAD_MAX_CONCURRENT_PER_WORKSPACE`.
- **Тесты:** `tests/unit/test_upload_unit.py` и `tests/integration/test_upload_integration.py` (PG 18.7 + Redis 8.12.2 + `LocalFilesystemStorageBackend`).
- **Документация:** [45_SECURE_UPLOAD_API_IMPLEMENTATION.md](./45_SECURE_UPLOAD_API_IMPLEMENTATION.md), обновлены `README.md` и `docs/13_CHANGELOG.md`.

### Вне области
- Парсинг CSV/Parquet, XLSX (`OD-008` `OPEN`), Profiling, Data Quality, Taskiq ingest, production DuckDB (`SEC-028`), Dataset Management list/search/preview/delete API, ECharts, Frontend UI, LLM/AI.

---

## `[0.2.0-dev-phase2 — TASK 2.1 remediation]` — 2027-01-02 (TASK 2.1 — Independent Review Remediation)

> *Усиление контракта неизменяемости версий датасетов, блокировок `FOR UPDATE`, проверки обязательных метаданных `READY` и регрессионных тестов транзакций (без изменений миграции `0007` и без начала TASK 2.2).*

### Исправлено и усилено (Fixed / Hardened)
- **`DatasetRepository` (`modules/datasets/repository.py`):** добавлен `get_version_for_update()`; `update_version_processing_state()` теперь запрещает любую модификацию терминальных версий (`READY`, `FAILED`) и проверяет `ALLOWED_VERSION_TRANSITIONS`.
- **`DatasetRegistryService` (`modules/datasets/service.py`):** переходы статуса и продвижение `current_version_id` используют `FOR UPDATE` (порядок `datasets` → `dataset_versions`); переход в `READY` теперь требует полный набор метаданных целостности (`parquet_storage_key`, `sha256`, `file_size_bytes`, `row_count`, `col_count`); явно задокументировано требование `await session.rollback()` у вызывающего кода после `IntegrityError`/`DuplicateVersionNumberError`.
- **Очистка:** удалены лишние пустые `.gitkeep` в `modules/datasets/` и `migrations/versions/`.
- **Тесты:** добавлен `test_version_immutability_integrity_metadata_concurrency_and_tx_rollback` (неизменяемость `READY`/`FAILED`, запрещённые пропуски стадий, неполные метаданные `READY`, конкурентный `set_current_version()`, поведение `PendingRollbackError` → `rollback()`).
- **Документация:** обновлены [44_DATASET_REGISTRY_IMPLEMENTATION.md](./44_DATASET_REGISTRY_IMPLEMENTATION.md) и `docs/13_CHANGELOG.md`.

---

## `[0.2.0-dev-phase2 — TASK 2.1]` — 2027-01-02 (TASK 2.1 — Dataset Registry & Versioning Foundation)

> *Старт **Phase 2 — Core Data Analyst (M1)**: реализована доменная и БД-основа реестра датасетов и неизменяемого версионирования (`MOD-05`, `ADR-008`, миграция `0007_create_dataset_registry`). File Analyst MVP ещё НЕ функционален.*

### Добавлено (Added)
- **Модуль `modules/datasets/`:** `enums.py`, `errors.py`, `models.py` (`Dataset`, `DatasetVersion`), `schemas.py`, `repository.py` (100% workspace-scoped, без commit/rollback), `service.py` (`DatasetRegistryService`, требует `WorkspaceContext`, `FOR UPDATE` сериализация нумерации версий и смены `current_version_id`).
- **Миграция Alembic `0007_create_dataset_registry`:** таблицы `datasets` и `dataset_versions`, составные FK `fk_dataset_versions_dataset_workspace`, `fk_dataset_versions_parent_scope`, `fk_datasets_current_version_scope`, `UNIQUE(dataset_id, version_number)`, частичные уникальные индексы storage keys, обратимый `downgrade()`.
- **Интеграция:** регистрация в `model_registry.py` и обработчик `DatasetError` в `bootstrap/error_handlers.py`.
- **Тесты:** `tests/unit/test_datasets_unit.py` и `tests/integration/test_datasets_integration.py` (PostgreSQL 18), обновлены проверки Alembic head (`0007_create_dataset_registry`).
- **Документация:** [44_DATASET_REGISTRY_IMPLEMENTATION.md](./44_DATASET_REGISTRY_IMPLEMENTATION.md), обновлены `README.md`, `docs/17`, `docs/25`.

### Вне области / Открытые решения
- Upload API, парсеры CSV/Parquet/XLSX (`OD-008` **`OPEN`**), Profiling, Data Quality, Taskiq-задачи, production DuckDB (`SEC-028` не завершён), ECharts, Frontend, LLM, `OD-006`/`OD-014` (`OPEN`).

---

## `[0.1.0-dev-infra — TASK 1.12]` — 2027-01-02 (TASK 1.12 — Phase 1 Final Review & Closeout)

> *Финальный независимый аудит и закрытие **Phase 1 — Architecture & Foundation** (без изменений кода, тестов, зависимостей, миграций или CI).*

### Зафиксированные статусы
- **Phase 1 — Architecture & Foundation:** **`COMPLETED / ACCEPTED`** (0 BLOCKER, 0 P1; принятый финальный CI run `#13` / `53256332211` на коммите `36f64c0`; `313` tracked-файлов, `0` секретов, `0` реальных `.env`, `5` lockfiles, `6` миграций Alembic `0001`–`0006`).
- **Phase 2 — Core Data Analyst (M1):** **`READY TO START`**; реализация **`NOT STARTED`**.
- **Открытые решения сохранены без изменений:** `OD-006` (`OPEN`, Phase 4), `OD-008` (`OPEN`, закрыть до реализации XLSX-парсера в Phase 2), `OD-014` (`OPEN`, Phase 4); `SEC-028` и `MOD-13` **не** завершены / **не** реализованы.
- **Утверждённые решения сохранены:** `OD-001`, `OD-002`, `OD-003`, `OD-004`, `OD-007`, `OD-009`, `OD-012` (`ACCEPTED`).

---

## `[0.1.0-dev-infra — TASK 1.11.1.1]` — 2027-01-02 (TASK 1.11.1.1 — OD-008 Documentation Wording Correction)

> *Документационное уточнение формулировки срока решения `OD-008` в `docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md` (без изменений кода, тестов, зависимостей, CI или архитектуры).*

### Исправлено (Fixed)
- **`docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md`:** уточнено, что `OD-008` (политика импорта многолистовых XLSX) остаётся **`OPEN`** и должна быть закрыта Project Owner **до начала реализации XLSX-парсера в Phase 2** (в соответствии с авторитетным реестром [15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md)).

---

## `[0.1.0-dev-infra — TASK 1.11.1]` — 2027-01-02 (TASK 1.11.1 — Documentation Reconciliation & Trusted Loader Limitations)

> *Документационная ремедиация после независимого ревью TASK 1.11 (код, тесты, зависимости и конфигурации не изменялись).*

### Исправлено и уточнено (Fixed / Clarified)
- **`README.md`:** актуализированы строки `Текущая задача`, `Реализованные фундаменты` (добавлены Base Audit `docs/42` и DuckDB Spike `docs/43`, Option B), разделены уже реализованные фундаменты и ещё не реализованные возможности, обновлена строка Phase 1 (TASK 1.1–1.11.1, Phase 1 **не** закрыта, Phase 2 **не** начата).
- **`docs/43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md`:** добавлены подразделы **`Trusted Loader Memory Characteristics`** (полная буферизация файла в `bytes` + Arrow-таблица, отсутствие ограничения памяти PyArrow через DuckDB `memory_limit`) и **`Filesystem Path Validation and TOCTOU Limitations`** (`O_NOFOLLOW` на финальном `open()` не заменяет descriptor-relative обход родителей; требования `openat`/`O_DIRECTORY`/`fstat()` и различия Linux/Windows), а также зафиксированы статусы `OD-008`, `OD-009`, `SEC-011`.

---

## `[0.1.0-dev-infra — TASK 1.11]` — 2027-01-02 (TASK 1.11 — DuckDB Security Feasibility Spike)

> *Выполнен изолированный технический spike безопасности DuckDB (`ADR-007`) на `duckdb==2.0.1` + `pyarrow==27.0.0` (`Python 3.12.16`); экспериментально подтверждён Option B (trusted PyArrow load + Arrow registration + configuration lockdown).*

### Добавлено (Added)
- **Изолированный spike (`workers/analytics_worker/`):** `src/analytics_worker/spike/{models,trusted_loader,duckdb_lockdown}.py`, `tests/test_duckdb_security_spike.py` (Эксперименты A–E, сравнение Options A/B/C, loopback HTTP, traversal/symlink/cross-workspace/SHA-256).
- **CI (`.github/workflows/ci.yml`):** добавлен обязательный 7-й job **`DuckDB Security Feasibility Spike`** (без PG/Redis/JWT/LLM); проверка границ `compose-validate` переведена на строгий allowlist `{"duckdb", "pyarrow"}` с запретом привилегированных зависимостей.
- **Документация:** создан [43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md](./43_DUCKDB_SECURITY_FEASIBILITY_SPIKE.md), обновлены `workers/analytics_worker/README.md`, `README.md`, `docs/05`, `docs/08`, `docs/20`, `docs/21`.

### Ограничения
- `SEC-028` **не** завершён; production `Analytics Worker`, `SQLGlot` (`SEC-011`) и Upload API не реализованы; `OD-006` остаётся `OPEN`.

---

## `[0.1.0-dev-infra — TASK 1.10.1]` — 2027-01-02 (TASK 1.10.1 — Audit Runtime Role Inheritance & Metadata JSON Hardening)

> *Устранены два замечания независимого ревью TASK 1.10: явное наследование привилегий `ada_audit_writer` (`WITH INHERIT TRUE, SET FALSE`) и запрет неконечных чисел `NaN`/`Infinity`/`-Infinity` в метаданных и канонической JSON-сериализации.*

### Исправлено и усилено (Fixed / Hardened)
- **P1 (`infra/postgres/02_create_audit_writer_role.sql`):** пример выдачи членства обновлён на `GRANT ada_audit_writer TO ada_api_runtime WITH INHERIT TRUE, SET FALSE;` с сохранением `NOINHERIT` на самой runtime-роли. Добавлен интеграционный тест `test_runtime_role_inherits_audit_privileges_and_denies_set_role` с реальным non-owner login-подключением.
- **P2 (`modules/audit/schemas.py`, `modules/audit/hashing.py`):** отклонение `NaN`, `Infinity`, `-Infinity` на уровне входного контракта (`allow_inf_nan=False` + `math.isfinite()`) и защитно в `json.dumps(..., allow_nan=False)`.
- **Документация:** обновлен [42_BASE_AUDIT_IMPLEMENTATION.md](./42_BASE_AUDIT_IMPLEMENTATION.md).

---

## `[0.1.0-dev-infra — TASK 1.10]` — 2027-01-02 (TASK 1.10 — Base Audit Trail Foundation)

> *Реализована базовая основа append-only, hash-chained журнала аудита (`FR-083`, `SEC-019`, `BCM-14`, `MOD-28`) с миграцией `0006_create_audit_events`, триггерами защиты, ролью `ada_audit_writer` и транзакционной интеграцией `auth.*` / `workspace.access.denied`.*

### Добавлено (Added)
- **Модуль `modules/audit/`:** `AuditEvent` (JSONB `metadata`, без FK на `users`/`workspaces`), `AuditStatus`, `AuditAction`, `AuditEventInput` (строгая валидация и фильтрация секретов/PII/IP), `AuditRecorder`, каноническая сериализация SHA-256 (`sha256-v1`), `AuditRepository` (`pg_advisory_xact_lock`), `AuditService`, `get_audit_service()`.
- **Миграция Alembic `0006_create_audit_events`:** таблица, ограничения целостности и размера JSONB (4096 байт), `UNIQUE(chain_scope_key, chain_position)`, индексы, триггеры `BEFORE UPDATE OR DELETE` и `BEFORE TRUNCATE` (`restrict_violation`).
- **DBA-скрипт:** `infra/postgres/02_create_audit_writer_role.sql` (роль `ada_audit_writer` `NOLOGIN`, только `SELECT`/`INSERT`).
- **Интеграция событий:** 7 событий `auth.*` (`AuthService`) и `workspace.access.denied` (`WorkspaceService`) в тех же транзакциях для успешных операций и с явным коммитом для отклонённых/заблокированных событий.
- **Тесты:** `tests/unit/test_audit_unit.py` и `tests/integration/test_audit_integration.py` (триггеры, `SET LOCAL ROLE ada_audit_writer`, конкурентный append без форков, trace ID, отсутствие утечек секретов, выживаемость при удалении user/workspace, откат при сбое аудита).
- **Документация:** [42_BASE_AUDIT_IMPLEMENTATION.md](./42_BASE_AUDIT_IMPLEMENTATION.md), обновлены `docs/17`, `docs/21`, `docs/24`, `docs/25`, `README.md`.

### Примечание о границах
- `AC-FR-083` покрывает фундамент; события `dataset.uploaded`, `dataset.deleted`, `sql.execution.blocked`, `sql.execution.allowed` и Phase 4 функции (`FR-084`, `FR-085`, `FR-093`) отложены.

---

## `[0.1.0-dev-infra — TASK 1.9.1]` — 2027-01-02 (TASK 1.9.1 — Personal Workspace Owner Membership Integrity)

> *Инвариант владения персональным workspace закреплён на уровне PostgreSQL составным внешним ключом `fk_workspace_memberships_workspace_owner` (`0005_enforce_workspace_owner_fk`).*

### Исправлено и усилено (Fixed / Hardened)
- **Миграция Alembic `0005_enforce_workspace_owner_fk`:** перед применением проверяет согласованность всех существующих строк `workspace_memberships` с `workspaces(id, owner_user_id)` (при нарушениях явно падает с `integrity_constraint_violation` без молчаливого изменения данных), добавляет составной FK `fk_workspace_memberships_workspace_owner` (`ON DELETE CASCADE`) и удаляет дублирующие одиночные FK `fk_workspace_memberships_workspace_id_workspaces` и `fk_workspace_memberships_user_id_users`. При `downgrade()` восстанавливает исходные FK ревизии `0004`.
- **ORM-метаданные (`modules/workspaces/models.py`):** модель `WorkspaceMembership` синхронизирована с миграцией `0005`.
- **Тесты:** добавлен регрессионный тест `test_composite_owner_fk_rejects_mismatched_owner_and_preserves_cascades` (сценарий деактивации владельца + попытка вставки чужого `owner`, проверка `pg_constraint`, каскадные удаления, fail-safe отклонение несогласованных исторических строк, downgrade/re-upgrade `0005 ↔ 0004`).
- **Документация:** обновлены [41_PERSONAL_WORKSPACES_AND_AUTHORIZATION.md](./41_PERSONAL_WORKSPACES_AND_AUTHORIZATION.md) и `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.9]` — 2027-01-02 (TASK 1.9 — Personal Workspace, Membership & Authorization Context)

> *Реализована основа персонального workspace, членства и `WorkspaceContext` (`FR-086`, `MOD-29`) с миграцией `0004_workspaces_and_memberships` и атомарной регистрацией.*

### Добавлено (Added)
- **Модуль `modules/workspaces/`:** ORM `Workspace` и `WorkspaceMembership`, `WorkspaceRole.OWNER`, frozen `WorkspaceContext`, `require_workspace_role()`, `WorkspaceRepository`, `WorkspaceProvisioningService`, `WorkspaceService`, `get_current_workspace_context()`, `require_workspace_owner()`, `GET /api/v1/workspaces/current`.
- **Порт DI (`modules/identity/ports.py`):** `PersonalWorkspaceProvisioner` (без импорта `workspaces` из `identity`). `AuthService.register()` атомарно коммитит `User + Workspace + Membership(owner)` в одной транзакции.
- **Миграция Alembic `0004_workspaces_and_memberships`:** таблицы с частичными уникальными индексами (`uq_workspaces_personal_owner`, `uq_workspace_memberships_active_owner`), транзакционный backfill существующих пользователей, обратимый `downgrade()`.
- **Тесты:** `tests/unit/test_workspaces_unit.py` + `tests/integration/test_workspaces_integration.py` (backfill, ограничения БД, rollback, конкурентная регистрация, cross-tenant изоляция, spoofing `X-Workspace-ID`/JWT, fail-closed состояния).
- **Документация:** [41_PERSONAL_WORKSPACES_AND_AUTHORIZATION.md](./41_PERSONAL_WORKSPACES_AND_AUTHORIZATION.md), обновлен `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.8.1]` — 2027-01-02 (TASK 1.8.1 — Authentication Concurrency & Browser Security Hardening)

> *Сериализация мутаций семейств refresh-токенов через `refresh_token_families`, keyed HMAC-SHA256 для Redis rate limiter, фиксация same-origin контракта и актуализация `README.md`.*

### Исправлено и усилено (Fixed / Hardened)
- **Сериализация семейств (`0003_add_refresh_token_families`):** добавлена таблица `refresh_token_families` (с backfill и FK `refresh_tokens.family_id → refresh_token_families.id`). Единый порядок блокировок: чтение `family_id` → `refresh_token_families FOR UPDATE` → `refresh_tokens FOR UPDATE`. Исключена `READ COMMITTED` гонка `RT1 replay` vs `RT2→RT3 rotation` и `logout` vs `RT2→RT3`.
- **Rate limiter (`rate_limit.py`):** переход с plain SHA-256 на **keyed HMAC-SHA256** (`AUTH_RATE_LIMIT_HMAC_KEY`, обязательный в `production`).
- **Детерминированные тесты:** добавлены Scenario A (replay vs rotation с `asyncio.Event`), Scenario B (descendant commit → replay), Scenario C (logout vs rotation), Scenario D (10 смешанных раундов), same-origin production CSRF тест (`https://app.example.com`).
- **Документация:** обновлены `docs/40_AUTHENTICATION_FOUNDATION.md` (same-origin Вариант A, порядок блокировок, HMAC rotation) и `README.md` (устранено устаревшее описание CI и Auth).

---

## `[0.1.0-dev-infra — TASK 1.8]` — 2027-01-02 (TASK 1.8 — Authentication Foundation)

> *Реализован фундамент аутентификации (`BCM-01`, `OD-002` / `ADR-002`) в `apps/api/src/autonomous_data_analyst/modules/identity/` с миграцией `0002_create_identity_auth_tables`.*

### Добавлено (Added)
- **Зависимости (`apps/api`):** `argon2-cffi==25.1.0`, `pyjwt==2.15.1`, `email-validator==2.4.0`.
- **База данных:** ORM `User` (`users`) и `RefreshToken` (`refresh_tokens`), миграция `0002_create_identity_auth_tables` (цепочка от `0001_create_outbox_events`, обратима без затрагивания `outbox_events`).
- **Модуль `identity`:** `Argon2idPasswordHasher` (19 MiB / t=2 / p=1, NFKC, 15..256, `asyncio.to_thread`, dummy verify), `JWTService` (`HS256`, строгие claims, 10 мин TTL), атомарная ротация refresh-токенов (`FOR UPDATE`, SHA-256, replay detection с отзывом семьи), HttpOnly refresh + server-bound CSRF + Origin check, Redis rate limiting (Lua, SHA-256 ключи), `get_current_user` dependency.
- **Эндпоинты:** `POST /api/v1/auth/{register,login,refresh,logout}`, `GET /api/v1/auth/me`.
- **Тесты:** `tests/unit/test_auth_unit.py` + `tests/integration/test_auth_integration.py` (реальные PG 18.7 + Redis 8.12.2, включая конкурентный refresh и replay).
- **Документация:** [40_AUTHENTICATION_FOUNDATION.md](./40_AUTHENTICATION_FOUNDATION.md), обновлены `apps/api/.env.example` и `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.5.1]` — 2027-01-01 (TASK 1.7.5.1 — GitHub Actions Workflow Validation & Security Hardening)

> *Аудит `.github/workflows/ci.yml` официальными `actionlint v1.7.12` и `ShellCheck v0.12.0` (с проверкой SHA-256), YAML 1.2 валидация и изоляция CI Compose.*

### Исправлено и усилено (Fixed / Hardened)
- **Изоляция CI Compose (`infra/docker/compose.ci.yml`):** вынесен одноразовый Compose-файл без фиксированных `name:` / `container_name:`, чтобы `down -v` никогда не затронул dev-тома `ada_postgres_dev_data` / `ada_redis_dev_data`. `compose.dev.yml` не изменялся.
- **Shell (`SC2337`):** убран `pipefail`-гоночный `| grep -qx PONG` в `compose-validate` (заменен на захват `REDIS_PING` и `[ "${REDIS_PING}" = "PONG" ]`).
- **Least privilege & expression hygiene:** добавлено `persist-credentials: false` на все 5 `actions/checkout`; все 7 `${{ ... }}` перенесены из `run:` в `env:`.
- **Документация:** [39_CI_WORKFLOW_SECURITY_AND_VALIDATION.md](./39_CI_WORKFLOW_SECURITY_AND_VALIDATION.md), обновлены `docs/38` и `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.5]` — 2027-01-01 (TASK 1.7.5 — Linux CI Foundation & Automated Integration Testing)

> *Создан GitHub Actions workflow `.github/workflows/ci.yml` для автоматической валидации и интеграционного тестирования на `ubuntu-24.04` (без CD, production deployment и новых бизнес-функций).*

### Добавлено (Added)
- **GitHub Actions CI (`.github/workflows/ci.yml`):** 6 job (`compose-validate`, `api`, `taskiq-worker`, `outbox-dispatcher` с полным E2E `PG → Dispatcher → Redis → Taskiq Worker`, `frontend`, агрегатор `ci-required`), триггеры `pull_request` / `push(main)` / `workflow_dispatch`, `permissions: contents: read`, `concurrency`, pinned 40-символьные SHA для всех 6 actions (`git ls-remote`).
- **Безопасность и изоляция:** эфемерные случайные пароли (`openssl rand -hex 24`, `::add-mask::`, `umask 077`, удаление в `always()`), раздельные `.venv` для `apps/api`, `workers/taskiq_worker` и `workers/outbox_dispatcher`, автоматическая проверка пустого списка `dependencies` у `workers/analytics_worker`, отсутствие `secrets.*` и `pull_request_target`.
- **Отчетность и кэширование:** JUnit XML артефакты (`retention-days: 7`), санитизированные сводки в `$GITHUB_STEP_SUMMARY`, кэши `uv`, `pnpm`, `~/.cache/ms-playwright`.
- **Документация:** [38_LINUX_CI_AND_AUTOMATED_TESTING.md](./38_LINUX_CI_AND_AUTOMATED_TESTING.md), обновлен `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.4.1]` — 2027-01-01 (TASK 1.7.4.1 — Redis Publish Outcome Classification & Retry Hardening)

> *Аудит `redis-py==8.2.1` и консервативное усиление классификации исходов публикации в `TaskiqRedisPublisher` (без новых зависимостей, без изменения схемы БД и без старта бизнес-задач).*

### Исправлено и усилено (Fixed / Hardened)
- **Явное отключение скрытых повторов (`publisher.py`):** `retry_on_timeout=False`, `retry_on_error=[]`, `retry=redis.asyncio.retry.Retry(NoBackoff(), 0)` (без `UserWarning` и без дублирования внутри `redis-py`).
- **Консервативная классификация исходов:** `RedisConnectionError`/`OSError`/`RedisError` после старта `kick()` переведены из `DEFINITE_FAILURE` в **`AMBIGUOUS_FAILURE`**; `AuthenticationError`/`ResponseError` явно классифицируются как **`DEFINITE_FAILURE` (`PUBLISH_REJECTED`)**; `asyncio.CancelledError` логируется как ambiguous и пробрасывается без глотания.
- **Коды ошибок (`retry.py`):** добавлены `PUBLISH_VALIDATION_ERROR`, `PUBLISH_SERIALIZATION_ERROR`, `PUBLISH_REJECTED` (с сохранением обратной совместимости старых кодов).
- **Тесты (`test_publish_outcome_hardening.py`):** 5 новых детерминированных fault-injection тестов (0 retries в пуле, реальный `XADD` + потерянный ответ `ConnectionError`/`TimeoutError`, реальный Redis `WRONGTYPE`, `CancelledError`).
- **Документация:** [37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md](./37_REDIS_PUBLISH_OUTCOME_SEMANTICS.md), обновлены `docs/36` и `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.4]` — 2027-01-01 (TASK 1.7.4 — Outbox Dispatcher: Redis Stream Publishing & At-Least-Once Handoff)

> *Подключен Redis Stream транспорт к `workers/outbox_dispatcher/` и добавлена инфраструктурная проба `platform.transport_probe` в `workers/taskiq_worker/`. **Бизнес-задачи, `failed_jobs`/DLQ и Analytics Worker НЕ реализованы.***

### Добавлено (Added)
- **Канонический контракт:** `packages/contracts/schemas/outbox_transport_envelope.v1.json` и `examples/outbox_transport_envelope.v1.example.json`.
- **Dispatcher (`workers/outbox_dispatcher/`):** зависимости `taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`; модули `routing.py`, `transport.py`, `publisher.py` (`RedisStreamBroker.kick()` + `JSONFormatter`, `PUBLISHED`/`DEFINITE_FAILURE`/`AMBIGUOUS_FAILURE`), `runner.py` (batch heartbeat + graceful shutdown), `__main__.py` (`python -m outbox_dispatcher`).
- **Repository (`repository.py`):** fenced `mark_published()` и `renew_lease()` (без воскрешения протухших аренд).
- **Taskiq Worker (`tasks/diagnostics.py`):** инфраструктурная задача `platform.transport_probe` (`TransportEnvelopeV1`, без БД/Storage/LLM).
- **E2E и failure-injection тесты:** `workers/outbox_dispatcher/tests/integration/test_outbox_e2e_redis.py` (PG → Dispatcher subprocess → Redis → Taskiq Worker subprocess, Redis unavailable, unsupported event type, PG failure after Redis accept → duplicate `outbox_event_id`, lost lease fencing, active batch lease renewal).
- **Документация:** [36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md](./36_OUTBOX_REDIS_PUBLISHING_AND_AT_LEAST_ONCE_HANDOFF.md).

### Изменено (Changed)
- `workers/taskiq_worker/src/taskiq_worker/broker.py`: исправлен дефолт `PickleSerializer` в `RedisAsyncResultBackend` → явный **`JSONSerializer()`** (строгий JSON по `ADR-003`).
- `infra/postgres/01_create_outbox_dispatcher_role.sql`: добавлено ровно одно право `UPDATE (published_at)`.
- `workers/outbox_dispatcher/{pyproject.toml,uv.lock,.env.example,README.md}`, `docs/35`, `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.3]` — 2027-01-01 (TASK 1.7.3 — Outbox Dispatcher: Claim & Lease Engine)

> *Реализован независимый пакет `workers/outbox_dispatcher/` (PostgreSQL `FOR UPDATE SKIP LOCKED`, аренда с UUID-токеном, fencing, retry backoff, ограниченная роль БД). **Публикация в Redis / Taskiq и обновление `published_at` НЕ реализованы (ожидают TASK 1.7.4).***

### Добавлено (Added)
- **Независимый пакет (`workers/outbox_dispatcher/`):** `pyproject.toml`, `uv.lock`, `.env.example`, `README.md`, `src/outbox_dispatcher/{__init__,settings,logging_config,database,errors,retry,models,repository}.py` (`sqlalchemy==2.1.10`, `psycopg[binary]==3.3.11`, без Redis/Taskiq/FastAPI).
- **SQL-роль наименьших привилегий:** `infra/postgres/01_create_outbox_dispatcher_role.sql` (`ada_outbox_dispatcher`, `SELECT` + `UPDATE` только 6 колонок доставки, без паролей).
- **Тесты (`workers/outbox_dispatcher/tests/`):** `test_dispatcher_unit.py` (4) + `test_dispatcher_concurrency.py` (4 real-PG теста, включая 2 независимых OS-процесса `10+10=20`, over-provisioned workers, expired lease + stale fencing + retry, проверка ограниченной роли БД).
- **Документация:** [35_OUTBOX_DISPATCHER_CLAIM_AND_LEASE_ENGINE.md](./35_OUTBOX_DISPATCHER_CLAIM_AND_LEASE_ENGINE.md), обновлен `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.2.1]` — 2027-01-01 (TASK 1.7.2.1 — Outbox Idempotency & Transaction Safety Hardening)

> *Усиление контракта дубликатов и неизменяемости `OutboxEvent` (без изменения схемы/миграции `0001_create_outbox_events` и без старта TASK 1.7.3).*

### Изменено и усилено (Changed / Hardened)
- **`OutboxProducer.append_event(session, event)`:** удалены `OutboxDuplicateStrategy` и `RETURN_EXISTING` (устранен риск тихого коммита бизнес-изменения без нового Outbox-события). Любой дубликат `idempotency_key` теперь всегда поднимает `DuplicateOutboxEventError` (независимо от совпадения payload/метаданных).
- **Неизменяемость (`models.py`, `errors.py`):** добавлен ORM-хук `before_update`, запрещающий изменение 9 полей идентичности/содержимого (`OutboxEventImmutableError`) при сохранении изменяемости 7 полей доставки.
- **Тесты:** добавлены проверки всех 6 вариантов дубликатов/mismatch, конкурентный тест 2 бизнес-транзакций через `asyncio.Barrier(2)`, проверка `pg_indexes` для частичного уникального индекса, тест неизменяемости и изменяемости полей доставки.
- **Документация:** [34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md](./34_OUTBOX_IDEMPOTENCY_AND_TRANSACTION_SAFETY.md), обновлены `docs/33` и `README.md`.

---

## `[0.1.0-dev-infra — TASK 1.7.2]` — 2027-01-01 (TASK 1.7.2 — Transactional Outbox: Schema & Producer)

> *Реализованы таблица `outbox_events`, Alembic-миграция `0001_create_outbox_events`, контракт `OutboxEventEnvelope` и транзакционный `OutboxProducer`. **Outbox Dispatcher, публикация в Redis, `failed_jobs`/DLQ и бизнес-задачи НЕ реализованы.***

### Добавлено (Added)
- **Outbox (`apps/api/src/autonomous_data_analyst/infrastructure/outbox/`):** `errors.py`, `envelope.py` (frozen Pydantic v2, строгий JSON, лимит 64 KiB / глубина 8), `models.py` (`OutboxEvent`, PG `UUID`/`JSONB`/`TIMESTAMPTZ`, 7 check constraints, 4 индекса), `producer.py` (`OutboxProducer.append_event`, `INSERT ... ON CONFLICT DO NOTHING` в caller-owned `AsyncSession`).
- **Alembic-миграция:** `apps/api/migrations/versions/0001_create_outbox_events.py` (реверсивная, без `create_all()`).
- **Регистрация модели:** `infrastructure/database/model_registry.py` (явный импорт `OutboxEvent`).
- **Тесты:** `tests/unit/test_outbox_envelope_and_unit.py` (22 теста) и `tests/integration/test_outbox_integration.py` (4 real-PG теста: миграция up/down/up + инспекция, атомарный commit/rollback + изоляция видимости, конкурентная идемпотентность 5× `asyncio.gather` + NULL-ключи, check constraints + санитизация ошибок).
- **Документация:** [33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md](./33_TRANSACTIONAL_OUTBOX_SCHEMA_AND_PRODUCER.md), обновлен `README.md`.

### Изменено (Changed)
- `apps/api/tests/unit/test_alembic_config.py`: проверка head `0001_create_outbox_events` и регистрации `outbox_events` в `MetaData`.

---

## `[0.1.0-dev-infra — TASK 1.7.1.1]` — 2027-01-01 (TASK 1.7.1.1 — Redis Stream Recovery Pagination & PEL Integrity)

> *Усиление пагинации `XAUTOCLAIM` и целостности PEL в `ReliableRedisStreamBroker` без новых зависимостей и без старта `Transactional Outbox`.*

### Исправлено и усилено (Fixed / Hardened)
- **Пагинация курсора (`broker.py`):** общий курсор `autoclaim_cursor:{group}:{stream}` (TTL `3600s`) читается/обновляется под `autoclaim`-блокировкой, не продвигается при `RedisError`/невалидном ответе и удаляется при wrap-around на `"0-0"` (устранено голодание PEL при `>1000` свежих записей).
- **Удаленные записи PEL (`result[2]`):** логирование `pending_entries_deleted_in_stream` (без избыточных `XACK`).
- **Инвариант таймаутов (`settings.py`):** `REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS >= REDIS_SOCKET_TIMEOUT_SECONDS`.
- **Тесты (`test_recovery_pagination_and_pel.py`):** 4 новых теста (1150-записный PEL, `XDEL` без лишнего `XACK`, сохранение курсора при ошибках, битая запись без `b"data"`); всего **16** тестов в воркере и **87** в API.
- **Документация:** [32_TASKIQ_DELIVERY_SEMANTICS.md](./32_TASKIQ_DELIVERY_SEMANTICS.md).

---

## `[0.1.0-dev-infra — TASK 1.7.1]` — 2027-01-01 (TASK 1.7.1 — Taskiq Delivery Semantics Audit & Hardening)

> *Аудит исходного кода установленных `taskiq==0.13.0` и `taskiq-redis==1.2.4` и узкое исправление `RedisStreamBroker` без monkeypatching, без новых зависимостей и без старта `Transactional Outbox`.*

### Исправлено и усилено (Fixed / Hardened)
- **`ReliableRedisStreamBroker` (`workers/taskiq_worker/src/taskiq_worker/broker.py`):**
  - Исправлено голодание `XAUTOCLAIM` при пустом `XREADGROUP` (восстановление теперь выполняется периодически и **без** прихода новых сообщений).
  - Убран небезопасный `pipe.lock()` с `unacknowledged_lock_timeout=None` → неблокирующий `lock` с конечным TTL (`30s`), удерживаемый только на время `XAUTOCLAIM`.
  - Безопасная обработка `XDEL`/trimmed записей (`msg is None` или нет `b"data"`).
  - Явная политика `REDIS_CONSUMER_GROUP_START_ID="0"` (сообщения до первого создания группы не теряются; существующие группы не сбрасываются).
- **Конфигурация (`settings.py`, `.env.example`):** добавлены `REDIS_CONSUMER_GROUP_START_ID`, `REDIS_PENDING_IDLE_TIMEOUT_MS`, `REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS`, `REDIS_UNACKED_BATCH_SIZE`, `REDIS_RECOVERY_INTERVAL_SECONDS`.
- **Тесты (`workers/taskiq_worker/tests/integration/test_delivery_semantics.py`):** 7 новых real-Redis интеграционных/subprocess тестов (падение до ACK без 2-го сообщения, позиция `"0"`, дубль на долгой задаче, истечение lock + 2 воркера, одиночное сообщение + exception ACK, graceful shutdown, обрыв Redis).
- **Документация:** [32_TASKIQ_DELIVERY_SEMANTICS.md](./32_TASKIQ_DELIVERY_SEMANTICS.md), обновлен `README.md`.

---

## `[0.1.0-dev-infra]` — 2027-01-01 (TASK 1.7 — Development Infrastructure: Docker Compose, Redis & Taskiq Worker)

> *Реализована локальная инфраструктура разработки: `compose.dev.yml`, менеджер Redis в API (с проверкой в `/health/ready`) и независимый `workers/taskiq_worker/` с диагностической задачей `platform.ping`. **`Transactional Outbox`, бизнес-задачи, Auth, Dataset Upload и изменения `analytics_worker`/Frontend НЕ вносились.***

### Добавлено (Added)
- **Docker Compose (`infra/docker/compose.dev.yml`):** `postgres:18.7-alpine` (volume на `/var/lib/postgresql`), `redis:8.12.2-alpine` (`requirepass`, AOF, `FLUSHALL`/`FLUSHDB` отключены, `REDISCLI_AUTH` healthcheck), сеть `ada_dev_internal`, бинд строго на `127.0.0.1`.
- **Redis в API (`apps/api/src/autonomous_data_analyst/infrastructure/redis/`):** прямая зависимость `redis==8.2.1`, `RedisManager` (`aclose()` в `lifespan`), `check_redis_health()` с bounded timeout, `redact_redis_url()`.
- **Независимый воркер (`workers/taskiq_worker/`):** собственные `pyproject.toml`, `uv.lock`, `.venv` (`taskiq==0.13.0`, `taskiq-redis==1.2.4`, `redis==8.2.1`, без `FastAPI`/`taskiq-fastapi`), `RedisStreamBroker` + диагностическая задача `platform.ping`.
- **Тесты:** `apps/api/tests/{unit/test_redis_unit.py,integration/test_redis_integration.py}` (всего **87 passed**); `workers/taskiq_worker/tests/{unit/test_worker_unit.py,integration/test_worker_e2e.py}` (**5 passed**, включая реальный subprocess E2E с Redis Stream).
- **Документация:** [31_DEVELOPMENT_INFRASTRUCTURE.md](./31_DEVELOPMENT_INFRASTRUCTURE.md), обновлены `workers/taskiq_worker/README.md`, `README.md`.

### Изменено (Changed)
- `apps/api/src/autonomous_data_analyst/bootstrap/{config,app,health}.py`: `REDIS_URL` (`SecretStr`), жизненный цикл `RedisManager`, `/health/ready` требует `database == "ok"` **и** `redis == "ok"` (`/health/live` остается независимым).
- `.env.example`, `apps/api/.env.example`, `workers/taskiq_worker/.env.example`.
- `apps/api/tests/integration/test_database_integration.py`: обновлена проверка PG-only readiness (`503`, когда Redis не настроен).

---

## `[0.1.0-storage-foundation — TASK 1.6.1]` — 2027-01-01 (TASK 1.6.1 — Storage Security & Cross-Process Cleanup Hardening)

> *Фокусное усиление безопасности и межпроцессной очистки локального хранилища (без новых зависимостей, без изменения контрактов и без старта TASK 1.7).*

### Исправлено и усилено (Fixed / Hardened)
- **Межпроцессная блокировка (`local_filesystem.py`):** OS-блокировка на дескрипторе `.ada.tmp` (`fcntl.flock` на POSIX, `msvcrt.locking` на Windows; fail-closed на неизвестной ОС), удерживаемая **включая `os.link()`** (устранено окно между закрытием дескриптора и публикацией).
- **Очистка `cleanup_stale_temp_files()`:** `O_NOFOLLOW` open → non-blocking lock → `os.fstat(fd)` (`S_ISREG` + `st_mtime`), unlink под `flock` на POSIX и безопасный unlink после закрытия на Windows (`PermissionError` → `skipped_active`).
- **Битые symlink в `__init__`:** заменены проверки `.exists() and _is_reparse_or_symlink(...)` на безусловный `_is_reparse_or_symlink(...)`.
- **Документация контракта (`ports/storage.py`):** явно описана семантика целостности `open_read()` и `iter_chunks()` (вкл. частичное чтение и закрытие).
- **Тесты (8 новых, всего 80):** `tests/integration/test_storage_hardening.py` (реальные subprocess-тесты активных `nonempty`/`empty` писателей, crashed writer, частичного/закрытого `iter_chunks`, post-commit unlink failure, lock fail-closed, dangling symlink).
- **Документация:** [30_STORAGE_SECURITY_HARDENING.md](./30_STORAGE_SECURITY_HARDENING.md), обновлен `README.md`.

---

## `[0.1.0-storage-foundation]` — 2027-01-01 (TASK 1.6 — Storage Infrastructure Implementation)

> *Реализована только инфраструктура объектного хранения (`StorageBackend` + `LocalFilesystemStorageBackend`, stdlib Python 3.12+). Upload API, парсинг CSV/XLSX/Parquet, таблицы метаданных БД, S3-адаптер, MinIO и изменения Frontend/`analytics_worker` **не** вносились.*

### Добавлено (Added)
- **Порт (`apps/api/src/autonomous_data_analyst/ports/storage.py`):** `@runtime_checkable` `StorageBackend`, непрозрачный UUID `StorageObjectKey`, `StorageObjectMetadata`, `StorageCleanupResult`, иерархия безопасных `StorageError`.
- **Локальный адаптер (`apps/api/src/autonomous_data_analyst/infrastructure/storage/`):** `LocalFilesystemStorageBackend` (`errors.py`, `models.py`, `integrity.py`, `local_filesystem.py`, `__init__.py` с `create_storage_backend()` и `get_storage_backend()`).
  - Атомарная запись в той же директории (`.ada.tmp` → `fsync` → эксклюзивный `os.link()` без перезаписи → `unlink` → POSIX dir `fsync`).
  - Потоковое чтение/запись по `STORAGE_CHUNK_SIZE_BYTES`, инкрементальный SHA-256 (`hmac.compare_digest`), лимит размера объекта.
  - Защита от path traversal, symlink/junction и утечки физических путей; безопасная очистка только просроченных неактивных `.ada.tmp`.
- **Тесты (30 новых, всего 72):** `tests/unit/test_storage_contracts_and_config.py` (22), `tests/integration/test_storage_local_filesystem.py` (8).
- **Документация:** [29_STORAGE_FOUNDATION_IMPLEMENTATION.md](./29_STORAGE_FOUNDATION_IMPLEMENTATION.md).

### Изменено (Changed)
- `bootstrap/config.py`: добавлены `STORAGE_BACKEND`, `STORAGE_LOCAL_ROOT`, `STORAGE_MAX_OBJECT_SIZE_BYTES`, `STORAGE_TEMP_TTL_SECONDS`, `STORAGE_CHUNK_SIZE_BYTES` с проверкой запрещенных путей.
- `bootstrap/app.py`: ленивая регистрация `app.state.storage_backend` без создания директорий и без удаления файлов при старте.
- `apps/api/.env.example`, `README.md`.

### Сохранено без изменений (Preserved)
- Схемы БД, PostgreSQL-интеграция, `apps/web/`, `workers/analytics_worker/` не изменялись.

---

## `[0.1.0-db-foundation — TASK 1.5.1]` — 2027-01-01 (TASK 1.5.1 — PostgreSQL API Runtime Compatibility & Timeout Verification)

> *Верификация runtime-совместимости API с реальным PostgreSQL `18.7-alpine` на Windows. Исходный код приложения, схемы БД и зависимости **не** изменялись (глобальная `WindowsSelectorEventLoopPolicy` сознательно не вводилась).*

### Проверено (Verified)
- **Причина несовместимости single-process на Windows (`Uvicorn 0.58.0`):** `asyncio_loop_factory(use_subprocess=False)` возвращает `ProactorEventLoop`, отклоняемый `Psycopg 3.3.11` (`InterfaceError`, `/health/ready` → `503`, `0` PG backends). При `--reload` (`use_subprocess=True`) выбирается `SelectorEventLoop` — `/health/ready` → `200 OK` с переиспользованием `1` PG backend.
- **Graceful shutdown:** подтверждено через `CTRL_BREAK_EVENT` на обоих режимах (`forced=False`, `app_shutdown=True`, `0` PG backends после остановки `--reload`, без утечек пароля в ответах и логах).
- **`DB_STATEMENT_TIMEOUT_MS`:** `15000` → `15s`; `1000` → `pg_sleep(0.2)` OK (`206ms`), `pg_sleep(3)` отменен `QueryCanceled` (`1003ms`), последующий `SELECT 1` успешен.
- **Границы пула и очистка сессий:** `5×` ошибок `SELECT 1 / 0` → `checkedout=0`; `pool_size=2, max_overflow=1` → 4-е соединение получает `TimeoutError`.

### Изменено (Changed)
- `docs/28_DATABASE_FOUNDATION_IMPLEMENTATION.md`: добавлен раздел 7 с матрицей Windows Uvicorn runtime, проверкой `statement_timeout`, пула и рекомендованной командой разработки (`--reload`).
- `README.md`: добавлено примечание об обязательности `--reload` на Windows при работе с PostgreSQL.

---

## `[0.1.0-db-foundation]` — 2027-01-01 (TASK 1.5 — PostgreSQL Database Foundation Implementation)

> *Реализован только фундамент БД (`PostgreSQL 18.x`, `SQLAlchemy 2.1`, `Psycopg 3`, `Alembic`). Доменные ORM-модели, миграции схем, Auth, Redis, Taskiq, StorageBackend, DuckDB, Frontend и Docker Compose **не** вносились.*

### Добавлено (Added)
- **Зависимости `apps/api/`:** `sqlalchemy[asyncio]==2.1.10` (`greenlet==3.5.6`), `psycopg[binary]==3.3.11`, `alembic==1.20.1` (зафиксировано в `apps/api/uv.lock`).
- **Инфраструктура БД (`apps/api/src/autonomous_data_analyst/infrastructure/database/`):** `base.py`, `engine.py`, `session.py`, `dependencies.py`, `health.py`, `model_registry.py`.
- **Alembic:** `apps/api/alembic.ini` (без URL), `migrations/env.py` (async + `compare_type=True` + Windows `SelectorEventLoop`), `migrations/script.py.mako`, пустой `migrations/versions/.gitkeep`.
- **Тесты (16 новых, всего 42):** `test_database_unit.py` (10), `test_alembic_config.py` (2), `test_database_integration.py` (4 — проверены против реального временного `postgres:18.7-alpine`).
- **Документация:** [28_DATABASE_FOUNDATION_IMPLEMENTATION.md](./28_DATABASE_FOUNDATION_IMPLEMENTATION.md).

### Изменено (Changed)
- `bootstrap/config.py`: добавлены `DATABASE_URL` (`SecretStr`, строгая проверка `postgresql+psycopg://`) и параметры пула/таймаутов.
- `bootstrap/app.py`: жизненный цикл `DatabaseManager` в `lifespan` с `dispose()` при остановке (без `create_all()`).
- `bootstrap/health.py`: `/health/ready` выполняет реальный `SELECT 1` (`503`, если БД не настроена или недоступна); `/health/live` не зависит от БД.
- `apps/api/.env.example`, `README.md`.

### Сохранено без изменений (Preserved)
- `OD-014` (PostgreSQL RLS) остается **`OPEN`**. Frontend (`apps/web/`) и изоляция `workers/analytics_worker/` не изменялись.

---

## `[0.1.0-web-foundation]` — 2027-01-01 (TASK 1.4 — Frontend Foundation Implementation)

> *Реализован только фундамент Frontend (`apps/web/`). Бизнес-логика, Auth, загрузка датасетов, DuckDB, ECharts, AI-чат, изменения Backend и Docker **не** вносились.*

### Добавлено (Added)
- **Корневой pnpm workspace:** `package.json` (`packageManager: pnpm@12.31.0`), единый `pnpm-lock.yaml`, одобрены build-скрипты `@parcel/watcher` и `@swc/core`.
- **Next.js 16 + Tailwind 4 + shadcn/ui:** `next.config.ts`, `postcss.config.mjs`, `eslint.config.mjs`, `components.json`, `src/app/globals.css` (OKLCH light/dark токены), 11 UI-примитивов в `src/components/ui/`.
- **Локализация (`next-intl`, конвенция Next.js 16 `src/proxy.ts`):** `en` (default) и `ru` словари, маршрутизация `/[locale]/{dashboard,datasets,analysis,reports,settings}`, `loading.tsx`, `error.tsx`, `not-found.tsx`.
- **Application Shell и состояния:** `AppShell`, `AppSidebar` (desktop + mobile `Sheet`), `AppTopbar`, `PageHeader`, `LanguageSwitcher`, `ThemeSwitcher`, `ThemeProvider`, `StateViews`.
- **API-клиент:** `src/lib/api/{client,types,index}.ts` (контракт `docs/22`, timeout/abort, `X-Request-Id`), `apps/web/.env.example`.
- **Тесты:** Vitest (`tests/unit/`, 9 тестов) и Playwright Chromium (`tests/e2e/foundation.spec.ts`, 5 тестов).
- **Документация:** [27_FRONTEND_FOUNDATION_IMPLEMENTATION.md](./27_FRONTEND_FOUNDATION_IMPLEMENTATION.md).

### Изменено (Changed)
- Выровнены peer dependencies: `eslint@9.39.5` и `typescript@5.9.3` (`No peer dependency issues found`).
- Заменен `useEffect setMounted` на `useSyncExternalStore` в `ThemeSwitcher.tsx` и `SettingsControls.tsx` (React 19 / ESLint compliance).
- Обновлен `README.md`.

### Сохранено без изменений (Preserved)
- Backend (`apps/api/`), `workers/`, `docs/00`–`26` и все ADR не изменялись.

---

## `[0.1.0-api-foundation — TASK 1.3.1]` — 2027-01-01 (TASK 1.3.1 — Starlette TestClient Deprecation Cleanup)

### Изменено (Changed)
- Добавлен `httpx2==2.18.4` (транзитивно `httpcore2==2.18.4`, `truststore==0.10.5`) в группу `dev` в `apps/api/pyproject.toml` и обновлен `apps/api/uv.lock` (без добавления в runtime dependencies и без обновления FastAPI/Starlette/Pydantic).
- Устранено предупреждение `StarletteDeprecationWarning` при запуске `pytest` (`0 warnings`).
- Обновлен [26_BACKEND_FOUNDATION_IMPLEMENTATION.md](./26_BACKEND_FOUNDATION_IMPLEMENTATION.md).

---

## `[0.1.0-api-foundation]` — 2027-01-01 (TASK 1.3 — Backend Foundation Implementation)

> *Реализован только фундамент FastAPI (`apps/api/`). Бизнес-модули, Auth, PostgreSQL, Redis, Taskiq, DuckDB, LLM, Frontend и Docker **не** реализованы.*

### Добавлено (Added)
- **Backend-фундамент (`apps/api/src/autonomous_data_analyst/`):** `main.py`, `bootstrap/{app,config,logging,middleware,error_handlers,health}.py`, минимальные `shared/__init__.py` и `ports/__init__.py`.
- **Конфигурация и lockfile:** обновлен `apps/api/pyproject.toml` (Hatchling, PEP 621, Ruff, pytest, mypy strict), сгенерирован `apps/api/uv.lock`, добавлен `apps/api/.env.example`.
- **Тесты (26 tests):** `tests/unit/{test_config,test_logging}.py`, `tests/integration/{test_app_and_health,test_middleware_and_errors}.py`.
- **Документация:** [26_BACKEND_FOUNDATION_IMPLEMENTATION.md](./26_BACKEND_FOUNDATION_IMPLEMENTATION.md).

### Изменено (Changed)
- Обновлен `README.md` (статус Task 1.3, команды локального запуска и проверок backend, ссылка на `docs/26`).

### Сохранено без изменений (Preserved)
- Все требования, ADR и документы `docs/00`–`25`, а также изоляция `workers/analytics_worker/` не изменялись.

---

## `[v1.1.0-arch-draft — TASK 1.2]` — 2027-01-01 (TASK 1.2 — Repository Structure & Project Initialization)

> *Инициализация структуры монорепозитория и конфигураций. Бизнес-логика, UI-страницы, API-эндпоинты, миграции БД, Dockerfile и Docker Compose **не** создавались.*

### Добавлено (Added)
- **Структура каталогов (38 каталогов с `.gitkeep`):** `apps/api/`, `apps/web/`, `workers/{taskiq_worker,outbox_dispatcher,analytics_worker}/`, `packages/contracts/{schemas,examples}/`, `infra/{docker,scripts}/`, `scripts/`, `tests/{e2e,security,fixtures}/`, `.github/workflows/`.
- **Корневые конфигурации:** `.gitignore`, `.gitattributes`, `.editorconfig`, `.env.example` (несекретный шаблон), `pnpm-workspace.yaml`.
- **Манифесты пакетов без установки зависимостей:** `apps/api/pyproject.toml`, `workers/analytics_worker/pyproject.toml` (изолированный!), `apps/web/package.json`, `apps/web/tsconfig.json`.
- **Документация границ и соглашений:** `CONTRIBUTING.md`, `docs/25_REPOSITORY_STRUCTURE_AND_CONVENTIONS.md`, `workers/*/README.md`, `packages/contracts/README.md`.

### Изменено (Changed)
- Обновлен `README.md` (навигация по `CONTRIBUTING.md` и `docs/25`, статус Task 1.2, заметка об отсутствии `git`/`python`/`uv`/`node`/`pnpm` в локальном PATH).

### Сохранено без изменений (Preserved)
- Все 41 документ `docs/00`–`24`, `ADR-001`–`ADR-008` и 8 диаграмм полностью сохранены; ID требований и статусы ADR/OD не изменялись.

---

## `[v1.1.0-arch-draft]` — 2027-01-01 (TASK 1.1 — Complete System Architecture Design)

> *Архитектурная документация Phase 1.1. Код приложения, миграции БД, Dockerfile и Docker Compose **не** создавались.*

### Добавлено (Added)
- **9 архитектурных документов:**
  - `docs/16_SYSTEM_ARCHITECTURE.md`
  - `docs/17_BACKEND_COMPONENT_DESIGN.md`
  - `docs/18_FRONTEND_ARCHITECTURE.md`
  - `docs/19_DATABASE_AND_DATA_ARCHITECTURE.md`
  - `docs/20_AI_AND_ANALYTICS_ARCHITECTURE.md`
  - `docs/21_SECURITY_ARCHITECTURE.md`
  - `docs/22_API_AND_INTERNAL_CONTRACTS.md`
  - `docs/23_DEPLOYMENT_ARCHITECTURE.md`
  - `docs/24_ARCHITECTURE_TRACEABILITY_MATRIX.md`
- **8 Mermaid-диаграмм** в `docs/architecture/diagrams/`:
  - `01_c4_system_context.md`, `02_c4_container_architecture.md`, `03_backend_component_architecture.md`, `04_data_flow_architecture.md`, `05_ai_analysis_sequence.md`, `06_transactional_outbox_sequence.md`, `07_security_boundary_diagram.md`, `08_deployment_architecture.md`.

### Изменено (Changed)
- Обновлен `README.md` (навигация по `docs/16`–`24` и диаграммам, статус Task 1.1).

### Сохранено без изменений (Preserved)
- Утвержденный продуктовый baseline Phase 0 (`v1.0.0-baseline`) и все идентификаторы `FR`/`AC`/`AIR`/`SEC`/`NFR`/`UXR`/`KPI`/`MOD`/`OD`/`ADR`/`RSK` не изменялись.
- Открытые решения (`OD-005`, `OD-006`, `OD-008`, `OD-010`, `OD-011`, `OD-013`, `OD-014`) остались `OPEN`.

---

## `[v1.0.0-baseline]` — 2026-12-25 (TASK 0.3 — Project Owner Sign-Off & Final Documentation Baseline)

> *Это версия утвержденной документации Phase 0, **не** релиз программного обеспечения.*

### Утверждения владельца проекта (Approved Decisions)
- Создан [15_OWNER_DECISIONS_AND_SIGNOFF.md](./15_OWNER_DECISIONS_AND_SIGNOFF.md).
- **`APPROVED` (`OD-001`, `OD-002`, `OD-003`, `OD-004`, `OD-007`, `OD-009`, `OD-012`)**; соответствующие `ADR-001`–`ADR-006` переведены в статус **`ACCEPTED`**.
- **`ADR-007` и `ADR-008`** переведены в статус **`ACCEPTED (PARTIAL SCOPE)`** — `OD-006` (технология Python sandbox) и `OD-008` (политика многолистовых XLSX) явно оставлены **`OPEN`**.
- Сохранены открытыми решения будущих фаз: `OD-005`, `OD-006`, `OD-008`, `OD-010`, `OD-011`, `OD-013`, `OD-014`.

### Инженерные и security-улучшения (Added / Refined)
- Добавлены **`SEC-028`** (`Isolated DuckDB Query Execution` — выделенный `Analytics Worker`, `non-root`, без сети, ограниченный `read-only` mount, квоты CPU/RAM/time; gate для M2) и **`AC-SEC-028`**.
- В `ADR-007` и `05_MVP_SCOPE_AND_RELEASE_PLAN.md` добавлен обязательный **DuckDB Security Feasibility Spike** (Phase 1/2) для проверки совместимости `enable_external_access=false` с доверенным чтением Parquet.
- В `ADR-003` и `FR-092` добавлена надежная диспетчеризация фоновых задач (**transactional outbox** / reconciliation).
- В `ADR-005` добавлены требования надежности хранения (atomic writes, temp locations, safe finalization, SHA-256 checksums, integrity verification, orphan cleanup, safe deletion, storage quotas).
- В `ADR-004` и `FR-058` добавлена версионируемость **`ChartSpec` (`schema_version`)** с обратной интерпретируемостью и запретом JS/HTML.
- В `ADR-008` и `AIR-009` усилено версионирование артефактов (исторические анализы никогда не переключаются молча на новую версию датасета).
- В `01_PRD` (раздел `7.1`) добавлена roadmap-секция AI Engineering Improvements (Prompt Registry, LLM Cost Ledger, Query Complexity Estimator, AI Regression Evaluation, Model/Prompt Comparison, Cost-Aware Model Routing) без переноса в M1.

### Исправленные устаревшие метаданные и диапазоны (Fixed)
- `README.md`: `90 FR → 93 FR`, `90 AC-FR → 93 AC-FR`, `24 SEC → 28 SEC`, `RSK-001–RSK-014 → RSK-001–RSK-016`, обновлены статусы ADR и Phase 0.
- `01_PRD`: ссылки обновлены на `FR-001`–`FR-093` и `SEC-001`–`SEC-028`.
- `02_SRS`: главный заголовок `FR-001`–`FR-093`, ссылка на `SEC-001`–`SEC-028` / `AC-SEC-001`–`AC-SEC-028`.
- `07_AC`: заголовок `AC-FR-001`–`AC-FR-093` и `AC-SEC-001`–`AC-SEC-028`.
- `ADR-001`: исправлено `46 P0 → 48 P0 FR`.
- `09_PRODUCT_RISKS_AND_OPEN_DECISIONS.md`: заголовок `RSK-001`–`RSK-016`.
- Все текущие заголовки версий обновлены до `v1.0.0-baseline`; исторические записи `[0.2.0-draft]` и `[0.1.0-draft]` сохранены без изменений.

---

## `[0.2.0-draft]` — 2026-12-25 (TASK 0.2 — Documentation Review, ADRs & Baseline Refinement)

### Добавлено (Added)
- **8 предлагаемых ADR** в `docs/architecture/adr/` (все со статусом `PROPOSED / PENDING OWNER APPROVAL`):
  - `ADR-001-mvp-scope.md` (`OD-001`: M1 Core + M2 AI v1.0)
  - `ADR-002-authentication.md` (`OD-002`: Application-managed auth, Argon2id, JWT, hashed refresh rotation, OIDC-ready)
  - `ADR-003-task-queue.md` (`OD-003`: Taskiq + Redis, retries/backoff/idempotency/graceful shutdown/DLQ)
  - `ADR-004-visualization.md` (`OD-004`: Apache ECharts + канонический `ChartSpec`, без Plotly в MVP)
  - `ADR-005-file-storage.md` (`OD-007`: Local Filesystem Storage Adapter + будущий S3-compatible адаптер, без MinIO community)
  - `ADR-006-localization.md` (`OD-012`: EN default + RU перевод, AI отвечает на языке пользователя)
  - `ADR-007-analytical-execution-security.md` (`OD-006`/`OD-009`: DuckDB lockdown + gated Python sandbox)
  - `ADR-008-dataset-storage-and-versioning.md` (`OD-007`/`OD-008`/`OD-009`: неизменяемые Parquet `dataset_version` + неразрушающая очистка)
- **Новые документы ревью и готовности:**
  - `docs/11_CROSS_DOCUMENT_CONSISTENCY_REVIEW.md`
  - `docs/12_REQUIREMENTS_TRACEABILITY_REPORT.md`
  - `docs/13_CHANGELOG.md`
  - `docs/14_PHASE_0_COMPLETION_CHECKLIST.md`
- **Новые требования (без перенумерации `FR-001`–`FR-090` / `SEC-001`–`SEC-024`):**
  - `FR-091` (Localization EN default + RU, P0)
  - `FR-092` (Dead-letter / failed jobs + graceful shutdown worker, P0)
  - `FR-093` (Audit log tamper-evident integrity verification, P1)
  - `SEC-025` (Лимиты строк/колонок, коэффициент распаковки, изоляция парсера, без макросов, P0)
  - `SEC-026` (DuckDB function/extension/filesystem lockdown, P0)
  - `SEC-027` (Tamper-evident hash-chain и честная оговорка о DBA/superuser, P1)
  - `RSK-015` (Модификация аудита DBA/superuser), `RSK-016` (Ограничения single-host local storage)
- **Индивидуальные проверяемые критерии в `07_ACCEPTANCE_CRITERIA.md`:** `AC-FR-091`–`AC-FR-093`, `AC-AIR-001`–`AC-AIR-012`, `AC-SEC-001`–`AC-SEC-027`, плюс матрица верификации `NFR`/`UXR`/`KPI`.

### Изменено (Changed)
- Пересмотрена рекомендация `OD-007` (удален MinIO community как основа по умолчанию; заменен на Local Filesystem Storage Adapter + будущий S3-compatible адаптер).
- Заменены формулировки «неизменяемый / immutable» для Audit Logs на **append-only и tamper-evident** с честной оговоркой о DBA/superuser.
- Устранена циклическая зависимость `MOD-25 ↔ MOD-26` в `04_FUNCTIONAL_MODULE_CATALOG.md`.
- Устранена форвардная зависимость `FR-055` (Phase 3) от `FR-050` (Phase 4 sandbox) в `02_SRS`.
- Расширены `AIR-009` и `NFR-035` до полного набора из 13 доказательных полей (Evidence & Reproducibility).
- Закрыты все 21 пробела ссылок `FR` в `US-001`–`US-026` (`03_USER_ROLES_AND_USER_STORIES.md`).
- В `05_MVP_SCOPE_AND_RELEASE_PLAN.md` явно перечислены все **48** требований `P0` и усилены Phase Gates 0–6 (с явным порядком зависимостей и правилом «наличие кода ≠ завершение фазы»).
- В `09_PRODUCT_RISKS_AND_OPEN_DECISIONS.md` все предложенные CTO решения явно помечены как **`PROPOSED — PENDING OWNER APPROVAL`**.
- Обновлены `README.md`, `00_PROJECT_CHARTER.md`, `01_PRD`, `06_NFR`, `10_PRODUCT_GLOSSARY.md`.

### Не изменено (Preserved)
- Все исходные ID `FR-001`–`FR-090`, `NFR-001`–`NFR-036`, `AIR-001`–`AIR-012`, `SEC-001`–`SEC-024`, `UXR-001`–`UXR-014`, `KPI-001`–`KPI-012`, `MOD-01`–`MOD-30`, `ROLE-01`–`ROLE-05`, `US-001`–`US-026`, `ERR-01`–`ERR-09`, `ASM-001`–`ASM-010`, `OD-001`–`OD-014`, `RSK-001`–`RSK-014` сохранены без перенумерации.
- Код приложения, зависимости, БД и Dockerfile **не создавались**.

---

## `[0.1.0-draft]` — 2026-12-25 (TASK 0.1 — Initial Discovery & PRD Baseline)
- Создана первичная документационная структура (`README.md`, `docs/00`–`docs/10`).
