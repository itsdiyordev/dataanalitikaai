# Операционный Runbook: пайплайн инжестинга датасетов (`TASK 2.4`)

## Autonomous AI Data Analyst Platform

| Поле | Значение |
|---|---|
| **Документ** | `docs/51_DATASET_INGESTION_OPERATIONAL_RUNBOOK.md` |
| **Область** | `apps/api` (`/internal/v1/ingestion/*`, `IngestionReaper`), `workers/outbox_dispatcher`, `workers/taskiq_worker`, PostgreSQL 18.7, Redis 8.12.2, `StorageBackend` |
| **Связанные документы** | [47](./47_DATASET_INGESTION_PIPELINE_ARCHITECTURE.md), [48](./48_DATASET_INGESTION_EVENT_CONTRACTS.md), [49](./49_DATASET_INGESTION_FAILURE_AND_RECOVERY.md), [50](./50_TASK_2_4_UNIFIED_IMPLEMENTATION_BLUEPRINT.md) |

---

## 1. Архитектура и ключевые параметры

```
Client → POST /api/v1/datasets/uploads
  → PG TX3 (dataset_versions[uploaded] + upload_idempotency_keys[completed] + outbox_events[gen=1])
  → outbox_dispatcher (ada_outbox_dispatcher, next_attempt_at, max_attempts=20, dead_lettered_at)
  → Redis 8.12.2 Streams (ada:taskiq:stream, ack_type=manual)
  → taskiq_worker (datasets.ingest_version, tabular_processing, 0 PG creds, 0 FS mount)
  ⇄ apps/api /internal/v1/ingestion/* (Service HMAC + fail-closed Redis nonce + API-only Capability Tokens)
  → StorageBackend + dataset_ingestion_artifacts (staging/committed/pending_delete/deleted)
  → dataset_versions[processed | failed] + audit_events
```

Базовые лимиты (`ING-DEC-06`, APPROVED): `max_attempts=3`, `max_total_generations=10`, `lease_ttl=60s`, `heartbeat=15s`, `processing_timeout=180s`, `REDIS_PENDING_IDLE_TIMEOUT_MS=300_000`.

---

## 2. Проверка здоровья сервисов

- **API:** `GET /health/live` (`200`), `GET /health/ready` (`200`, проверяет PG `SELECT 1` + Redis `PING`).
- **Worker:** лог `worker_startup` / отсутствие накопления PEL:
  ```bash
  redis-cli -a "$REDIS_PASSWORD" XPENDING ada:taskiq:stream ada_taskiq_workers
  ```
- **Outbox Dispatcher:** проверка отсутствия dead-lettered и зависших строк (см. §3).

---

## 3. SQL-диагностика (строго БЕЗ `payload`!)

### 3.1. Dead-lettered события Outbox
```sql
SELECT id, event_type, aggregate_type, aggregate_id,
       attempt_count, max_attempts, last_error_code, last_error_at,
       dead_lettered_at, correlation_id
FROM public.outbox_events
WHERE dead_lettered_at IS NOT NULL
ORDER BY dead_lettered_at DESC
LIMIT 50;
```

### 3.2. Зависшие версии датасетов и истёкшие аренды
```sql
SELECT id, workspace_id, dataset_id, status, file_format,
       ingestion_attempt_count, ingestion_generation_count,
       ingestion_lease_expires_at, ingestion_next_attempt_at,
       ingestion_last_error_code, ingestion_updated_at
FROM public.dataset_versions
WHERE status IN ('uploaded', 'validating', 'converting')
ORDER BY created_at ASC
LIMIT 50;
```

### 3.3. Неочищенные и осиротевшие артефакты (`staging` / `pending_delete`)
```sql
SELECT id, dataset_version_id, status, delete_attempt_count,
       last_error_code, created_at, updated_at
FROM public.dataset_ingestion_artifacts
WHERE status IN ('staging', 'pending_delete')
ORDER BY updated_at ASC
LIMIT 50;
```
> Примечание: строки со `status='staging'` и `dataset_version_id IS NULL` (после удаления версии и FK `ON DELETE SET NULL`), терминальной версией или потерянной/истёкшей арендой автоматически обнаруживаются `IngestionReaper._park_one_orphan_staging_artifact()`, переводятся в `pending_delete`, проходят reference check и безопасно удаляются вне транзакции БД. Активные артефакты живого воркера не затрагиваются. Уже отсутствующие в хранилище объекты переводятся в `status='deleted'` с `last_error_code='ALREADY_MISSING'`.

### 3.4. Временная квота `taskiq_worker`
- `WorkerTempStore` разделяет `reserved_bytes`, `written_bytes` и `available_quota` под единой блокировкой `threading.Lock` (без неограниченного реестра в памяти).
- Все записи во временные файлы (`.raw` через `InternalIngestionClient.download_raw_to_file(..., sink=...)` и `.parquet` через `pyarrow.parquet.ParquetWriter`) проходят через `QuotaEnforcedBinaryWriter`, который атомарно наращивает резерв (`grow`) **до** записи байтов на диск и проверяет `INGESTION_MAX_TEMP_BYTES` и фактическое свободное место (`shutil.disk_usage` против неиспользованного резерва + прироста).
- Ограничение: резервирование привязано к владельцу (`owner`). При `CancelledError` (включая повторные отмены) или `TimeoutError` раннер (`BackgroundFileOperation` / `_drain_background_op()`) **удерживает** временные файлы, открытые дескрипторы и резервацию до фактического завершения фонового потока (`op.task.done()`). По истечении `2.0s` (`bg_io_escalation_seconds`) фиксируется лог `worker_bg_io_cleanup_pending` (`cleanup_pending=True`) для наблюдаемости/эскалации, **но ресурсы преждевременно не освобождаются**. Закрытие, `unlink()` и однократный `release()` выполняются строго после остановки потока.
- При росте `STORAGE_WRITE_FAILED` проверить `INGESTION_MAX_TEMP_BYTES`, размер `/tmp` volume и конкурентность воркера.

---

## 4. Типовые инциденты и действия

| Симптом / код ошибки | Причина | Действие оператора |
|---|---|---|
| **`503 REPLAY_PROTECTION_UNAVAILABLE`** | Redis недоступен, таймаут или `redis_manager` не инициализирован | Проверить Redis (`PING`, память, AOF, сеть). Сообщения безопасно остаются в PEL (`ack_type=manual`) и будут обработаны автоматически после восстановления Redis. |
| **`403 INTERNAL_AUTH_REPLAY`** | Повторный `X-Internal-Nonce` (атака replay или баг клиента) | Проверить логи `internal_auth_replay_detected` и версию `taskiq_worker` (каждый retry обязан генерировать новый UUID v4 nonce). |
| **`401 INTERNAL_AUTH_INVALID`** | Неверный `kid`, несовпадение HMAC-ключа, расхождение часов `> ±30s` | Проверить NTP на хостах API/Worker и совпадение `INGESTION_HMAC_ACTIVE_KEY_ID` / `INGESTION_HMAC_ACTIVE_KEY` с `INGESTION_HMAC_KEYRING_JSON`. |
| **`RAW_INTEGRITY_MISMATCH`** | SHA-256 сырого файла в `StorageBackend` не совпал с `dataset_versions.sha256` | **Критично (не повторять автоматически!).** Проверить диск/volume/целостность хранилища, сверить audit-логи и резервную копию объекта. |
| **`STORAGE_DELETE_FAILED` / рост `delete_attempt_count`** | Временная недоступность Storage или права доступа к `STORAGE_LOCAL_ROOT` | Восстановить права/доступ; `IngestionReaper` автоматически повторит удаление `pending_delete`. |
| **`GENERATION_LIMIT_EXCEEDED` / `ATTEMPT_LIMIT_EXCEEDED`** | Исчерпаны лимиты повторов/генераций | Разобрать `ingestion_last_error_code`; при необходимости пользователь загружает новую версию файла. Не снимать лимиты вслепую. |
| **`dead_lettered_at IS NOT NULL`** | Outbox исчерпал `max_attempts=20` или получил постоянную ошибку (`UNSUPPORTED_EVENT_TYPE`, `PUBLISH_VALIDATION_ERROR`) | Устранить первопричину; при необходимости выполнить контролируемый manual requeue (§6). |

---

## 5. Безопасная ротация HMAC-ключей (`k1` → `k2`)

### 5.1. Service HMAC (`INGESTION_HMAC_*`)
1. **API:** добавить `k2` в `INGESTION_HMAC_KEYRING_JSON` (`{"k1":"...","k2":"..."}`), оставив `INGESTION_HMAC_ACTIVE_KEY_ID=k1`. Перезапустить API.
2. **Worker:** обновить `INGESTION_HMAC_ACTIVE_KEY_ID=k2` и `INGESTION_HMAC_ACTIVE_KEY=<secret_k2>`. Перезапустить Worker.
3. **Grace period (минимум 10 минут):** переключить API `INGESTION_HMAC_ACTIVE_KEY_ID=k2` и убедиться, что `internal_auth_claims_total{kid="k1"}` не растёт.
4. **Cleanup:** удалить `k1` из `INGESTION_HMAC_KEYRING_JSON` API.
5. **Rollback:** до шага 4 достаточно откатить Worker на `k1`. После шага 4 сначала вернуть `k1` в keyring API, затем откатить Worker.

### 5.2. Capability-токены (`INGESTION_CAPABILITY_*`, API-only)
1. Добавить `c2` в `INGESTION_CAPABILITY_KEYRING_JSON` и переключить `INGESTION_CAPABILITY_ACTIVE_KEY_ID=c2`.
2. Выждать минимум **`2 * INGESTION_LEASE_TTL_SECONDS` (`120s`)**, пока все старые токены `c1` не истекут/обновятся на `heartbeat`.
3. Удалить `c1` из `INGESTION_CAPABILITY_KEYRING_JSON`.

---

## 6. Контролируемый ручной перезапуск dead-lettered события

Запрещено сбрасывать `dead_lettered_at` вслепую или обходить `ingestion_generation_count` / fencing.
1. Убедиться, что первопричина устранена и версия не в терминальном `processed`/`ready`/`failed`.
2. Проверить, что `ingestion_generation_count < INGESTION_MAX_TOTAL_GENERATIONS` (`10`).
3. Выполнить **атомарную** транзакцию под `SELECT ... FOR UPDATE` на `dataset_versions`: увеличить `ingestion_generation_count` на `+1`, создать новое событие `outbox_events` с `idempotency_key = dataset_ingestion_requested:v1:{version_id}:{new_gen}`, `attempt_reason = "operator_retry"`, `next_attempt_at = clock_timestamp()`. Старая строка с `dead_lettered_at` сохраняется для аудита.

---

## 7. Порядок раскатки и безопасный откат

**Раскатка:**
1. Миграция `alembic upgrade head` (`0011_dataset_ingestion_pipeline`) + применение `infra/postgres/01_create_outbox_dispatcher_role.sql`.
2. Деплой `apps/api` (`INGESTION_INTERNAL_ENABLED=true`, `INGESTION_DISPATCH_ENABLED=true`).
3. Деплой `workers/outbox_dispatcher`.
4. Деплой `workers/taskiq_worker` (`INGESTION_ENABLED=true`).
5. Включение `INGESTION_REAPER_ENABLED=true` на `apps/api`.

**Откат:**
1. Выключить `INGESTION_REAPER_ENABLED=false` и остановить `taskiq_worker`. Новые загрузки останутся в `uploaded` вместе с durable `outbox_events`.
2. `alembic downgrade 0010_upload_recovery_attempts` **блокируется автоматически**, если существуют строки `dataset_versions.status = 'processed'`, `dataset_ingestion_artifacts.status IN ('staging', 'pending_delete')` или `outbox_events.dead_lettered_at IS NOT NULL`. Не удаляйте данные в production ради прохождения отката.
