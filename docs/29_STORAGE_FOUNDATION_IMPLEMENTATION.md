# Реализация инфраструктуры хранения (Storage Foundation Implementation)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `29_STORAGE_FOUNDATION_IMPLEMENTATION.md` |
| **Задача** | TASK 1.6 — Storage Infrastructure Implementation |
| **Связанные ADR** | `ADR-005` (File Storage, `ACCEPTED`), `ADR-008` (Dataset Storage & Versioning, `ACCEPTED PARTIAL SCOPE`) |
| **Расположение** | `apps/api/src/autonomous_data_analyst/ports/storage.py`, `apps/api/src/autonomous_data_analyst/infrastructure/storage/` |
| **Внешние зависимости** | **Нет** (100% стандартная библиотека Python 3.12+) |
| **Статус** | Фундамент реализован и проверен; **upload API, парсинг CSV/XLSX/Parquet, таблицы метаданных и S3-адаптер НЕ реализованы** |

---

## 1. Архитектура и границы модулей

Соблюдена инверсия зависимостей (`ports/` не импортирует `infrastructure/`):

```text
apps/api/src/autonomous_data_analyst/
  ports/
    __init__.py                  # Экспортирует StorageBackend, контракты и ошибки
    storage.py                   # @runtime_checkable Protocol StorageBackend, StorageObjectKey,
                                 # StorageObjectMetadata, StorageCleanupResult, иерархия StorageError
  infrastructure/storage/
    __init__.py                  # Фабрика create_storage_backend() и FastAPI-зависимость get_storage_backend()
    errors.py                    # Ре-экспорт канонических исключений + translate_write_os_error()
    models.py                    # LocalStorageConfig + ре-экспорт моделей из ports.storage
    integrity.py                 # Потоковое вычисление SHA-256 и constant-time сравнение (hmac.compare_digest)
    local_filesystem.py          # LocalFilesystemStorageBackend (атомарная запись, стриминг, защита путей, cleanup)
```

---

## 2. Контракт `StorageBackend`

Методы порта (синхронный интерфейс без лишних async-FS зависимостей):
- `put_object(data, *, key=None, content_type=None, max_bytes=None) -> StorageObjectMetadata`
- `open_read(key, *, expected_sha256=None) -> AbstractContextManager[BinaryIO]`
- `iter_chunks(key, *, chunk_size=None, expected_sha256=None) -> Iterator[bytes]`
- `get_metadata(key) -> StorageObjectMetadata`
- `exists(key) -> bool`
- `verify_integrity(key, expected_sha256) -> bool`
- `delete_object(key) -> bool`
- `cleanup_stale_temp_files(*, ttl_seconds=None) -> StorageCleanupResult`

> **Важно для async FastAPI:** будущие асинхронные сервисы **обязаны** вызывать потенциально длительные операции чтения/записи через рабочий поток (`anyio.to_thread.run_sync` / `asyncio.to_thread`), чтобы не блокировать event loop.

---

## 3. Непрозрачные ключи (`StorageObjectKey`) и физический layout

- `StorageObjectKey` — замороженный dataclass с каноническим lowercase UUID (`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`).
- Пользовательские имена файлов, `../`, `..\`, абсолютные пути POSIX/Windows, буквы дисков, разделители, `\x00`, расширения и uppercase UUID **отклоняются** (`InvalidStorageObjectKeyError`).
- Внутренний layout в `LocalFilesystemStorageBackend`:
  - Финальный объект: `<STORAGE_LOCAL_ROOT>/objects/<первые 2 hex>/<uuid>.blob`
  - Временный файл записи: `<STORAGE_LOCAL_ROOT>/objects/<первые 2 hex>/.<uuid>.<16-hex-nonce>.ada.tmp`
- **Физические пути никогда не возвращаются** из методов порта и не включаются в сообщения исключений.

---

## 4. Атомарная запись, стриминг и SHA-256

### Последовательность `put_object`
1. Генерация (`uuid4`) или валидация `StorageObjectKey`.
2. Создание временного файла в **той же директории** (`os.O_WRONLY | os.O_CREAT | os.O_EXCL`, режим `0o600`, `os.O_BINARY` на Windows, `os.O_NOFOLLOW` на POSIX).
3. Потоковая запись чанками размером не более `STORAGE_CHUNK_SIZE_BYTES` (без неограниченного `read()` и без загрузки всего объекта в RAM).
4. Инкрементальный подсчет `hashlib.sha256()` и проверка `max_object_size_bytes` (и более строгого `max_bytes` вызывающего) на каждом чанке.
5. `flush()` + `os.fsync(fd)` + закрытие дескриптора.
6. Эксклюзивная атомарная публикация через **`os.link(tmp, final)`** (не перезаписывает существующий объект — на `FileExistsError` поднимается `StorageObjectAlreadyExistsError`, сохраняя неизменяемость ключей).
7. Удаление временного `.ada.tmp` и `fsync` родительского каталога на POSIX.
8. В `finally` при любой ошибке временный файл удаляется и снимается с учета активных записей.

### Проверка целостности
- `verify_integrity` и `integrity.py` используют потоковое чтение и `hmac.compare_digest` (constant-time).
- `open_read(..., expected_sha256=...)` проверяет SHA-256 до выдачи потока (при несовпадении — `StorageIntegrityMismatchError`).
- `iter_chunks(..., expected_sha256=...)` выполняет однопроходный стриминг с хешированием и проверкой в EOF.
- `get_metadata` вычисляет размер и SHA-256 потоком; поле `content_type` возвращается только на `put_object` от доверенного вызывающего (авторитетным владельцем `content_type` и исходных имен файлов будет будущая таблица артефактов в PostgreSQL).

---

## 5. Безопасное чтение, удаление и очистка временных файлов

- **Чтение и удаление:** повторная валидация `StorageObjectKey`, проверка отсутствия symlink / NTFS junction для `root`, `objects/`, `<prefix>/` и целевого `.blob`, проверка `resolve().is_relative_to(root)`, открытие с `O_NOFOLLOW` на POSIX.
- **`delete_object`:** возвращает `True` при удалении и `False`, если объект отсутствовал. **Не заменяет авторизацию** — проверка прав на `workspace_id` обязательна на уровне будущих сервисов!
- **`cleanup_stale_temp_files`:**
  - Сканирует **только** `<root>/objects/<2-hex>/` и удаляет **только** файлы по шаблону `.<uuid>.<16-hex>.ada.tmp`, чей `mtime` старше `ttl_seconds`.
  - Не трогает финальные `.blob`-объекты, свежие временные файлы, активные in-process записи (защищено `threading.Lock` + `set`) и заблокированные другими процессами файлы (`PermissionError` на Windows).
  - **Полноценная очистка сиротских финальных объектов намеренно НЕ реализована** — требует таблицы метаданных артефактов в PostgreSQL.

---

## 6. Конфигурация и квоты

| Переменная окружения | Значение по умолчанию | Ограничения |
|---|---|---|
| `STORAGE_BACKEND` | `local` | Только `"local"` |
| `STORAGE_LOCAL_ROOT` | `app_storage` | Вне `.git`, `apps/web/public`, `apps/web/src`, `apps/api/src`, `web/public`; в `.gitignore` |
| `STORAGE_MAX_OBJECT_SIZE_BYTES` | `104857600` (100 MiB) | `1 .. 10 GiB` |
| `STORAGE_TEMP_TTL_SECONDS` | `3600` (1 ч) | `60 .. 604800` |
| `STORAGE_CHUNK_SIZE_BYTES` | `1048576` (1 MiB) | `4096 .. 16 MiB` |

**Квоты на уровне workspace** (`storage_quota_bytes`) **не** реализованы — они требуют авторитетного учета объема в PostgreSQL и конкурентного контроля на уровне будущего Dataset/Artifact Management.

В `bootstrap/app.py` регистрируется только `app.state.storage_backend = create_storage_backend(resolved_settings)` без создания каталогов при старте, без фоновой очистки при запуске и без upload-эндпоинтов.

---

## 7. Различия Windows / Linux и известные ограничения

1. **Каталожный `fsync` на Windows:** Python stdlib не поддерживает `os.fsync` для директорий на Windows — вызывается только на `os.name == "posix"`. Поэтому на Windows нельзя гарантировать полную crash-proof durability записи метаданных каталога при внезапном отключении питания.
2. **Hardlink (`os.link`):** работает атомарно и без перезаписи на Linux/POSIX и Windows NTFS. На редких ФС без поддержки hardlink (например, FAT32) операция безопасно вернет `StorageWriteError` (осознанно без отката к перезаписывающему `os.replace()`).
3. **Тестирование OS symlink на Windows:** на текущем хосте создание настоящих symlink заблокировано ОС (`OSError(22, 'Клиент не обладает требуемыми правами')` — нет Developer Mode / `SeCreateSymbolicLinkPrivilege`). Ветка блокировки symlink/junction детерминированно проверена через `monkeypatch`; реальный OS-symlink тест следует дополнительно запускать в Linux CI.
4. **Отсутствие `O_NOFOLLOW` на Windows:** смягчено проверками `is_symlink()`, `is_junction()` и `resolve().is_relative_to(root)`, но абсолютную TOCTOU-эквивалентность POSIX `openat`/`O_NOFOLLOW` стандартная библиотека Windows не дает.
5. **Технический долг:** нет sidecar/DB реестра метаданных (поэтому `get_metadata` перечитывает файл потоком для SHA-256), нет orphan reconciliation финальных объектов, нет workspace-квот, нет S3-адаптера.

---

## 8. Стратегия будущего перехода на S3-compatible хранилище и Dataset Management

- **S3-compatible адаптер** (Phase 4+ / multi-host production) реализует тот же `StorageBackend` из `ports/storage.py`:
  - `put_object` → multipart/streaming upload с проверкой SHA-256 (checksum headers) и запретом перезаписи (`If-None-Match: *`).
  - `open_read` / `iter_chunks` → потоковое чтение объекта.
  - `cleanup_stale_temp_files` → abort незавершенных multipart uploads (lifecycle rule в бакете).
  - Прикладной код и `Dataset/Artifact` сервисы продолжат работать с теми же `StorageObjectKey`.
- **Dataset Management** (Phase 2) добавит таблицы метаданных в PostgreSQL (связь `workspace_id`, `dataset_version_id`, исходное имя файла, `content_type`, `storage_key`, `sha256`, `size_bytes`), авторизацию до любого вызова хранилища, квоты workspace и фоновый orphan reconciliation.
- **`workers/analytics_worker/`** остается полностью изолированным (без зависимостей БД и без прав записи в хранилище).