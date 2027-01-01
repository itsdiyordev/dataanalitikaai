# Усиление безопасности и межпроцессной очистки хранилища (Storage Security Hardening)

## Autonomous AI Data Analyst Platform

| Параметр | Значение |
|---|---|
| **Документ** | `30_STORAGE_SECURITY_HARDENING.md` |
| **Задача** | TASK 1.6.1 — Storage Security & Cross-Process Cleanup Hardening |
| **Затронутые модули** | `ports/storage.py`, `infrastructure/storage/local_filesystem.py` |
| **Внешние зависимости** | **Не добавлялись** (только stdlib Python 3.12+: `fcntl` на POSIX, `msvcrt` на Windows) |
| **Статус** | Реализовано и проверено на Windows + PostgreSQL `18.7-alpine`; **Linux CI прогон еще предстоит** |

---

## 1. Подтвержденные дефекты TASK 1.6 и внесенные исправления

| № | Дефект | Серьезность | Исправление |
|---|---|---|---|
| **D1** | `cleanup_stale_temp_files()` защищал активную запись только in-process (`_active_temp_names`). На POSIX `os.unlink()` открытого файла разрешен, поэтому другой процесс мог удалить `.ada.tmp` активного писателя (превысившего `STORAGE_TEMP_TTL_SECONDS`). | High | Добавлена OS-уровневая эксклюзивная блокировка на самом дескрипторе временного файла (`fcntl.flock(LOCK_EX | LOCK_NB)` на POSIX, `msvcrt.locking(LK_NBLCK, 1)` на Windows; fail-closed на неизвестной ОС). |
| **D2** | В `put_object()` файловый дескриптор закрывался **до** вызова `os.link(temp_path, final_path)` — окно гонки даже на Windows после `flush()`/`fsync()`. | High | Дескриптор и блокировка теперь удерживаются **до завершения `os.link()`**; снятие блокировки и закрытие выполняются сразу после публикации (и до `os.unlink(temp_path)` для совместимости с Windows). |
| **D3** | В `cleanup_stale_temp_files()` выполнялся `file_entry.stat()` до открытия файла (окно `stat`-vs-`open` TOCTOU). | Medium | Файл сначала открывается с `O_NOFOLLOW`, блокируется неблокирующей OS-блокировкой, затем проверяется `os.fstat(probe_fd)` (`S_ISREG` и `st_mtime`). На POSIX `os.unlink()` выполняется под удерживаемым `flock`. |
| **D4** | В `LocalFilesystemStorageBackend.__init__` проверки `raw_root.exists() and _is_reparse_or_symlink(...)` пропускали битые (dangling) symlink-ссылки (`Path.exists() == False`). | Medium | Проверка заменена на безусловный вызов `_is_reparse_or_symlink(...)` для `raw_root` и `self._objects_dir`. |
| **D5** | Семантика частичного чтения `iter_chunks(..., expected_sha256=...)` не была явно зафиксирована в docstring порта `StorageBackend`. | Low (Docs) | Контракты `open_read()` и `iter_chunks()` в `ports/storage.py` явно документированы и покрыты тестами. |

---

## 2. Механизм межпроцессной блокировки (Windows и POSIX)

1. **`put_object()`:**
   - Открывает `.ada.tmp` с `O_RDWR | O_CREAT | O_EXCL | O_BINARY | O_NOFOLLOW` (права `0o600`).
   - Немедленно захватывает эксклюзивную блокировку (`flock` на POSIX; `msvcrt.locking` 1 байта по смещению `0` на Windows — работает и для пустых файлов за пределами EOF).
   - Удерживает дескриптор и блокировку в течение записи, `flush()`, `os.fsync()` **и** `os.link(temp_path, final_path)`.
   - После успешного `os.link()` снимает блокировку, закрывает дескриптор и удаляет `temp_path`.
   - Если писатель аварийно завершается (`kill` / `SIGKILL` / `TerminateProcess`), ядро ОС **автоматически** закрывает дескриптор и освобождает блокировку — зависшей блокировки не остается.
2. **`cleanup_stale_temp_files()`:**
   - Сначала проверяет маску `.{uuid}.{16-hex}.ada.tmp`, `_active_temp_names` и отсутствие symlink/junction.
   - Открывает файл (`O_RDWR | O_BINARY | O_NOFOLLOW`); при `PermissionError` считает файл активным (`skipped_active_count += 1`).
   - Пытается захватить неблокирующую блокировку; при неудаче (активный писатель **или** неизвестная ОС) безопасно пропускает файл (**fail-closed**).
   - Проверяет `os.fstat(fd)` (`S_ISREG` и `st_mtime <= cutoff`).
   - **POSIX:** удаляет `os.unlink(candidate)` под удерживаемым `flock` (при `st_nlink == 0` пропускает), затем снимает блокировку и закрывает `fd`.
   - **Windows:** снимает блокировку и закрывает `fd` непосредственно перед `os.unlink(candidate)`; при `PermissionError` (другой процесс удерживает файл) инкрементирует `skipped_active_count`.

---

## 3. Семантика потоковой проверки целостности

- **`verify_integrity(key, expected_sha256)`:** читает весь объект потоком и сравнивает SHA-256 через `hmac.compare_digest`. Возвращает `bool` (`StorageObjectNotFoundError` при отсутствии объекта).
- **`get_metadata(key)`:** читает весь объект потоком, возвращает точные `size_bytes`, `sha256` и UTC `created_at`.
- **`open_read(key, expected_sha256=...)`:**
  - Если `expected_sha256` задан, **полностью** проверяет SHA-256 *до* передачи файлового дескриптора (позиция `0`). При несовпадении выбрасывает `StorageIntegrityMismatchError`. Даже ранний выход из контекстного менеджера безопасен, так как проверка уже завершилась.
  - Если `expected_sha256=None`, проверка целостности **не** выполняется.
- **`iter_chunks(key, chunk_size=..., expected_sha256=...)`:**
  - Однопроходный стриминг; SHA-256 проверяется **только после исчерпания итератора до `StopIteration`**.
  - Частично прочитанный или явно закрытый (`.close()` / ранний `break`) итератор **не** считается прошедшим проверку целостности; дескриптор закрывается в `finally` без подавления ошибок и без нарушения протокола генераторов.
  - Потребителям, которым нужна гарантия целостности *до* обработки первого байта, следует использовать `open_read(..., expected_sha256=...)` или `verify_integrity(...)`.

---

## 4. Семантика сбоев атомарной записи

- **До `os.link()`:** любая ошибка (сбой потока, превышение `max_bytes`, `OSError` записи/`fsync`, сбой блокировки) оставляет финальный `.blob` несуществующим, снимает блокировку, закрывает дескриптор и удаляет `.ada.tmp`.
- **На `os.link()`:** `FileExistsError` → `StorageObjectAlreadyExistsError` (перезапись неизменяемого ключа запрещена); прочие `OSError` → безопасный `StorageWriteError` без путей хоста.
- **После `os.link()`:** объект **уже зафиксирован (committed)**. Сбой последующего `os.unlink(temp_path)` или POSIX dir `fsync` логируется как warning, но метод возвращает валидный `StorageObjectMetadata`, чтобы не вводить вызывающего в заблуждение. Оставшийся жестко связанный `.ada.tmp` безопасно удаляется следующим `cleanup_stale_temp_files()`, не затрагивая `.blob`.

---

## 5. Платформенные ограничения и технический долг

1. **Linux CI не запускался локально:** на текущей Windows-машине эмпирически проверен путь `msvcrt.locking` (`nonempty` + `empty` active writer + hard kill). Ветка `fcntl.flock` на Linux и реальные OS-symlink тесты необходимо прогнать в Linux CI командой:
   ```bash
   cd apps/api && uv run pytest -v -W default tests/integration/test_storage_local_filesystem.py tests/integration/test_storage_hardening.py
   ```
2. **Окно `dir_fd` TOCTOU:** операции `os.link` и `os.unlink` используют пути (без POSIX `dir_fd`), что предполагает, что локальные злоумышленники не имеют прав записи внутрь `STORAGE_LOCAL_ROOT` (права `0o700` на директории / `0o600` на файлы).
3. **Windows `PermissionError` при закрытии между `close()` и `unlink()`:** в ветке очистки на Windows дескриптор закрывается прямо перед `os.unlink()`; гипотетическая подмена файла сторонним процессом с правом записи в ту же директорию не исключена без прав доступа на уровне ОС.
4. **Windows `os.link` / `fsync` каталогов:** каталожный `fsync` выполняется только на POSIX; на ФС без hardlink (например FAT32) публикация вернет `StorageWriteError` (без отката к перезаписывающему `os.replace()`).
5. **Технический долг:** sidecar/DB метаданные артефактов, очистка сиротских финальных `.blob`, квоты `workspace_id` и S3-адаптер остаются задачами будущих фаз.