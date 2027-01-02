# DuckDB Security Feasibility Spike & Trusted Parquet Ingestion Proof (TASK 1.11)

> **Статус:** **Feasibility Spike завершён успешно (Option B подтверждён).** Это **НЕ** production-реализация `Analytics Worker` и **НЕ** закрывает `SEC-028`.
> **Открытые решения:** `OD-009` не изменялось; `OD-006` остаётся **`OPEN`** (выбор Python sandbox для `MOD-13` в Phase 4).

---

## 1. Цель и модель угроз

Подтвердить экспериментально (`ADR-007`), может ли доверенный код платформы безопасно загружать одобренный Parquet-датасет, регистрировать его в эфемерном in-memory соединении DuckDB с отключённым внешним доступом и заблокированной конфигурацией, и выполнять аналитические `SELECT`-запросы без предоставления DuckDB доступа к произвольным путям ФС, расширениям или сети.

Модель угроз включает: недоверенный SQL (будущий LLM Text-to-SQL), попытки чтения произвольных файлов хоста (`read_parquet`/`read_csv`/`read_json`/`glob`), запись/подключение файлов (`COPY`/`EXPORT`/`ATTACH`), обращение к локальному/внешнему HTTP, автоустановку/загрузку расширений (`INSTALL`/`LOAD httpfs`), ослабление параметров безопасности после lockdown, traversal/symlink-атаки на загрузчик и межворксpace ссылки.

---

## 2. Протестированное окружение и версии

| Параметр | Значение |
|---|---|
| **DuckDB** | `2.0.1` (pinned in `workers/analytics_worker/pyproject.toml` + `uv.lock`) |
| **PyArrow** | `27.0.0` (pinned in `workers/analytics_worker/pyproject.toml` + `uv.lock`) |
| **Python** | `3.12.16` |
| **Локальная среда** | Windows 11 (`win32`) |
| **CI-среда** | GitHub Actions `ubuntu-24.04` (независимый job `DuckDB Security Feasibility Spike`, без PG/Redis/JWT/LLM) |

---

## 3. Проверенная последовательность инициализации (Experiment B)

1. Создать эфемерное in-memory соединение `duckdb.connect(database=":memory:", config={...})` с:
   - `enable_external_access = False`
   - `autoinstall_known_extensions = False`
   - `autoload_known_extensions = False`
   - `allow_community_extensions = False`
   - `memory_limit = "256MB"` (или заданный лимит, например `"128MB"`)
   - `threads = 1` (или заданное число потоков, например `2`)
2. Прочитать одобренный Parquet-файл доверенным host-side загрузчиком (`TrustedParquetLoader`) через `pyarrow.parquet.read_table(io.BytesIO(raw_bytes))` после проверки `workspace_id`, отказа от `..`/абсолютных путей/symlink, и сверки SHA-256.
3. Зарегистрировать Arrow-таблицу через Python API: `conn.register(logical_relation, artifact.table)`.
4. Выполнить `SET lock_configuration = true` **до** запуска любого аналитического SQL.
5. Выполнять аналитические `SELECT`-запросы; по завершении закрыть соединение.

---

## 4. Эффективные настройки безопасности (инспекция `duckdb_settings()`)

Фактический вывод для `LockdownConfig()` в DuckDB `2.0.1`:

```python
{
    "allow_community_extensions": "false",
    "autoinstall_known_extensions": "false",
    "autoload_known_extensions": "false",
    "enable_external_access": "false",
    "lock_configuration": "true",
    "memory_limit": "244.1 MiB",  # 256MB (SI) -> 244.1 MiB (IEC)
    "threads": "1",
}
```

---

## 5. Результаты экспериментов A–E

| Эксперимент | Проверено | Результат | Фактические ошибки / детали |
|---|---|---|---|
| **A — Trusted Parquet ingestion** | Генерация синтетического Parquet (`id`, `category`, `amount`, `created_at`), проверка SHA-256 до/после, загрузка в Arrow, регистрация в DuckDB, агрегирующий `SELECT` | **PASS** | 4 строки, корректные типы и суммы (`alpha=25.0`, `beta=25.0`, `gamma=50.0`), SHA-256 файла не изменился |
| **B — External access lockdown** | Все 5 флагов блокировки применены; попытки ослабить настройки через `SET` после `lock_configuration = true` | **PASS** | `InvalidInputException: Cannot change configuration option "..." - the configuration has been locked`; одобренный `SELECT` продолжает работать |
| **C — Direct FS access denial** | `read_parquet` (одобренный и чужой путь), `read_csv`, `read_json`, `glob`, прямой скан пути, `ATTACH`, `COPY TO`, `EXPORT DATABASE`, `/etc/passwd` (Linux CI) + traversal/symlink/cross-workspace/tampered SHA-256 на загрузчике | **PASS** | `PermissionException: file system operations are disabled by configuration`; ни один файл не создан/не изменён; утечки содержимого нет; загруженная Arrow-таблица остаётся доступной |
| **D — Loopback HTTP & extensions** | Запрос к локальному `127.0.0.1:<port>` HTTP-серверу, `INSTALL httpfs`, `LOAD httpfs`, включение `autoload`/`autoinstall`/`external_access` | **PASS** | `0` запросов достигло HTTP-сервера. Ошибки вызваны **именно конфигурационным запретом**, а не отсутствием расширения: `read_csv('http://...')` → `PermissionException: file system operations are disabled by configuration`; `INSTALL httpfs` → `PermissionException: Cannot access directory ...`; `LOAD httpfs` → `PermissionException: Loading external extensions is disabled through configuration` |
| **E — Resource & config hardening** | Проверка `memory_limit` и `threads` до/после lock; запрет `SET memory_limit`/`SET threads` после lock | **PASS** | `SET memory_limit = '1GB'` и `SET threads = 4` → `InvalidInputException: the configuration has been locked` |

---

## 6. Сравнение архитектурных вариантов (A, B, C)

| Вариант | Поведение в DuckDB `2.0.1` | Безопасность | Вердикт |
|---|---|---|---|
| **Option A — Прямой `read_parquet()`** | При `enable_external_access=True` работает; при `enable_external_access=False` **падает** (`PermissionException`) | Неприемлемо при `external_access=True` (открывает ФС и сеть) | **Отклонено** |
| **Option B — Trusted PyArrow load + Arrow registration + lockdown** | Работает полностью при `enable_external_access=False` + `lock_configuration=True` | DuckDB не имеет доступа ни к путям ФС, ни к HTTP, ни к расширениям; все проверки пути/SHA-256/`workspace_id` остаются в контролируемом host-коде | **РЕКОМЕНДОВАНО для Phase 2** |
| **Option C — `allowed_directories` + `enable_external_access=False`** | В `connect(config=...)` **падает** (`InvalidInputException: Cannot change allowed_directories when enable_external_access is disabled`). При `SET allowed_directories` *до* `SET enable_external_access = false` чтение работает, **но и `COPY ... TO` внутри директории тоже работает!** | Не эквивалентно read-only доступу; требует обязательного OS read-only mount | **Не рекомендовано как основная граница** |

---

## 7. Известные ограничения и обязательные требования до production (`SEC-028`)

1. **In-memory registry в spike** моделирует будущий `StorageBackend` + PostgreSQL Dataset Registry и **не** заменяет авторизацию в БД и immutable storage keys.
2. **Symlink-тест на Windows:** создание symlink на Windows без elevated-привилегий может возвращать `OSError`; нативный POSIX symlink-тест выполняется в Linux CI (`ubuntu-24.04`).
3. **`memory_limit` и `threads` в DuckDB не дают OS-уровневой изоляции CPU/RAM.** Для production `Analytics Worker` обязательны:
   - отдельный `non-root` процесс/контейнер без доступа к PG/Redis/JWT/LLM и без внешней сети;
   - `read-only` mount только к авторизованным артефактам;
   - OS/container cgroup-лимиты CPU/RAM и жёсткий `query_timeout`;
   - fail-closed `SQLGlot` AST-валидация (`SEC-011`) поверх заблокированного DuckDB;
   - аудирование (`MOD-28`) разрешённых/заблокированных запросов (`sql.execution.allowed`/`sql.execution.blocked`).
4. `SEC-028` считается **не завершённым** до реализации production `Analytics Worker`.
5. `OD-006` (выбор Python sandbox для `MOD-13`) остаётся **`OPEN`**.
6. `OD-008` (политика импорта многолистовых XLSX) остаётся **`OPEN`** и должна быть закрыта Project Owner до начала реализации XLSX-парсера в Phase 2; `OD-009` остаётся без изменений (**ACCEPTED**); `SEC-011` (production `SQLGlot` fail-closed) остаётся задачей следующих фаз.

### Trusted Loader Memory Characteristics

Фактическая реализация `TrustedParquetLoader` (`workers/analytics_worker/src/analytics_worker/spike/trusted_loader.py`):

1. Метод `_read_verified_bytes(resolved)` целиком читает Parquet-файл в объект Python `bytes` (`raw_bytes`).
2. Затем PyArrow парсит этот буфер в Arrow-таблицу в оперативной памяти: `table = pq.read_table(io.BytesIO(raw_bytes))`.
3. Во время загрузки **одновременно** могут сосуществовать полный байтовый буфер исходного файла и декодированные данные Arrow-таблицы.
4. Пиковое потребление памяти процесса Python поэтому может существенно превышать размер сжатого Parquet-файла.
5. Текущая реализация предназначена **только** для ограниченного синтетического эксперимента безопасности, а не для неограниченных production-загрузок.
6. `TASK 1.11` **не** подтверждает потоковую или ограниченную по row-group загрузку для production-масштабов.

**Важно:** параметр DuckDB `memory_limit` **не ограничивает** память, потребляемую `PyArrow` или интерпретатором Python.

Требования для будущей Phase 2 / production-реализации (в `TASK 1.11.1` **не** реализованы):
- проверять максимальный допустимый размер одобренного артефакта до полного чтения файла;
- задавать явный бюджет памяти для операции загрузки;
- оценить потоковую / row-group-ограниченную загрузку Parquet;
- избегать лишнего дублирования полных файловых буферов в памяти;
- измерить пиковый RSS процесса на репрезентативных крупных Parquet-фикстурах;
- безопасно завершать операцию при превышении бюджета памяти;
- сохранить проверку целостности артефакта (SHA-256).

### Filesystem Path Validation and TOCTOU Limitations

Фактическая реализация `TrustedParquetLoader` (`workers/analytics_worker/src/analytics_worker/spike/trusted_loader.py`):
- отклоняет абсолютные пути, drive-anchored/UNC-пути, сегменты `..` и NUL-байты;
- покомпонентно проверяет наличие symlink (`current.is_symlink()`);
- разрешает путь через `current.resolve(strict=True)` и проверяет, что результат остаётся внутри `allowed_root`;
- проверяет, что разрешённая цель — обычный файл (`is_file()`);
- открывает разрешённый путь через `os.open(..., flags)` с `os.O_NOFOLLOW` (где поддерживается платформой);
- читает содержимое через полученный файловый дескриптор (`os.fdopen(fd, "rb")`).

**Точное ограничение безопасности:** флаг `O_NOFOLLOW` при финальном открытии файла **не** обеспечивает descriptor-relative защиту каждого родительского каталога. Последовательность проверки пути (`is_symlink()`, `resolve()`, `is_file()`) и последующего `os.open()` **не** даёт полной race-free гарантии против конкурентной модификации родительских директорий. Таким образом, spike демонстрирует полезную защиту от traversal и symlink, но **не** гарантирует полную устойчивость ко всем TOCTOU-атакам ФС.

Требования для production-усиления (в `TASK 1.11.1` **не** реализованы):
- рассмотреть descriptor-relative обход директорий (операции стиля `openat`);
- открывать и проверять каждый компонент пути относительно дескриптора уже открытой родительской директории;
- применять `O_DIRECTORY` и `O_NOFOLLOW` там, где они поддерживаются ОС;
- проверять открытый дескриптор через `fstat()` и ограничения типа файла;
- держать весь корень артефактов под контролем приложения;
- монтировать директорию артефактов в режиме `read-only` внутри будущего `Analytics Worker`;
- сохранять строгое разделение между логическим идентификатором артефакта и пользовательскими путями ФС.

**Переносимость по ОС:** поведение `O_NOFOLLOW`, `O_DIRECTORY` и `openat` (`dir_fd`) различается между POSIX/Linux (полная поддержка, целевая production-среда) и Windows (`dir_fd` / `O_NOFOLLOW` имеют ограничения); production-механизм должен явно валидироваться на целевой Linux-платформе.
