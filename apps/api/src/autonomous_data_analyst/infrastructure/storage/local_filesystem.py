"""Local filesystem StorageBackend adapter with atomic writes and strict boundaries.

Security & durability notes:
- All object keys are opaque canonical lowercase UUIDs; user filenames or relative
  paths are never accepted or concatenated into filesystem paths.
- Objects live under ``<root>/objects/<2-hex-prefix>/<uuid>.blob``.
- Temporary files live in the **same directory** as the target object using the
  pattern ``.<uuid>.<nonce>.ada.tmp`` to guarantee same-filesystem atomic finalization.
- Finalization uses ``os.link()`` (exclusive atomic publish without overwrite on
  POSIX and NTFS) followed by unlinking the temp file. This prevents accidental
  clobbering of immutable object keys.
- Directory ``fsync`` is performed on POSIX systems where supported. Windows does
  not expose POSIX directory-fd ``fsync`` through Python's standard library; this
  limitation is documented explicitly in ``docs/29_STORAGE_FOUNDATION_IMPLEMENTATION.md``.
- The adapter does NOT enforce workspace ownership or user authorization; future
  application services must authorize every operation before calling storage.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import stat
import sys
import threading
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO
from uuid import uuid4

from autonomous_data_analyst.infrastructure.storage.errors import (
    InvalidStorageObjectKeyError,
    StorageDeleteError,
    StorageError,
    StorageIntegrityMismatchError,
    StorageObjectAlreadyExistsError,
    StorageObjectNotFoundError,
    StorageObjectTooLargeError,
    StorageUnavailableError,
    StorageWriteError,
    translate_write_os_error,
)
from autonomous_data_analyst.infrastructure.storage.integrity import (
    compute_stream_sha256_and_size,
    digests_match,
)
from autonomous_data_analyst.infrastructure.storage.models import (
    LocalStorageConfig,
    StorageCleanupResult,
    StorageObjectKey,
    StorageObjectMetadata,
    normalize_sha256_hex,
    validate_object_key_string,
)

logger = logging.getLogger("autonomous_data_analyst.storage.local")

_OBJECTS_DIRNAME = "objects"
_BLOB_SUFFIX = ".blob"
_TEMP_FILE_PATTERN = re.compile(
    r"^\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.[0-9a-f]{16}\.ada\.tmp$"
)
_PREFIX_DIR_PATTERN = re.compile(r"^[0-9a-f]{2}$")
_O_BINARY = getattr(os, "O_BINARY", 0)
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


def _is_reparse_or_symlink(path: Path) -> bool:
    """Return True if ``path`` is a symlink or (on Windows) an NTFS junction."""
    if path.is_symlink():
        return True
    is_junction = getattr(path, "is_junction", None)
    if callable(is_junction):
        return bool(is_junction())
    return False


def _try_acquire_exclusive_file_lock(fd: int) -> bool:
    """Attempt a non-blocking exclusive OS advisory lock on ``fd``.

    Returns ``True`` when this call holds the lock, or ``False`` when another
    process holds the lock or the platform cannot prove exclusive ownership
    (fail-closed so cleanup skips uncertain files).
    """
    if sys.platform != "win32" and os.name == "posix":
        import fcntl

        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False
    if sys.platform == "win32":
        import msvcrt

        pos = os.lseek(fd, 0, os.SEEK_CUR)
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False
        finally:
            os.lseek(fd, pos, os.SEEK_SET)
    return False


def _release_file_lock(fd: int) -> None:
    """Release an OS lock previously acquired via ``_try_acquire_exclusive_file_lock``."""
    if sys.platform != "win32" and os.name == "posix":
        import fcntl

        with suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        return
    if sys.platform == "win32":
        import msvcrt

        with suppress(OSError):
            pos = os.lseek(fd, 0, os.SEEK_CUR)
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            finally:
                os.lseek(fd, pos, os.SEEK_SET)


def _fsync_directory_if_supported(directory: Path) -> None:
    """Fsync parent directory on POSIX so metadata updates persist across crashes."""
    if os.name != "posix":
        return
    flags = os.O_RDONLY | _O_NOFOLLOW
    dir_fd = -1
    try:
        dir_fd = os.open(directory, flags)
        os.fsync(dir_fd)
    except OSError:
        logger.warning(
            "Directory fsync skipped or failed",
            extra={"event": "storage_dir_fsync_warning"},
        )
    finally:
        if dir_fd >= 0:
            os.close(dir_fd)


def _iter_source_chunks(
    data: BinaryIO | Iterable[bytes],
    chunk_size: int,
) -> Iterator[bytes]:
    """Yield bounded byte chunks from either a file-like object or a byte iterable."""
    read_fn = getattr(data, "read", None)
    if callable(read_fn):
        while True:
            chunk = read_fn(chunk_size)
            if not chunk:
                break
            if not isinstance(chunk, (bytes, bytearray, memoryview)):
                raise StorageWriteError("Source stream must yield bytes.")
            yield bytes(chunk)
        return

    for item in data:
        if not isinstance(item, (bytes, bytearray, memoryview)):
            raise StorageWriteError("Source iterable must yield bytes.")
        if not item:
            continue
        view = memoryview(item)
        if len(view) <= chunk_size:
            yield bytes(view)
        else:
            for offset in range(0, len(view), chunk_size):
                yield bytes(view[offset : offset + chunk_size])


def _normalize_content_type(content_type: str | None) -> str | None:
    """Validate optional trusted content type header value."""
    if content_type is None:
        return None
    cleaned = content_type.strip()
    if not cleaned:
        return None
    if len(cleaned) > 128 or "\r" in cleaned or "\n" in cleaned or "\x00" in cleaned:
        raise ValueError("Invalid content_type value.")
    return cleaned


class LocalFilesystemStorageBackend:
    """Single-host local filesystem adapter implementing ``StorageBackend``."""

    def __init__(self, config: LocalStorageConfig) -> None:
        self._config = config
        raw_root = config.root_dir
        if _is_reparse_or_symlink(raw_root):
            raise StorageUnavailableError("Configured storage root cannot be a symlink.")
        try:
            self._root_dir = raw_root.resolve(strict=False)
        except OSError as exc:
            raise StorageUnavailableError("Configured storage root cannot be resolved.") from exc
        if self._root_dir.exists() and not self._root_dir.is_dir():
            raise StorageUnavailableError("Configured storage root is not a directory.")

        self._objects_dir = self._root_dir / _OBJECTS_DIRNAME
        if _is_reparse_or_symlink(self._objects_dir):
            raise StorageUnavailableError("Managed objects directory cannot be a symlink.")

        self._active_temp_lock = threading.Lock()
        self._active_temp_names: set[str] = set()

    @property
    def max_object_size_bytes(self) -> int:
        """Maximum allowed size of an individual stored object in bytes."""
        return self._config.max_object_size_bytes

    @property
    def chunk_size_bytes(self) -> int:
        """Configured streaming chunk size in bytes."""
        return self._config.chunk_size_bytes

    @property
    def temp_ttl_seconds(self) -> float:
        """Configured TTL for stale temporary write files in seconds."""
        return self._config.temp_ttl_seconds

    def _validate_key(self, key: StorageObjectKey) -> str:
        """Re-validate key type and canonical UUID format before any FS access."""
        if not isinstance(key, StorageObjectKey):
            raise InvalidStorageObjectKeyError("Object key must be a StorageObjectKey instance.")
        return validate_object_key_string(key.value)

    def _ensure_root_and_objects_dir(self, *, create: bool) -> bool:
        """Validate (and optionally create) root and ``objects/`` without symlinks."""
        if _is_reparse_or_symlink(self._root_dir):
            raise StorageUnavailableError("Storage root cannot be a symlink.")
        if create:
            try:
                self._root_dir.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise StorageUnavailableError("Unable to initialize storage root.") from exc
        elif not self._root_dir.exists():
            return False

        if not self._root_dir.is_dir():
            raise StorageUnavailableError("Storage root is not a directory.")

        if _is_reparse_or_symlink(self._objects_dir):
            raise StorageUnavailableError("Storage objects directory cannot be a symlink.")
        if create:
            try:
                self._objects_dir.mkdir(mode=0o700, exist_ok=True)
            except OSError as exc:
                raise StorageUnavailableError("Unable to initialize objects directory.") from exc
        elif not self._objects_dir.exists():
            return False

        resolved_objects = self._objects_dir.resolve(strict=True)
        if not resolved_objects.is_relative_to(self._root_dir):
            raise StorageUnavailableError("Storage objects directory escapes configured root.")
        return True

    def _resolve_prefix_and_blob_path(
        self,
        key: StorageObjectKey,
        *,
        create_prefix: bool,
    ) -> tuple[Path, Path] | None:
        """Resolve validated ``(prefix_dir, blob_path)`` strictly inside storage root."""
        key_str = self._validate_key(key)
        if not self._ensure_root_and_objects_dir(create=create_prefix):
            return None

        prefix_dir = self._objects_dir / key_str[:2]
        if _is_reparse_or_symlink(prefix_dir):
            raise StorageUnavailableError("Storage prefix directory cannot be a symlink.")
        if create_prefix:
            try:
                prefix_dir.mkdir(mode=0o700, exist_ok=True)
            except OSError as exc:
                raise StorageUnavailableError("Unable to create storage prefix directory.") from exc
        elif not prefix_dir.exists():
            return None

        if not prefix_dir.is_dir():
            raise StorageUnavailableError("Storage prefix entry is not a directory.")

        resolved_prefix = prefix_dir.resolve(strict=True)
        if not resolved_prefix.is_relative_to(self._root_dir):
            raise StorageUnavailableError("Storage prefix escapes configured root.")

        blob_path = resolved_prefix / f"{key_str}{_BLOB_SUFFIX}"
        if _is_reparse_or_symlink(blob_path):
            raise StorageUnavailableError("Managed object path cannot be a symlink.")
        if blob_path.exists():
            if not blob_path.is_file():
                raise StorageUnavailableError("Managed object entry is not a regular file.")
            try:
                resolved_blob = blob_path.resolve(strict=True)
            except FileNotFoundError:
                return None if not create_prefix else (resolved_prefix, blob_path)
            if (
                not resolved_blob.is_relative_to(self._root_dir)
                or resolved_blob.parent != resolved_prefix
            ):
                if os.name == "nt" and not blob_path.exists():
                    return None if not create_prefix else (resolved_prefix, blob_path)
                raise StorageUnavailableError("Managed object escapes configured root.")
            return resolved_prefix, resolved_blob

        # Non-existent target still must stay inside the validated prefix dir.
        candidate_resolved = blob_path.resolve(strict=False)
        if (
            not candidate_resolved.is_relative_to(self._root_dir)
            or candidate_resolved.parent != resolved_prefix
        ):
            raise StorageUnavailableError("Managed object escapes configured root.")
        return resolved_prefix, candidate_resolved

    def _open_blob_readonly_fd(self, blob_path: Path) -> BinaryIO:
        """Open a managed blob file read-only with symlink protection."""
        if _is_reparse_or_symlink(blob_path):
            raise StorageUnavailableError("Managed object path cannot be a symlink.")
        flags = os.O_RDONLY | _O_BINARY | _O_NOFOLLOW
        try:
            fd = os.open(blob_path, flags)
        except FileNotFoundError as exc:
            raise StorageObjectNotFoundError() from exc
        except OSError as exc:
            raise StorageUnavailableError("Unable to open storage object for reading.") from exc
        return os.fdopen(fd, "rb")

    def _register_active_temp(self, temp_name: str) -> None:
        with self._active_temp_lock:
            self._active_temp_names.add(temp_name)

    def _unregister_active_temp(self, temp_name: str) -> None:
        with self._active_temp_lock:
            self._active_temp_names.discard(temp_name)

    def _is_active_temp(self, temp_name: str) -> bool:
        with self._active_temp_lock:
            return temp_name in self._active_temp_names

    def put_object(
        self,
        data: BinaryIO | Iterable[bytes],
        *,
        key: StorageObjectKey | None = None,
        content_type: str | None = None,
        max_bytes: int | None = None,
    ) -> StorageObjectMetadata:
        """Atomically stream data to an immutable local blob file without overwrite."""
        object_key = StorageObjectKey.generate() if key is None else key
        key_str = self._validate_key(object_key)
        normalized_content_type = _normalize_content_type(content_type)

        effective_max_bytes = self._config.max_object_size_bytes
        if max_bytes is not None:
            if max_bytes < 1:
                raise ValueError("max_bytes must be at least 1.")
            effective_max_bytes = min(effective_max_bytes, max_bytes)

        paths = self._resolve_prefix_and_blob_path(object_key, create_prefix=True)
        assert paths is not None  # create_prefix=True always returns paths or raises
        prefix_dir, final_path = paths

        if final_path.exists():
            raise StorageObjectAlreadyExistsError()

        temp_name = f".{key_str}.{uuid4().hex[:16]}.ada.tmp"
        temp_path = prefix_dir / temp_name
        temp_linked = False
        total_bytes = 0
        hasher = hashlib.sha256()
        lock_acquired = False
        handle: BinaryIO | None = None

        self._register_active_temp(temp_name)
        try:
            flags = os.O_RDWR | os.O_CREAT | os.O_EXCL | _O_BINARY | _O_NOFOLLOW
            try:
                fd = os.open(temp_path, flags, 0o600)
            except OSError as exc:
                raise translate_write_os_error(exc) from exc

            handle = os.fdopen(fd, "w+b")
            # Acquire OS advisory/byte-range lock immediately and hold it THROUGH
            # os.link() so a cross-process cleanup cannot unlink an active writer
            # (even after flush/fsync and even when write duration exceeds TTL).
            lock_acquired = _try_acquire_exclusive_file_lock(handle.fileno())
            if not lock_acquired and os.name in {"posix", "nt"}:
                raise StorageWriteError("Unable to acquire exclusive lock for temporary file.")

            try:
                for chunk in _iter_source_chunks(data, self._config.chunk_size_bytes):
                    next_size = total_bytes + len(chunk)
                    if next_size > effective_max_bytes:
                        raise StorageObjectTooLargeError()
                    handle.write(chunk)
                    hasher.update(chunk)
                    total_bytes = next_size
                handle.flush()
                os.fsync(handle.fileno())
            except StorageError:
                raise
            except OSError as exc:
                raise translate_write_os_error(exc) from exc
            except Exception as exc:
                raise StorageWriteError("Source stream failed during write.") from exc

            # Exclusive atomic publish without overwrite while temp handle + lock remain held.
            if _is_reparse_or_symlink(final_path):
                raise StorageUnavailableError("Managed object path cannot be a symlink.")
            try:
                os.link(temp_path, final_path)
                temp_linked = True
            except FileExistsError as exc:
                raise StorageObjectAlreadyExistsError() from exc
            except OSError as exc:
                raise translate_write_os_error(exc) from exc

            # Release lock and close handle before unlinking temp_path (required on Windows).
            if lock_acquired:
                _release_file_lock(handle.fileno())
                lock_acquired = False
            handle.close()
            handle = None

            # From this point onward the immutable final object IS committed.
            # Failures in temp unlink or dir fsync MUST NOT mislead the caller into
            # believing the object was not published.
            try:
                os.unlink(temp_path)
            except OSError:
                logger.warning(
                    "Temporary file unlink failed after atomic link",
                    extra={"event": "storage_temp_unlink_warning", "object_key": key_str},
                )

            _fsync_directory_if_supported(prefix_dir)

            created_at = datetime.now(UTC)
            digest = hasher.hexdigest()
            logger.info(
                "Storage object stored",
                extra={
                    "event": "storage_object_created",
                    "object_key": key_str,
                    "size_bytes": total_bytes,
                },
            )
            return StorageObjectMetadata(
                key=object_key,
                size_bytes=total_bytes,
                sha256=digest,
                created_at=created_at,
                content_type=normalized_content_type,
            )
        finally:
            if handle is not None:
                if lock_acquired:
                    _release_file_lock(handle.fileno())
                with suppress(OSError):
                    handle.close()
            if not temp_linked and temp_path.exists():
                try:
                    os.unlink(temp_path)
                except OSError:
                    logger.warning(
                        "Failed to remove temporary file after aborted write",
                        extra={"event": "storage_temp_cleanup_warning", "object_key": key_str},
                    )
            self._unregister_active_temp(temp_name)

    @contextmanager
    def open_read(
        self,
        key: StorageObjectKey,
        *,
        expected_sha256: str | None = None,
    ) -> Iterator[BinaryIO]:
        """Open a managed object read-only, optionally verifying SHA-256 first."""
        paths = self._resolve_prefix_and_blob_path(key, create_prefix=False)
        if paths is None:
            raise StorageObjectNotFoundError()
        _, blob_path = paths
        if not blob_path.exists():
            raise StorageObjectNotFoundError()

        normalized_expected = (
            normalize_sha256_hex(expected_sha256) if expected_sha256 is not None else None
        )
        handle = self._open_blob_readonly_fd(blob_path)
        try:
            if normalized_expected is not None:
                actual, _ = compute_stream_sha256_and_size(
                    handle, chunk_size=self._config.chunk_size_bytes
                )
                if not digests_match(actual, normalized_expected):
                    raise StorageIntegrityMismatchError()
                handle.seek(0)
            yield handle
        finally:
            handle.close()

    def iter_chunks(
        self,
        key: StorageObjectKey,
        *,
        chunk_size: int | None = None,
        expected_sha256: str | None = None,
    ) -> Iterator[bytes]:
        """Stream a managed object in bounded byte chunks with optional single-pass hashing."""
        effective_chunk = self._config.chunk_size_bytes if chunk_size is None else chunk_size
        if effective_chunk < 1:
            raise ValueError("chunk_size must be at least 1.")
        effective_chunk = min(effective_chunk, self._config.chunk_size_bytes)

        normalized_expected = (
            normalize_sha256_hex(expected_sha256) if expected_sha256 is not None else None
        )
        paths = self._resolve_prefix_and_blob_path(key, create_prefix=False)
        if paths is None:
            raise StorageObjectNotFoundError()
        _, blob_path = paths
        if not blob_path.exists():
            raise StorageObjectNotFoundError()

        hasher = hashlib.sha256() if normalized_expected is not None else None
        handle = self._open_blob_readonly_fd(blob_path)
        try:
            while True:
                chunk = handle.read(effective_chunk)
                if not chunk:
                    break
                if hasher is not None:
                    hasher.update(chunk)
                yield chunk
            if (
                normalized_expected is not None
                and hasher is not None
                and not digests_match(hasher.hexdigest(), normalized_expected)
            ):
                raise StorageIntegrityMismatchError()
        finally:
            handle.close()

    def get_metadata(self, key: StorageObjectKey) -> StorageObjectMetadata:
        """Compute verified size, SHA-256 checksum, and UTC creation timestamp."""
        paths = self._resolve_prefix_and_blob_path(key, create_prefix=False)
        if paths is None:
            raise StorageObjectNotFoundError()
        _, blob_path = paths
        if not blob_path.exists():
            raise StorageObjectNotFoundError()

        handle = self._open_blob_readonly_fd(blob_path)
        try:
            stat_result = os.fstat(handle.fileno())
            digest, size_bytes = compute_stream_sha256_and_size(
                handle, chunk_size=self._config.chunk_size_bytes
            )
        finally:
            handle.close()

        created_at = datetime.fromtimestamp(stat_result.st_mtime, tz=UTC)
        return StorageObjectMetadata(
            key=key,
            size_bytes=size_bytes,
            sha256=digest,
            created_at=created_at,
            content_type=None,
        )

    def exists(self, key: StorageObjectKey) -> bool:
        """Return True if a regular managed blob file exists for the given key."""
        paths = self._resolve_prefix_and_blob_path(key, create_prefix=False)
        if paths is None:
            return False
        _, blob_path = paths
        return blob_path.exists()

    def verify_integrity(self, key: StorageObjectKey, expected_sha256: str) -> bool:
        """Verify stored object contents against ``expected_sha256`` in constant time."""
        normalized_expected = normalize_sha256_hex(expected_sha256)
        meta = self.get_metadata(key)
        return digests_match(meta.sha256, normalized_expected)

    def delete_object(self, key: StorageObjectKey) -> bool:
        """Safely remove a managed object file inside the configured storage root."""
        key_str = self._validate_key(key)
        paths = self._resolve_prefix_and_blob_path(key, create_prefix=False)
        if paths is None:
            return False
        prefix_dir, blob_path = paths
        if not blob_path.exists():
            return False

        try:
            os.unlink(blob_path)
        except FileNotFoundError:
            return False
        except PermissionError as exc:
            # On Windows NTFS, unlinking a file concurrently marked DELETE_PENDING
            # can raise PermissionError instead of FileNotFoundError.
            if os.name == "nt" and not blob_path.exists():
                return False
            raise StorageDeleteError("Unable to delete storage object.") from exc
        except OSError as exc:
            raise StorageDeleteError("Unable to delete storage object.") from exc

        _fsync_directory_if_supported(prefix_dir)
        logger.info(
            "Storage object deleted",
            extra={"event": "storage_object_deleted", "object_key": key_str},
        )
        return True

    def cleanup_stale_temp_files(
        self,
        *,
        ttl_seconds: float | None = None,
    ) -> StorageCleanupResult:
        """Remove expired managed ``.ada.tmp`` files without touching final ``.blob`` objects.

        NOTE: Final-object orphan reconciliation requires a persistent artifact
        metadata registry in PostgreSQL (future Dataset/Artifact Management task).
        This method intentionally removes ONLY expired temporary write files.
        """
        effective_ttl = self._config.temp_ttl_seconds if ttl_seconds is None else ttl_seconds
        if effective_ttl < 0:
            raise ValueError("ttl_seconds cannot be negative.")

        if not self._ensure_root_and_objects_dir(create=False):
            return StorageCleanupResult(
                removed_count=0,
                skipped_recent_count=0,
                skipped_active_count=0,
                failed_count=0,
            )

        cutoff = time.time() - effective_ttl
        removed = 0
        skipped_recent = 0
        skipped_active = 0
        failed = 0

        try:
            prefix_entries = list(os.scandir(self._objects_dir))
        except OSError as exc:
            raise StorageUnavailableError("Unable to scan storage objects directory.") from exc

        for prefix_entry in prefix_entries:
            if not _PREFIX_DIR_PATTERN.fullmatch(prefix_entry.name):
                continue
            prefix_path = Path(prefix_entry.path)
            if _is_reparse_or_symlink(prefix_path):
                logger.warning(
                    "Skipped symlink inside storage objects directory",
                    extra={"event": "storage_cleanup_skipped_symlink"},
                )
                continue
            if not prefix_entry.is_dir(follow_symlinks=False):
                continue
            resolved_prefix = prefix_path.resolve(strict=True)
            if not resolved_prefix.is_relative_to(self._root_dir):
                continue

            try:
                file_entries = list(os.scandir(resolved_prefix))
            except OSError:
                failed += 1
                continue

            dir_modified = False
            for file_entry in file_entries:
                if not _TEMP_FILE_PATTERN.fullmatch(file_entry.name):
                    continue
                if self._is_active_temp(file_entry.name):
                    skipped_active += 1
                    continue

                candidate = resolved_prefix / file_entry.name
                if _is_reparse_or_symlink(candidate):
                    logger.warning(
                        "Skipped symlink temporary file during cleanup",
                        extra={"event": "storage_cleanup_skipped_symlink"},
                    )
                    continue

                try:
                    if not file_entry.is_file(follow_symlinks=False):
                        continue
                except FileNotFoundError:
                    continue
                except OSError:
                    failed += 1
                    continue

                # Open without following symlinks, acquire an exclusive OS lock,
                # and inspect mtime via fstat() on the locked descriptor so active
                # writers in other processes are never unlinked (including POSIX).
                probe_flags = os.O_RDWR | _O_BINARY | _O_NOFOLLOW
                probe_fd = -1
                probe_locked = False
                try:
                    try:
                        probe_fd = os.open(candidate, probe_flags)
                    except FileNotFoundError:
                        continue
                    except PermissionError:
                        # On Windows an active exclusive handle may block opening.
                        skipped_active += 1
                        continue
                    except OSError:
                        failed += 1
                        continue

                    probe_locked = _try_acquire_exclusive_file_lock(probe_fd)
                    if not probe_locked:
                        skipped_active += 1
                        continue

                    stat_result = os.fstat(probe_fd)
                    if not stat.S_ISREG(stat_result.st_mode):
                        continue
                    if stat_result.st_mtime > cutoff:
                        skipped_recent += 1
                        continue

                    if os.name == "posix":
                        # Keep flock held across unlink on POSIX to eliminate races.
                        if stat_result.st_nlink == 0:
                            continue
                        try:
                            os.unlink(candidate)
                            removed += 1
                            dir_modified = True
                        except FileNotFoundError:
                            continue
                        except OSError:
                            failed += 1
                    else:
                        # On Windows close handle before unlinking; PermissionError
                        # indicates another live handle still references the file.
                        _release_file_lock(probe_fd)
                        probe_locked = False
                        os.close(probe_fd)
                        probe_fd = -1
                        try:
                            os.unlink(candidate)
                            removed += 1
                            dir_modified = True
                        except FileNotFoundError:
                            continue
                        except PermissionError:
                            skipped_active += 1
                        except OSError:
                            failed += 1
                except OSError:
                    failed += 1
                finally:
                    if probe_fd >= 0:
                        if probe_locked:
                            _release_file_lock(probe_fd)
                        with suppress(OSError):
                            os.close(probe_fd)

            if dir_modified:
                _fsync_directory_if_supported(resolved_prefix)

        logger.info(
            "Storage temporary file cleanup finished",
            extra={
                "event": "storage_temp_cleanup_completed",
                "removed_count": removed,
                "skipped_recent_count": skipped_recent,
                "skipped_active_count": skipped_active,
                "failed_count": failed,
            },
        )
        return StorageCleanupResult(
            removed_count=removed,
            skipped_recent_count=skipped_recent,
            skipped_active_count=skipped_active,
            failed_count=failed,
        )
