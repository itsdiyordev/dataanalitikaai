"""Private, quota-enforced temporary file manager for Taskiq ingestion worker (TASK 2.4).

Guarantees:
- Distinguishes logical ``reserved_bytes``, actual ``written_bytes``, and
  ``available_quota`` inside a single process-wide lock (no unbounded registry).
- Reserves capacity atomically BEFORE any temporary write hits disk.
- Supports atomic incremental reservation growth (``TempReservation.grow()``)
  and strict per-write enforcement via ``QuotaEnforcedBinaryWriter``.
- Enforces reservation ownership so one task cannot release or mutate another
  task's reservation.
- Continues checking actual OS free disk space against unconsumed reserved bytes
  plus the requested allocation/growth.
- Releases reservations idempotently and cleans up files in ``finally`` blocks,
  including on exceptions and task cancellation.
"""

from __future__ import annotations

import io
import logging
import os
import shutil
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from types import TracebackType
from typing import Any, BinaryIO
from uuid import uuid4

logger = logging.getLogger("taskiq_worker.ingestion.temp_store")

_TEMP_PREFIX = "ada_ing_"
_STALE_TTL_SECONDS = 3600.0


class TempQuotaExceededError(Exception):
    """Raised when a temp allocation, growth, or write would exceed quota or disk."""


class TempReservation:
    """Owner-bound, idempotent handle representing reserved temp bytes."""

    def __init__(self, store: WorkerTempStore, reserved_bytes: int, owner: str) -> None:
        self._store = store
        self._owner = owner
        self._reserved_bytes = reserved_bytes
        self._written_bytes = 0
        self._released = False

    @property
    def owner(self) -> str:
        return self._owner

    @property
    def reserved_bytes(self) -> int:
        with self._store._lock:
            return self._reserved_bytes

    @property
    def written_bytes(self) -> int:
        with self._store._lock:
            return self._written_bytes

    @property
    def available_in_reservation(self) -> int:
        with self._store._lock:
            return max(0, self._reserved_bytes - self._written_bytes)

    @property
    def is_released(self) -> bool:
        with self._store._lock:
            return self._released

    def _check_active_and_owner_locked(self, owner: str | None) -> None:
        if self._released:
            raise ValueError("Temporary storage reservation has already been released.")
        if owner is not None and owner != self._owner:
            raise PermissionError("Reservation belongs to a different owner.")

    def grow(self, additional_bytes: int, *, owner: str | None = None) -> int:
        """Atomically increase this reservation if aggregate quota and disk permit."""
        if isinstance(additional_bytes, bool) or not isinstance(additional_bytes, int):
            raise ValueError("additional_bytes must be a non-negative integer.")
        if additional_bytes < 0:
            raise ValueError("additional_bytes must be non-negative.")
        with self._store._lock:
            self._check_active_and_owner_locked(owner)
            if additional_bytes > 0:
                self._store._validate_capacity_locked(additional_bytes)
                self._reserved_bytes += additional_bytes
                self._store._reserved_bytes += additional_bytes
            return self._reserved_bytes

    def record_write(self, byte_count: int, *, owner: str | None = None) -> int:
        """Account for ``byte_count`` new bytes BEFORE they are written to disk.

        Automatically attempts atomic reservation growth if needed. Raises
        ``TempQuotaExceededError`` without mutating state if quota/disk forbids it.
        Returns the number of bytes newly grown (0 if covered by existing reserve).
        """
        if byte_count <= 0:
            return 0
        with self._store._lock:
            self._check_active_and_owner_locked(owner)
            projected_file_total = self._written_bytes + byte_count
            deficit = projected_file_total - self._reserved_bytes
            grown = 0
            if deficit > 0:
                self._store._validate_capacity_locked(deficit)
                self._reserved_bytes += deficit
                self._store._reserved_bytes += deficit
                grown = deficit
            self._written_bytes += byte_count
            self._store._written_bytes += byte_count
            return grown

    def rollback_write(self, byte_count: int) -> None:
        """Revert accounted bytes when an underlying OS write fails or writes short."""
        if byte_count <= 0:
            return
        with self._store._lock:
            if self._released:
                return
            delta = min(byte_count, self._written_bytes)
            self._written_bytes -= delta
            self._store._written_bytes = max(0, self._store._written_bytes - delta)

    def release(self, *, owner: str | None = None) -> None:
        """Release reserved bytes exactly once (safe to call repeatedly)."""
        with self._store._lock:
            if owner is not None and owner != self._owner:
                raise PermissionError("Reservation belongs to a different owner.")
            if self._released:
                return
            self._released = True
            self._store._reserved_bytes = max(0, self._store._reserved_bytes - self._reserved_bytes)
            self._store._written_bytes = max(0, self._store._written_bytes - self._written_bytes)
            self._store._active_count = max(0, self._store._active_count - 1)

    def __enter__(self) -> TempReservation:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.release()


class QuotaEnforcedBinaryWriter(io.RawIOBase):
    """Seekable binary writer enforcing ``TempReservation`` before every OS write.

    Compatible with both streaming HTTP downloads and ``pyarrow.parquet.ParquetWriter``.
    """

    def __init__(
        self,
        fh: BinaryIO,
        reservation: TempReservation,
        *,
        owner: str | None = None,
    ) -> None:
        super().__init__()
        self._fh = fh
        self._reservation = reservation
        self._owner = owner
        self._pos = 0
        self._file_size = 0
        self.quota_error: TempQuotaExceededError | None = None
        self.write_error: BaseException | None = None

    @property
    def file_size(self) -> int:
        return self._file_size

    def writable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return self._fh.seekable()

    def readable(self) -> bool:
        return False

    def tell(self) -> int:
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        new_pos = self._fh.seek(offset, whence)
        self._pos = new_pos
        return new_pos

    def write(self, b: Any) -> int:
        data = memoryview(b).tobytes()
        length = len(data)
        if length == 0:
            return 0
        new_end = self._pos + length
        growth = max(0, new_end - self._file_size)
        if growth > 0:
            try:
                self._reservation.record_write(growth, owner=self._owner)
            except TempQuotaExceededError as exc:
                self.quota_error = exc
                raise
        try:
            written = self._fh.write(data)
        except BaseException as exc:
            if growth > 0:
                self._reservation.rollback_write(growth)
            self.write_error = exc
            raise
        actual_written = length if written is None else written
        if growth > 0 and actual_written < length:
            actual_growth = max(0, (self._pos + actual_written) - self._file_size)
            self._reservation.rollback_write(max(0, growth - actual_growth))
        self._pos += actual_written
        if self._pos > self._file_size:
            self._file_size = self._pos
        return actual_written

    def flush(self) -> None:
        if not self.closed and not self._fh.closed:
            self._fh.flush()

    def close(self) -> None:
        if not self.closed:
            try:
                if not self._fh.closed:
                    self._fh.flush()
            finally:
                try:
                    super().close()
                finally:
                    if not self._fh.closed:
                        self._fh.close()


class ManagedTempFile:
    """Private temp file bound strictly to a ``TempReservation`` and owner."""

    def __init__(self, path: Path, reservation: TempReservation, *, owner: str | None) -> None:
        self._path = path
        self._reservation = reservation
        self._owner = owner
        self._bytes_written = 0
        self._writers: list[QuotaEnforcedBinaryWriter] = []

    @property
    def path(self) -> Path:
        return self._path

    @property
    def bytes_written(self) -> int:
        return self._bytes_written

    @contextmanager
    def open_writer(self) -> Iterator[QuotaEnforcedBinaryWriter]:
        """Yield a quota-enforced binary writer backed by this private temp file."""
        fh = self._path.open("wb")
        writer = QuotaEnforcedBinaryWriter(fh, self._reservation, owner=self._owner)
        self._writers.append(writer)
        try:
            yield writer
        finally:
            self._bytes_written = max(self._bytes_written, writer.file_size)
            writer.close()

    def close_all_writers(self) -> None:
        for writer in self._writers:
            with suppress(OSError):
                writer.close()


class WorkerTempStore:
    """Manages private seekable temporary files with strict aggregate quota."""

    def __init__(self, *, base_dir: str | None = None, max_total_bytes: int) -> None:
        if isinstance(max_total_bytes, bool) or not isinstance(max_total_bytes, int):
            raise ValueError("max_total_bytes must be a positive integer.")
        if max_total_bytes <= 0:
            raise ValueError("max_total_bytes must be greater than zero.")
        if base_dir is not None:
            root = Path(base_dir).resolve(strict=False)
        else:
            root = Path(tempfile.gettempdir()).resolve(strict=False) / "ada_taskiq_ingestion"
        root.mkdir(parents=True, exist_ok=True)
        with suppress(OSError):
            os.chmod(root, 0o700)
        self._root = root
        self._max_total_bytes = max_total_bytes
        self._lock = threading.Lock()
        self._reserved_bytes = 0
        self._written_bytes = 0
        self._active_count = 0

    @property
    def root(self) -> Path:
        return self._root

    @property
    def max_total_bytes(self) -> int:
        return self._max_total_bytes

    @property
    def reserved_bytes(self) -> int:
        with self._lock:
            return self._reserved_bytes

    @property
    def written_bytes(self) -> int:
        with self._lock:
            return self._written_bytes

    @property
    def available_quota(self) -> int:
        with self._lock:
            return max(0, self._max_total_bytes - self._reserved_bytes)

    @property
    def active_reservation_count(self) -> int:
        with self._lock:
            return self._active_count

    def _safe_temp_path(self, suffix: str) -> Path:
        safe_suffix = suffix if suffix in (".raw", ".parquet") else ".tmp"
        candidate = (self._root / f"{_TEMP_PREFIX}{uuid4().hex}{safe_suffix}").resolve(strict=False)
        if candidate.parent != self._root:
            raise ValueError("Resolved temp path escapes worker temp root.")
        return candidate

    def cleanup_abandoned(self, *, ttl_seconds: float = _STALE_TTL_SECONDS) -> int:
        """Delete stale abandoned temp files left by crashed worker processes."""
        now = time.time()
        removed = 0
        for entry in self._root.iterdir():
            if not entry.name.startswith(_TEMP_PREFIX) or entry.is_symlink() or not entry.is_file():
                continue
            try:
                if (now - entry.stat().st_mtime) >= ttl_seconds:
                    entry.unlink(missing_ok=True)
                    removed += 1
            except OSError:
                continue
        if removed:
            logger.info(
                "Cleaned abandoned worker temp files",
                extra={"event": "worker_temp_cleanup", "removed_count": removed},
            )
        return removed

    def _validate_capacity_locked(self, additional_bytes: int) -> None:
        if isinstance(additional_bytes, bool) or not isinstance(additional_bytes, int):
            raise ValueError("required_bytes must be a non-negative integer.")
        if additional_bytes < 0:
            raise ValueError("required_bytes must be non-negative.")
        projected_reserved = self._reserved_bytes + additional_bytes
        if projected_reserved > self._max_total_bytes:
            raise TempQuotaExceededError(
                "Aggregate temp reservation would exceed worker temp quota."
            )
        # Only unconsumed reserved bytes are not yet reflected in OS disk_usage().free.
        pending_unwritten = max(0, self._reserved_bytes - self._written_bytes)
        required_free = pending_unwritten + additional_bytes
        usage = shutil.disk_usage(self._root)
        if usage.free < required_free:
            raise TempQuotaExceededError("Insufficient free disk space in worker temp directory.")

    def check_free_space(self, required_bytes: int) -> None:
        """Validate logical aggregate quota and actual free disk space without reserving."""
        with self._lock:
            self._validate_capacity_locked(required_bytes)

    def reserve(self, required_bytes: int, *, owner: str | None = None) -> TempReservation:
        """Atomically reserve aggregate temp capacity against quota and free disk space."""
        resolved_owner = owner if owner is not None else f"owner-{uuid4().hex}"
        with self._lock:
            self._validate_capacity_locked(required_bytes)
            self._reserved_bytes += required_bytes
            self._active_count += 1
            return TempReservation(self, required_bytes, resolved_owner)

    def release(self, reservation: TempReservation, *, owner: str) -> None:
        """Release a reservation strictly verifying owner identity."""
        reservation.release(owner=owner)

    def reset_reservations(self) -> int:
        """Reset leaked process-local reservations during controlled shutdown."""
        with self._lock:
            previous = self._reserved_bytes
            self._reserved_bytes = 0
            self._written_bytes = 0
            self._active_count = 0
        if previous:
            logger.warning(
                "Cleared outstanding temp reservations on shutdown",
                extra={"event": "worker_temp_reservations_reset", "cleared_bytes": previous},
            )
        return previous

    @contextmanager
    def allocate_managed_file(
        self,
        reservation: TempReservation,
        *,
        suffix: str,
        owner: str | None = None,
    ) -> Iterator[ManagedTempFile]:
        """Yield a private temp file bound to ``reservation``; delete it in ``finally``."""
        with self._lock:
            reservation._check_active_and_owner_locked(owner)
        path = self._safe_temp_path(suffix)
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.close(fd)
        managed = ManagedTempFile(path, reservation, owner=owner)
        try:
            yield managed
        finally:
            managed.close_all_writers()
            removed = False
            try:
                path.unlink(missing_ok=True)
                removed = True
            except OSError:
                logger.warning(
                    "Failed to remove worker temp file",
                    extra={"event": "worker_temp_remove_failed"},
                )
            if removed and managed.bytes_written > 0:
                reservation.rollback_write(managed.bytes_written)

    @contextmanager
    def allocate_file(self, *, suffix: str) -> Iterator[Path]:
        """Yield a private unique seekable temp file path and delete it in ``finally``."""
        path = self._safe_temp_path(suffix)
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.close(fd)
        try:
            yield path
        finally:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                logger.warning(
                    "Failed to remove worker temp file",
                    extra={"event": "worker_temp_remove_failed"},
                )
