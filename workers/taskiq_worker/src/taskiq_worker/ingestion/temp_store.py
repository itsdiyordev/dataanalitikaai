"""Private, quota-bounded temporary file manager for Taskiq ingestion worker (TASK 2.4)."""

from __future__ import annotations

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
from uuid import uuid4

logger = logging.getLogger("taskiq_worker.ingestion.temp_store")

_TEMP_PREFIX = "ada_ing_"
_STALE_TTL_SECONDS = 3600.0


class TempQuotaExceededError(Exception):
    """Raised when a temp file or aggregate reservations would exceed quota."""


class TempReservation:
    """Idempotent handle representing reserved temp bytes in ``WorkerTempStore``."""

    def __init__(self, store: WorkerTempStore, reserved_bytes: int) -> None:
        self._store = store
        self._reserved_bytes = reserved_bytes
        self._released = False

    @property
    def reserved_bytes(self) -> int:
        return self._reserved_bytes

    @property
    def is_released(self) -> bool:
        return self._released

    def release(self) -> None:
        """Release reserved bytes exactly once (safe to call repeatedly)."""
        with self._store._lock:
            if self._released:
                return
            self._released = True
            self._store._reserved_bytes = max(0, self._store._reserved_bytes - self._reserved_bytes)

    def __enter__(self) -> TempReservation:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.release()


class WorkerTempStore:
    """Manages private seekable temporary files with aggregate quota reservations."""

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

    def _validate_capacity_locked(self, required_bytes: int) -> None:
        if isinstance(required_bytes, bool) or not isinstance(required_bytes, int):
            raise ValueError("required_bytes must be a non-negative integer.")
        if required_bytes < 0:
            raise ValueError("required_bytes must be non-negative.")
        projected = self._reserved_bytes + required_bytes
        if projected > self._max_total_bytes:
            raise TempQuotaExceededError(
                "Aggregate temp reservation would exceed worker temp quota."
            )
        usage = shutil.disk_usage(self._root)
        if usage.free < projected:
            raise TempQuotaExceededError("Insufficient free disk space in worker temp directory.")

    def check_free_space(self, required_bytes: int) -> None:
        """Validate logical aggregate quota and actual free disk space without reserving."""
        with self._lock:
            self._validate_capacity_locked(required_bytes)

    def reserve(self, required_bytes: int) -> TempReservation:
        """Atomically reserve aggregate temp capacity against quota and free disk space."""
        with self._lock:
            self._validate_capacity_locked(required_bytes)
            self._reserved_bytes += required_bytes
            return TempReservation(self, required_bytes)

    def reset_reservations(self) -> int:
        """Reset leaked process-local reservations during controlled shutdown."""
        with self._lock:
            previous = self._reserved_bytes
            self._reserved_bytes = 0
        if previous:
            logger.warning(
                "Cleared outstanding temp reservations on shutdown",
                extra={"event": "worker_temp_reservations_reset", "cleared_bytes": previous},
            )
        return previous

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
