"""Private, quota-bounded temporary file manager for Taskiq ingestion worker (TASK 2.4)."""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from uuid import uuid4

logger = logging.getLogger("taskiq_worker.ingestion.temp_store")

_TEMP_PREFIX = "ada_ing_"
_STALE_TTL_SECONDS = 3600.0


class TempQuotaExceededError(Exception):
    """Raised when a temp file or process temp directory would exceed quota."""


class WorkerTempStore:
    """Manages restricted seekable temporary files with explicit byte quotas."""

    def __init__(self, *, base_dir: str | None = None, max_total_bytes: int) -> None:
        if base_dir is not None:
            root = Path(base_dir).resolve(strict=False)
        else:
            root = Path(tempfile.gettempdir()).resolve(strict=False) / "ada_taskiq_ingestion"
        root.mkdir(parents=True, exist_ok=True)
        with suppress(OSError):
            os.chmod(root, 0o700)
        self._root = root
        self._max_total_bytes = max_total_bytes

    @property
    def root(self) -> Path:
        return self._root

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

    def check_free_space(self, required_bytes: int) -> None:
        """Fail fast if requested bytes exceed quota or available disk space."""
        if required_bytes > self._max_total_bytes:
            raise TempQuotaExceededError("Required temp size exceeds worker temp quota.")
        usage = shutil.disk_usage(self._root)
        if usage.free < required_bytes:
            raise TempQuotaExceededError("Insufficient free disk space in worker temp directory.")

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
