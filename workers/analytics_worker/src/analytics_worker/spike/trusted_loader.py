"""Host-side trusted Parquet loader enforcing workspace scope, path, symlink, and SHA-256 checks.

NOTE (TASK 1.11):
This in-memory registry models the future production StorageBackend + Dataset Registry
boundary. It does NOT replace production PostgreSQL authorization, immutable storage
keys, or OS-level read-only mounts.
"""

import hashlib
import io
import os
import re
from pathlib import Path, PureWindowsPath

import pyarrow.parquet as pq

from analytics_worker.spike.models import (
    ApprovedDatasetEntry,
    ArtifactIntegrityError,
    DatasetAccessDeniedError,
    DatasetReference,
    LoadedParquetArtifact,
    UnsafePathError,
)

_RELATION_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")


def compute_file_sha256(path: Path) -> str:
    """Compute SHA-256 hex digest of a file without modifying it."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class TrustedParquetLoader:
    """Resolves approved dataset references and loads Parquet into an in-memory Arrow table."""

    def __init__(
        self,
        *,
        allowed_root: Path,
        approved_registry: dict[DatasetReference, ApprovedDatasetEntry],
    ) -> None:
        self._allowed_root = allowed_root.resolve(strict=True)
        self._registry = dict(approved_registry)

    def _validate_and_resolve(self, relative_path: str) -> Path:
        if "\x00" in relative_path or not relative_path.strip():
            raise UnsafePathError("Empty or NUL-containing artifact path rejected.")

        # Reject absolute POSIX paths, Windows drive paths, UNC paths, and `..` segments.
        raw_norm = relative_path.replace("\\", "/")
        win_path = PureWindowsPath(relative_path)
        if (
            raw_norm.startswith("/")
            or win_path.is_absolute()
            or bool(win_path.drive)
            or raw_norm.startswith("//")
        ):
            raise UnsafePathError("Absolute or drive-anchored artifact paths are rejected.")

        parts = [p for p in raw_norm.split("/") if p]
        if not parts or any(p == ".." for p in parts):
            raise UnsafePathError("Path traversal segments are rejected.")

        current = self._allowed_root
        for part in parts:
            current = current / part
            if current.is_symlink():
                raise UnsafePathError("Symlink component rejected inside artifact root.")

        try:
            resolved = current.resolve(strict=True)
        except OSError as exc:
            raise UnsafePathError("Artifact path could not be safely resolved.") from exc

        if not resolved.is_relative_to(self._allowed_root):
            raise UnsafePathError("Resolved path escapes allowed artifact root.")
        if not resolved.is_file():
            raise UnsafePathError("Resolved artifact is not a regular file.")
        return resolved

    def _read_verified_bytes(self, resolved: Path) -> bytes:
        flags = os.O_RDONLY
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        try:
            fd = os.open(resolved, flags)
        except OSError as exc:
            raise UnsafePathError(
                "Unable to safely open artifact without following symlinks."
            ) from exc
        with os.fdopen(fd, "rb") as fh:
            return fh.read()

    def load(
        self,
        *,
        caller_workspace_id: str,
        ref: DatasetReference,
    ) -> LoadedParquetArtifact:
        """Authorize, integrity-check, and load an approved Parquet dataset into Arrow."""
        if ref.workspace_id != caller_workspace_id:
            raise DatasetAccessDeniedError("Cross-workspace dataset reference rejected.")

        entry = self._registry.get(ref)
        if entry is None:
            raise DatasetAccessDeniedError("Dataset reference is not approved.")

        if not _RELATION_RE.fullmatch(entry.logical_relation):
            raise UnsafePathError("Invalid logical relation identifier.")

        resolved = self._validate_and_resolve(entry.relative_path)
        raw_bytes = self._read_verified_bytes(resolved)
        actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha256 != entry.expected_sha256:
            raise ArtifactIntegrityError("Parquet artifact SHA-256 mismatch.")

        table = pq.read_table(io.BytesIO(raw_bytes))
        return LoadedParquetArtifact(
            ref=ref,
            logical_relation=entry.logical_relation,
            sha256=actual_sha256,
            table=table,
        )
