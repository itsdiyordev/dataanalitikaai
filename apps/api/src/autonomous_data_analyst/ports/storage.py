"""Renderer- and backend-independent object storage port contracts (ADR-005).

Application services interact exclusively with opaque ``StorageObjectKey`` values
and never receive physical filesystem paths. Future S3-compatible adapters must
implement ``StorageBackend`` without requiring changes to domain logic.

Note on async FastAPI handlers:
    This port is intentionally synchronous to avoid unnecessary async filesystem
    dependencies. Async application services MUST run potentially large or slow
    storage calls in a worker thread (e.g. ``anyio.to_thread.run_sync`` or
    ``asyncio.to_thread``) rather than blocking the event loop.
"""

from collections.abc import Iterable, Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from re import compile as re_compile
from typing import BinaryIO, Protocol, runtime_checkable
from uuid import UUID, uuid4

_CANONICAL_UUID_PATTERN = re_compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
_SHA256_HEX_PATTERN = re_compile(r"^[0-9a-f]{64}$")


class StorageError(Exception):
    """Base class for all safe, domain-level storage failures.

    Error messages MUST NOT contain physical filesystem paths, OS error strings,
    or sensitive object contents.
    """

    error_code: str = "STORAGE_ERROR"

    def __init__(self, message: str | None = None, *, error_code: str | None = None) -> None:
        if error_code is not None:
            self.error_code = error_code
        super().__init__(message or "Storage operation failed.")


class InvalidStorageObjectKeyError(StorageError):
    """Raised when an object key is malformed or violates opaque UUID constraints."""

    error_code = "STORAGE_INVALID_OBJECT_KEY"

    def __init__(self, message: str = "Invalid storage object key.") -> None:
        super().__init__(message)


class StorageObjectNotFoundError(StorageError):
    """Raised when a requested object key does not exist in storage."""

    error_code = "STORAGE_OBJECT_NOT_FOUND"

    def __init__(self, message: str = "Storage object not found.") -> None:
        super().__init__(message)


class StorageObjectAlreadyExistsError(StorageError):
    """Raised when attempting to overwrite an immutable existing object key."""

    error_code = "STORAGE_OBJECT_ALREADY_EXISTS"

    def __init__(self, message: str = "Storage object already exists.") -> None:
        super().__init__(message)


class StorageObjectTooLargeError(StorageError):
    """Raised when a streamed object exceeds the configured maximum byte size."""

    error_code = "STORAGE_OBJECT_TOO_LARGE"

    def __init__(self, message: str = "Storage object exceeds maximum allowed size.") -> None:
        super().__init__(message)


class StorageIntegrityMismatchError(StorageError):
    """Raised when computed object checksum does not match the expected SHA-256."""

    error_code = "STORAGE_INTEGRITY_MISMATCH"

    def __init__(self, message: str = "Storage object integrity check failed.") -> None:
        super().__init__(message)


class StorageUnavailableError(StorageError):
    """Raised when the underlying storage backend cannot be accessed safely."""

    error_code = "STORAGE_UNAVAILABLE"

    def __init__(self, message: str = "Storage backend is unavailable.") -> None:
        super().__init__(message)


class StorageWriteError(StorageError):
    """Raised when writing or atomically finalizing an object fails."""

    error_code = "STORAGE_WRITE_FAILED"

    def __init__(self, message: str = "Failed to write storage object.") -> None:
        super().__init__(message)


class StorageDeleteError(StorageError):
    """Raised when deleting a managed storage object fails."""

    error_code = "STORAGE_DELETE_FAILED"

    def __init__(self, message: str = "Failed to delete storage object.") -> None:
        super().__init__(message)


def validate_object_key_string(raw_key: str) -> str:
    """Validate that a raw string is a canonical lowercase UUID with no path components."""
    if not isinstance(raw_key, str):
        raise InvalidStorageObjectKeyError("Storage object key must be a string.")
    if not _CANONICAL_UUID_PATTERN.fullmatch(raw_key):
        raise InvalidStorageObjectKeyError("Storage object key must be a canonical lowercase UUID.")
    try:
        parsed = UUID(raw_key)
    except ValueError as exc:
        raise InvalidStorageObjectKeyError("Storage object key must be a valid UUID.") from exc
    if str(parsed) != raw_key:
        raise InvalidStorageObjectKeyError(
            "Storage object key must use canonical lowercase UUID format."
        )
    return raw_key


def normalize_sha256_hex(expected_sha256: str) -> str:
    """Validate and normalize a SHA-256 hex digest to 64 lowercase characters."""
    if not isinstance(expected_sha256, str):
        raise ValueError("Expected SHA-256 digest must be a string.")
    normalized = expected_sha256.strip().lower()
    if not _SHA256_HEX_PATTERN.fullmatch(normalized):
        raise ValueError("Expected SHA-256 digest must be 64 hexadecimal characters.")
    return normalized


@dataclass(frozen=True, slots=True)
class StorageObjectKey:
    """Opaque application-generated object identifier (UUID-based).

    Does not represent or expose any physical filesystem path.
    """

    value: str

    def __post_init__(self) -> None:
        validate_object_key_string(self.value)

    @classmethod
    def generate(cls) -> "StorageObjectKey":
        """Generate a fresh opaque UUIDv4 storage object key."""
        return cls(value=str(uuid4()))

    @classmethod
    def parse(cls, raw_key: str) -> "StorageObjectKey":
        """Construct and validate a ``StorageObjectKey`` from a raw string."""
        return cls(value=validate_object_key_string(raw_key))

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True)
class StorageObjectMetadata:
    """Verified metadata returned by a ``StorageBackend``.

    Original user filenames and workspace authorization belong to future
    application metadata tables in PostgreSQL, not to the storage adapter.
    """

    key: StorageObjectKey
    size_bytes: int
    sha256: str
    created_at: datetime
    content_type: str | None = None

    def __post_init__(self) -> None:
        if self.size_bytes < 0:
            raise ValueError("Object size_bytes cannot be negative.")
        normalize_sha256_hex(self.sha256)
        if self.created_at.tzinfo is None or self.created_at.utcoffset() is None:
            raise ValueError("Object created_at timestamp must be timezone-aware (UTC).")


@dataclass(frozen=True, slots=True)
class StorageCleanupResult:
    """Summary returned after a stale temporary-file cleanup sweep."""

    removed_count: int
    skipped_recent_count: int
    skipped_active_count: int
    failed_count: int


@runtime_checkable
class StorageBackend(Protocol):
    """Port interface for immutable binary object storage."""

    def put_object(
        self,
        data: BinaryIO | Iterable[bytes],
        *,
        key: StorageObjectKey | None = None,
        content_type: str | None = None,
        max_bytes: int | None = None,
    ) -> StorageObjectMetadata:
        """Atomically store streamed bytes under an immutable opaque key."""
        ...

    def open_read(
        self,
        key: StorageObjectKey,
        *,
        expected_sha256: str | None = None,
    ) -> AbstractContextManager[BinaryIO]:
        """Open a read-only stream for a managed object.

        Integrity semantics:
        - When ``expected_sha256`` is provided, the entire object is stream-verified
          *before* the context manager yields the handle positioned at byte 0; a
          mismatch raises ``StorageIntegrityMismatchError``. Early exit from the
          context manager closes the handle cleanly.
        - When ``expected_sha256`` is omitted (``None``), no integrity verification
          is performed.
        """
        ...

    def iter_chunks(
        self,
        key: StorageObjectKey,
        *,
        chunk_size: int | None = None,
        expected_sha256: str | None = None,
    ) -> Iterator[bytes]:
        """Yield bounded byte chunks from a managed object (single-pass streaming).

        Integrity semantics:
        - When ``expected_sha256`` is provided, hashing completes **only** when the
          iterator is exhausted to ``StopIteration``; a mismatch raises
          ``StorageIntegrityMismatchError`` at EOF.
        - A partially consumed or explicitly closed iterator (``iter.close()`` or
          early ``break``) is **NOT** integrity-verified; the underlying file handle
          is closed cleanly without raising.
        - Callers requiring pre-read verification before consuming any byte MUST use
          ``open_read(..., expected_sha256=...)`` or ``verify_integrity(...)``.
        """
        ...

    def get_metadata(self, key: StorageObjectKey) -> StorageObjectMetadata:
        """Return verified metadata (size, SHA-256, UTC timestamp) for an object."""
        ...

    def exists(self, key: StorageObjectKey) -> bool:
        """Check whether an object exists under the given opaque key."""
        ...

    def verify_integrity(self, key: StorageObjectKey, expected_sha256: str) -> bool:
        """Return True iff the stored object's SHA-256 matches ``expected_sha256``."""
        ...

    def delete_object(self, key: StorageObjectKey) -> bool:
        """Delete a managed object. Returns True if removed, False if already absent."""
        ...

    def cleanup_stale_temp_files(self, *, ttl_seconds: float | None = None) -> StorageCleanupResult:
        """Remove expired temporary write artifacts without touching final objects."""
        ...
