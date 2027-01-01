"""Dependency-inversion port interfaces."""

from autonomous_data_analyst.ports.storage import (
    InvalidStorageObjectKeyError,
    StorageBackend,
    StorageCleanupResult,
    StorageDeleteError,
    StorageError,
    StorageIntegrityMismatchError,
    StorageObjectAlreadyExistsError,
    StorageObjectKey,
    StorageObjectMetadata,
    StorageObjectNotFoundError,
    StorageObjectTooLargeError,
    StorageUnavailableError,
    StorageWriteError,
)

__all__ = [
    "InvalidStorageObjectKeyError",
    "StorageBackend",
    "StorageCleanupResult",
    "StorageDeleteError",
    "StorageError",
    "StorageIntegrityMismatchError",
    "StorageObjectAlreadyExistsError",
    "StorageObjectKey",
    "StorageObjectMetadata",
    "StorageObjectNotFoundError",
    "StorageObjectTooLargeError",
    "StorageUnavailableError",
    "StorageWriteError",
]
