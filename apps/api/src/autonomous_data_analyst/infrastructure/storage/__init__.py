"""Storage infrastructure package and backend factory (TASK 1.6)."""

from pathlib import Path
from typing import TYPE_CHECKING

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
)
from autonomous_data_analyst.infrastructure.storage.local_filesystem import (
    LocalFilesystemStorageBackend,
)
from autonomous_data_analyst.infrastructure.storage.models import (
    LocalStorageConfig,
    StorageCleanupResult,
    StorageObjectKey,
    StorageObjectMetadata,
)
from autonomous_data_analyst.ports.storage import StorageBackend

if TYPE_CHECKING:
    from fastapi import Request

    from autonomous_data_analyst.bootstrap.config import Settings


def create_storage_backend(settings: "Settings") -> StorageBackend:
    """Create the configured ``StorageBackend`` instance from application settings."""
    if settings.storage_backend == "local":
        config = LocalStorageConfig(
            root_dir=Path(settings.storage_local_root),
            max_object_size_bytes=settings.storage_max_object_size_bytes,
            temp_ttl_seconds=float(settings.storage_temp_ttl_seconds),
            chunk_size_bytes=settings.storage_chunk_size_bytes,
        )
        return LocalFilesystemStorageBackend(config)
    raise StorageUnavailableError(f"Unsupported storage backend: {settings.storage_backend!r}.")


def get_storage_backend(request: "Request") -> StorageBackend:
    """FastAPI dependency returning the application's configured ``StorageBackend``."""
    backend: object = getattr(request.app.state, "storage_backend", None)
    if not isinstance(backend, StorageBackend):
        raise StorageUnavailableError("Storage backend is not configured.")
    return backend


__all__ = [
    "InvalidStorageObjectKeyError",
    "LocalFilesystemStorageBackend",
    "LocalStorageConfig",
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
    "create_storage_backend",
    "get_storage_backend",
]
