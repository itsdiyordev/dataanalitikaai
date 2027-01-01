"""Safe storage error exports and OS-error translation helpers.

Re-exports the canonical exception classes from ``ports.storage`` so that
``isinstance`` checks remain identical across architectural boundaries.
"""

from autonomous_data_analyst.ports.storage import (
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


def translate_write_os_error(exc: OSError) -> StorageError:
    """Map low-level filesystem write errors to safe storage exceptions."""
    if isinstance(exc, FileExistsError):
        return StorageObjectAlreadyExistsError()
    return StorageWriteError("Failed to write storage object due to a storage error.")


__all__ = [
    "InvalidStorageObjectKeyError",
    "StorageDeleteError",
    "StorageError",
    "StorageIntegrityMismatchError",
    "StorageObjectAlreadyExistsError",
    "StorageObjectNotFoundError",
    "StorageObjectTooLargeError",
    "StorageUnavailableError",
    "StorageWriteError",
    "translate_write_os_error",
]
