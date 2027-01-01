"""Storage adapter models and local configuration contract."""

from dataclasses import dataclass
from pathlib import Path

from autonomous_data_analyst.ports.storage import (
    StorageCleanupResult,
    StorageObjectKey,
    StorageObjectMetadata,
    normalize_sha256_hex,
    validate_object_key_string,
)


@dataclass(frozen=True, slots=True)
class LocalStorageConfig:
    """Validated configuration passed to ``LocalFilesystemStorageBackend``."""

    root_dir: Path
    max_object_size_bytes: int = 104_857_600
    temp_ttl_seconds: float = 3600.0
    chunk_size_bytes: int = 1_048_576

    def __post_init__(self) -> None:
        if self.max_object_size_bytes < 1:
            raise ValueError("max_object_size_bytes must be at least 1.")
        if self.temp_ttl_seconds < 0:
            raise ValueError("temp_ttl_seconds cannot be negative.")
        if self.chunk_size_bytes < 1:
            raise ValueError("chunk_size_bytes must be at least 1.")


__all__ = [
    "LocalStorageConfig",
    "StorageCleanupResult",
    "StorageObjectKey",
    "StorageObjectMetadata",
    "normalize_sha256_hex",
    "validate_object_key_string",
]
