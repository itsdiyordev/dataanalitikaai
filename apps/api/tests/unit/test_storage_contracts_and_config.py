"""Unit tests for storage contracts, integrity helpers, config, and app provider."""

import hashlib
import io
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.storage import (
    InvalidStorageObjectKeyError,
    LocalFilesystemStorageBackend,
    LocalStorageConfig,
    StorageObjectKey,
    StorageObjectMetadata,
    StorageUnavailableError,
    create_storage_backend,
    get_storage_backend,
)
from autonomous_data_analyst.infrastructure.storage.integrity import (
    compute_stream_sha256_and_size,
    digests_match,
    verify_stream_sha256,
)
from autonomous_data_analyst.ports import StorageBackend

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def test_storage_object_key_generate_and_parse() -> None:
    key = StorageObjectKey.generate()
    reparsed = StorageObjectKey.parse(key.value)
    assert reparsed == key
    assert str(key) == key.value
    assert "/" not in key.value
    assert "\\" not in key.value


@pytest.mark.parametrize(
    "bad_key",
    [
        "",
        "   ",
        "../secret",
        "..\\secret",
        "../../etc/passwd",
        "/etc/passwd",
        "C:\\Windows\\System32\\cmd.exe",
        "D:/data/file.csv",
        "objects/aa/11111111-1111-4111-8111-111111111111.blob",
        "11111111-1111-4111-8111-111111111111.blob",
        "11111111-1111-4111-8111-111111111111\x00",
        "11111111-1111-4111-8111-111111111111 ",
        "11111111-1111-4111-8111-11111111111A",  # uppercase rejected
        "11111111111141118111111111111111",  # missing dashes
        "not-a-uuid",
    ],
)
def test_storage_object_key_rejects_invalid_and_traversal_values(bad_key: str) -> None:
    with pytest.raises(InvalidStorageObjectKeyError):
        StorageObjectKey.parse(bad_key)
    with pytest.raises(InvalidStorageObjectKeyError):
        StorageObjectKey(bad_key)


def test_storage_object_key_rejects_non_string() -> None:
    with pytest.raises(InvalidStorageObjectKeyError):
        StorageObjectKey.parse(cast(Any, 12345))


def test_storage_object_metadata_validation() -> None:
    key = StorageObjectKey.generate()
    meta = StorageObjectMetadata(
        key=key,
        size_bytes=0,
        sha256=EMPTY_SHA256,
        created_at=datetime.now(UTC),
        content_type="application/octet-stream",
    )
    assert meta.size_bytes == 0

    with pytest.raises(ValueError, match="negative"):
        StorageObjectMetadata(
            key=key,
            size_bytes=-1,
            sha256=EMPTY_SHA256,
            created_at=datetime.now(UTC),
        )

    with pytest.raises(ValueError, match="64 hexadecimal"):
        StorageObjectMetadata(
            key=key,
            size_bytes=0,
            sha256="not-a-hash",
            created_at=datetime.now(UTC),
        )

    with pytest.raises(ValueError, match="timezone-aware"):
        StorageObjectMetadata(
            key=key,
            size_bytes=0,
            sha256=EMPTY_SHA256,
            created_at=datetime(2027, 1, 1, 0, 0, 0),
        )


def test_integrity_helpers() -> None:
    payload = b"autonomous-analytics-storage-check"
    expected = hashlib.sha256(payload).hexdigest()

    digest, size = compute_stream_sha256_and_size(io.BytesIO(payload), chunk_size=8)
    assert digest == expected
    assert size == len(payload)
    assert digests_match(digest, expected.upper()) is True
    assert digests_match(digest, EMPTY_SHA256) is False

    ok, actual, read_size = verify_stream_sha256(io.BytesIO(payload), expected, chunk_size=5)
    assert ok is True
    assert actual == expected
    assert read_size == len(payload)

    bad_ok, _, _ = verify_stream_sha256(io.BytesIO(b"corrupted"), expected, chunk_size=5)
    assert bad_ok is False


def test_storage_settings_defaults_and_validation(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, APP_ENV=AppEnv.TEST)
    assert settings.storage_backend == "local"
    assert settings.storage_local_root == "app_storage"
    assert settings.storage_max_object_size_bytes == 104_857_600
    assert settings.storage_temp_ttl_seconds == 3600
    assert settings.storage_chunk_size_bytes == 1_048_576

    safe_dir = tmp_path / "custom_storage"
    valid_settings = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        STORAGE_LOCAL_ROOT=str(safe_dir),
        STORAGE_MAX_OBJECT_SIZE_BYTES=4096,
        STORAGE_TEMP_TTL_SECONDS=60,
        STORAGE_CHUNK_SIZE_BYTES=4096,
    )
    assert valid_settings.storage_local_root == str(safe_dir)

    for forbidden_root in [
        "",
        "   ",
        "bad\x00path",
        ".git/objects",
        "apps/web/public/uploads",
        "apps/web/src/assets",
        "apps/api/src/data",
    ]:
        with pytest.raises(ValidationError):
            Settings(_env_file=None, APP_ENV=AppEnv.TEST, STORAGE_LOCAL_ROOT=forbidden_root)


def test_storage_local_config_validation(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="max_object_size_bytes"):
        LocalStorageConfig(root_dir=tmp_path, max_object_size_bytes=0)
    with pytest.raises(ValueError, match="temp_ttl_seconds"):
        LocalStorageConfig(root_dir=tmp_path, temp_ttl_seconds=-1)
    with pytest.raises(ValueError, match="chunk_size_bytes"):
        LocalStorageConfig(root_dir=tmp_path, chunk_size_bytes=0)


def test_app_registers_storage_backend_lazily_without_creating_dir(tmp_path: Path) -> None:
    target_root = tmp_path / "lazy_storage_root"
    settings = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        STORAGE_LOCAL_ROOT=str(target_root),
    )
    app = create_app(settings)
    backend = app.state.storage_backend
    assert isinstance(backend, LocalFilesystemStorageBackend)
    assert isinstance(backend, StorageBackend)
    assert not target_root.exists()

    fake_request = SimpleNamespace(app=app)
    assert get_storage_backend(cast(Any, fake_request)) is backend

    empty_app = SimpleNamespace(state=SimpleNamespace())
    with pytest.raises(StorageUnavailableError):
        get_storage_backend(cast(Any, SimpleNamespace(app=empty_app)))

    factory_backend = create_storage_backend(settings)
    assert isinstance(factory_backend, LocalFilesystemStorageBackend)
