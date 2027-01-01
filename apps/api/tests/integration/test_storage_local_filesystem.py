"""Integration tests for LocalFilesystemStorageBackend (atomic, security, streaming, cleanup)."""

from __future__ import annotations

import hashlib
import io
import os
import threading
import time
import tracemalloc
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest

import autonomous_data_analyst.infrastructure.storage.local_filesystem as local_fs_module
from autonomous_data_analyst.infrastructure.storage import (
    InvalidStorageObjectKeyError,
    LocalFilesystemStorageBackend,
    LocalStorageConfig,
    StorageIntegrityMismatchError,
    StorageObjectAlreadyExistsError,
    StorageObjectKey,
    StorageObjectNotFoundError,
    StorageObjectTooLargeError,
    StorageUnavailableError,
    StorageWriteError,
)

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def _make_backend(
    root: Path,
    *,
    max_object_size_bytes: int = 16 * 1024 * 1024,
    temp_ttl_seconds: float = 3600.0,
    chunk_size_bytes: int = 64 * 1024,
) -> LocalFilesystemStorageBackend:
    return LocalFilesystemStorageBackend(
        LocalStorageConfig(
            root_dir=root,
            max_object_size_bytes=max_object_size_bytes,
            temp_ttl_seconds=temp_ttl_seconds,
            chunk_size_bytes=chunk_size_bytes,
        )
    )


def _blob_path(root: Path, key: StorageObjectKey) -> Path:
    return root / "objects" / key.value[:2] / f"{key.value}.blob"


def _list_temp_files(root: Path) -> list[Path]:
    objects_dir = root / "objects"
    if not objects_dir.exists():
        return []
    return list(objects_dir.rglob("*.ada.tmp"))


def _try_create_symlink(link_path: Path, target: Path, *, is_dir: bool) -> bool:
    try:
        link_path.symlink_to(target, target_is_directory=is_dir)
        return True
    except OSError:
        return False


def test_storage_crud_contract_and_empty_file(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root)

    payload = b"hello, autonomous analytics!\n" * 10
    expected_sha = hashlib.sha256(payload).hexdigest()

    meta = backend.put_object(io.BytesIO(payload), content_type="text/plain")
    assert meta.size_bytes == len(payload)
    assert meta.sha256 == expected_sha
    assert meta.content_type == "text/plain"
    assert meta.created_at.tzinfo is not None
    assert backend.exists(meta.key) is True
    assert _list_temp_files(root) == []

    # Physical layout uses opaque UUID prefix buckets, never raw filenames
    assert _blob_path(root, meta.key).is_file()

    # Streaming read matches exact content
    with backend.open_read(meta.key, expected_sha256=expected_sha) as handle:
        assert handle.read() == payload

    assert b"".join(backend.iter_chunks(meta.key, chunk_size=13, expected_sha256=expected_sha)) == (
        payload
    )

    fetched_meta = backend.get_metadata(meta.key)
    assert fetched_meta.key == meta.key
    assert fetched_meta.size_bytes == len(payload)
    assert fetched_meta.sha256 == expected_sha
    assert fetched_meta.content_type is None

    # Empty object handling
    empty_meta = backend.put_object(io.BytesIO(b""))
    assert empty_meta.size_bytes == 0
    assert empty_meta.sha256 == EMPTY_SHA256
    with backend.open_read(empty_meta.key, expected_sha256=EMPTY_SHA256) as handle:
        assert handle.read() == b""

    # Deletion
    assert backend.delete_object(meta.key) is True
    assert backend.exists(meta.key) is False
    assert backend.delete_object(meta.key) is False

    # Missing object behaviors
    missing_key = StorageObjectKey.generate()
    assert backend.exists(missing_key) is False
    with pytest.raises(StorageObjectNotFoundError):
        backend.get_metadata(missing_key)
    with pytest.raises(StorageObjectNotFoundError), backend.open_read(missing_key):
        pass
    with pytest.raises(StorageObjectNotFoundError):
        list(backend.iter_chunks(missing_key))
    with pytest.raises(StorageObjectNotFoundError):
        backend.verify_integrity(missing_key, EMPTY_SHA256)


def test_atomic_write_stages_in_same_dir_and_cleans_up_on_failure(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root, chunk_size_bytes=16)
    key = StorageObjectKey.generate()

    saw_temp_in_same_dir = False
    final_path = _blob_path(root, key)

    def interrupted_source() -> Iterator[bytes]:
        nonlocal saw_temp_in_same_dir
        yield b"first-chunk-1234"
        temps = _list_temp_files(root)
        assert len(temps) == 1
        assert temps[0].parent == final_path.parent
        assert not final_path.exists()
        saw_temp_in_same_dir = True
        raise RuntimeError("simulated network interruption")

    with pytest.raises(StorageWriteError) as exc_info:
        backend.put_object(interrupted_source(), key=key)

    assert saw_temp_in_same_dir is True
    assert not final_path.exists()
    assert _list_temp_files(root) == []
    assert str(root) not in str(exc_info.value)


def test_atomic_write_prevents_overwrite_and_handles_link_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root)
    key = StorageObjectKey.generate()

    first_meta = backend.put_object(b"immutable-v1" for _ in range(1))
    # Re-test using explicit key
    backend.put_object(io.BytesIO(b"immutable-original"), key=key)
    with pytest.raises(StorageObjectAlreadyExistsError):
        backend.put_object(io.BytesIO(b"overwrite-attempt"), key=key)

    with backend.open_read(key) as handle:
        assert handle.read() == b"immutable-original"
    assert _list_temp_files(root) == []
    assert backend.exists(first_meta.key) is True

    # Simulate OS error during atomic os.link finalization
    def fail_link(_src: os.PathLike[str] | str, _dst: os.PathLike[str] | str) -> None:
        raise OSError("disk full simulated /secret/host/path")

    fail_key = StorageObjectKey.generate()
    monkeypatch.setattr(local_fs_module.os, "link", fail_link)
    with pytest.raises(StorageWriteError) as exc_info:
        backend.put_object(io.BytesIO(b"will-not-publish"), key=fail_key)
    assert not _blob_path(root, fail_key).exists()
    assert _list_temp_files(root) == []
    assert "/secret/host/path" not in str(exc_info.value)
    assert str(root) not in str(exc_info.value)


def test_integrity_detects_modification_and_truncation(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root, chunk_size_bytes=16)

    meta = backend.put_object(io.BytesIO(b"0123456789abcdef" * 4))
    assert backend.verify_integrity(meta.key, meta.sha256) is True

    # Tamper with content (same length)
    blob = _blob_path(root, meta.key)
    raw = bytearray(blob.read_bytes())
    raw[10] ^= 0xFF
    blob.write_bytes(bytes(raw))

    assert backend.verify_integrity(meta.key, meta.sha256) is False
    with (
        pytest.raises(StorageIntegrityMismatchError),
        backend.open_read(meta.key, expected_sha256=meta.sha256),
    ):
        pass
    with pytest.raises(StorageIntegrityMismatchError):
        list(backend.iter_chunks(meta.key, expected_sha256=meta.sha256))

    # Truncate object
    blob.write_bytes(bytes(raw[:12]))
    assert backend.verify_integrity(meta.key, meta.sha256) is False
    with (
        pytest.raises(StorageIntegrityMismatchError),
        backend.open_read(meta.key, expected_sha256=meta.sha256),
    ):
        pass


def test_security_rejects_invalid_keys_and_symlink_escapes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "storage"
    outside = tmp_path / "outside_secret.txt"
    outside.write_bytes(b"TOP_SECRET")

    backend = _make_backend(root)
    for bad in [
        "../outside_secret.txt",
        "..\\outside_secret.txt",
        str(outside),
        "C:\\Windows\\win.ini",
        "aa/bb/cc",
    ]:
        with pytest.raises(InvalidStorageObjectKeyError):
            backend.exists(cast(Any, bad))
        with pytest.raises(InvalidStorageObjectKeyError):
            backend.delete_object(cast(Any, bad))

    # Test real OS symlink escape if host permits creating symlinks
    key = StorageObjectKey.generate()
    prefix_dir = root / "objects" / key.value[:2]
    prefix_dir.mkdir(parents=True, exist_ok=True)
    symlink_blob = prefix_dir / f"{key.value}.blob"
    created_symlink = _try_create_symlink(symlink_blob, outside, is_dir=False)
    if created_symlink:
        with pytest.raises(StorageUnavailableError) as exc_info, backend.open_read(key):
            pass
        assert str(root) not in str(exc_info.value)
        assert str(outside) not in str(exc_info.value)
        with pytest.raises(StorageUnavailableError):
            backend.delete_object(key)
        assert outside.read_bytes() == b"TOP_SECRET"
        symlink_blob.unlink()
    else:
        # Windows hosts without Developer Mode / SeCreateSymbolicLinkPrivilege block symlink().
        # Verify the exact reparse/symlink rejection branch deterministically via monkeypatch.
        meta = backend.put_object(io.BytesIO(b"safe-data"), key=key)
        blob = _blob_path(root, meta.key)
        monkeypatch.setattr(
            local_fs_module,
            "_is_reparse_or_symlink",
            lambda p: p == blob,
        )
        with pytest.raises(StorageUnavailableError) as exc_info, backend.open_read(meta.key):
            pass
        assert str(root) not in str(exc_info.value)
        with pytest.raises(StorageUnavailableError):
            backend.delete_object(meta.key)
        assert blob.exists()


def test_security_rejects_symlink_storage_root_if_detected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "storage_root"
    root.mkdir()
    monkeypatch.setattr(local_fs_module, "_is_reparse_or_symlink", lambda p: p == root)
    with pytest.raises(StorageUnavailableError) as exc_info:
        _make_backend(root)
    assert str(root) not in str(exc_info.value)


def test_streaming_bounded_chunks_size_limit_and_memory(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    chunk_size = 64 * 1024
    total_size = 4 * 1024 * 1024  # 4 MiB across 64 chunks
    backend = _make_backend(
        root,
        max_object_size_bytes=5 * 1024 * 1024,
        chunk_size_bytes=chunk_size,
    )

    requested_read_sizes: list[int] = []

    class TrackingStream:
        def __init__(self, remaining: int) -> None:
            self._remaining = remaining
            self._hasher = hashlib.sha256()

        def read(self, size: int = -1) -> bytes:
            requested_read_sizes.append(size)
            if self._remaining <= 0:
                return b""
            n = min(size, self._remaining)
            self._remaining -= n
            data = b"A" * n
            self._hasher.update(data)
            return data

        def digest(self) -> str:
            return self._hasher.hexdigest()

    src = TrackingStream(total_size)
    tracemalloc.start()
    try:
        meta = backend.put_object(cast(Any, src))
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert all(0 < s <= chunk_size for s in requested_read_sizes)
    assert meta.size_bytes == total_size
    assert meta.sha256 == src.digest()
    # Peak memory during streaming write must stay far smaller than total 4 MiB object
    assert peak_bytes < total_size // 2

    # Enforce backend max_object_size_bytes mid-stream
    oversized = TrackingStream(6 * 1024 * 1024)
    with pytest.raises(StorageObjectTooLargeError):
        backend.put_object(cast(Any, oversized))
    assert _list_temp_files(root) == []

    # Enforce stricter caller max_bytes
    with pytest.raises(StorageObjectTooLargeError):
        backend.put_object(io.BytesIO(b"x" * 1025), max_bytes=1024)
    assert _list_temp_files(root) == []


def test_cleanup_removes_only_expired_inactive_temp_files(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    sibling_dir = tmp_path / "sibling"
    sibling_dir.mkdir()
    outside_tmp = sibling_dir / ".11111111-1111-4111-8111-111111111111.0123456789abcdef.ada.tmp"
    outside_tmp.write_bytes(b"keep-outside")

    backend = _make_backend(root, temp_ttl_seconds=60.0)
    final_meta = backend.put_object(io.BytesIO(b"permanent-object"))

    prefix_dir = root / "objects" / final_meta.key.value[:2]
    expired_tmp = prefix_dir / f".{final_meta.key.value}.1111111111111111.ada.tmp"
    expired_tmp.write_bytes(b"stale")
    old_time = time.time() - 120.0
    os.utime(expired_tmp, (old_time, old_time))

    recent_tmp = prefix_dir / f".{final_meta.key.value}.2222222222222222.ada.tmp"
    recent_tmp.write_bytes(b"fresh")

    unmatched_file = prefix_dir / "notes.txt"
    unmatched_file.write_bytes(b"ignore-me")

    # Simulate an active in-process write while cleanup runs with ttl_seconds=0
    write_started = threading.Event()
    allow_finish = threading.Event()
    active_key = StorageObjectKey.generate()
    active_error: list[BaseException] = []

    def slow_source() -> Iterator[bytes]:
        yield b"in-progress"
        write_started.set()
        allow_finish.wait(timeout=5.0)
        yield b"-complete"

    def writer() -> None:
        try:
            backend.put_object(slow_source(), key=active_key)
        except BaseException as exc:  # pragma: no cover - captured for assertion
            active_error.append(exc)

    thread = threading.Thread(target=writer)
    thread.start()
    try:
        assert write_started.wait(timeout=5.0)
        result = backend.cleanup_stale_temp_files(ttl_seconds=60.0)
        assert result.removed_count == 1
        assert result.skipped_recent_count == 1
        assert result.skipped_active_count == 1
        assert result.failed_count == 0
    finally:
        allow_finish.set()
        thread.join(timeout=5.0)

    assert not active_error
    assert not expired_tmp.exists()
    assert recent_tmp.exists()
    assert unmatched_file.exists()
    assert outside_tmp.exists()
    assert backend.exists(final_meta.key) is True
    assert backend.exists(active_key) is True
    with backend.open_read(active_key) as handle:
        assert handle.read() == b"in-progress-complete"
