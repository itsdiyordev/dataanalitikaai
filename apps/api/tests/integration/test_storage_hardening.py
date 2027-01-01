"""Hardening tests: cross-process cleanup safety, streaming integrity, and failure semantics."""

from __future__ import annotations

import hashlib
import io
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

import autonomous_data_analyst.infrastructure.storage.local_filesystem as local_fs_module
from autonomous_data_analyst.infrastructure.storage import (
    LocalFilesystemStorageBackend,
    LocalStorageConfig,
    StorageIntegrityMismatchError,
    StorageObjectKey,
    StorageUnavailableError,
    StorageWriteError,
)

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()

_SUBPROCESS_WRITER_CODE = """
import hashlib, sys
from pathlib import Path
from autonomous_data_analyst.infrastructure.storage import (
    LocalFilesystemStorageBackend, LocalStorageConfig, StorageObjectKey,
)

root = Path(sys.argv[1])
key = StorageObjectKey.parse(sys.argv[2])
mode = sys.argv[3]  # "nonempty" or "empty"
backend = LocalFilesystemStorageBackend(
    LocalStorageConfig(root_dir=root, max_object_size_bytes=1024 * 1024, chunk_size_bytes=16)
)

def chunks():
    if mode == "nonempty":
        yield b"chunk-one-123456"
    print("LOCKED", flush=True)
    line = sys.stdin.readline()
    if mode == "nonempty":
        yield b"chunk-two-abcdef"
    assert line.strip() == "FINISH"

meta = backend.put_object(chunks(), key=key)
print(f"DONE {meta.size_bytes} {meta.sha256}", flush=True)
"""


def _make_backend(
    root: Path,
    *,
    temp_ttl_seconds: float = 3600.0,
    chunk_size_bytes: int = 16,
) -> LocalFilesystemStorageBackend:
    return LocalFilesystemStorageBackend(
        LocalStorageConfig(
            root_dir=root,
            max_object_size_bytes=1024 * 1024,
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


@pytest.mark.parametrize("mode", ["nonempty", "empty"])
def test_cross_process_active_writer_protected_past_ttl(tmp_path: Path, mode: str) -> None:
    root = tmp_path / "storage"
    key = StorageObjectKey.generate()
    backend = _make_backend(root, temp_ttl_seconds=0.25)

    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    with subprocess.Popen(
        [sys.executable, "-c", _SUBPROCESS_WRITER_CODE, str(root), key.value, mode],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    ) as proc:
        try:
            assert proc.stdout is not None and proc.stdin is not None
            ready_line = proc.stdout.readline().strip()
            assert ready_line == "LOCKED", f"Unexpected child output: {ready_line!r}"

            # Wait strictly longer than ttl_seconds while child writer holds the lock.
            time.sleep(0.45)

            temps_before = _list_temp_files(root)
            assert len(temps_before) == 1
            assert not _blob_path(root, key).exists()

            # Different OS process runs cleanup; must NOT delete the active writer's temp file.
            cleanup = backend.cleanup_stale_temp_files(ttl_seconds=0.25)
            assert cleanup.removed_count == 0
            assert cleanup.skipped_active_count == 1
            assert temps_before[0].exists()

            # Release child writer to complete atomic publication.
            proc.stdin.write("FINISH\n")
            proc.stdin.flush()
            done_line = proc.stdout.readline().strip()
            rc = proc.wait(timeout=10.0)
            stderr_out = proc.stderr.read() if proc.stderr else ""
            assert rc == 0, f"Child failed rc={rc} stderr={stderr_out}"
            expected_bytes = b"" if mode == "empty" else b"chunk-one-123456chunk-two-abcdef"
            expected_sha = hashlib.sha256(expected_bytes).hexdigest()
            assert done_line == f"DONE {len(expected_bytes)} {expected_sha}"

            assert backend.exists(key) is True
            assert _list_temp_files(root) == []
            with backend.open_read(key, expected_sha256=expected_sha) as handle:
                assert handle.read() == expected_bytes
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5.0)


def test_cross_process_crashed_writer_temp_file_is_cleaned(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    key = StorageObjectKey.generate()
    backend = _make_backend(root, temp_ttl_seconds=0.25)

    # Create a recent temp file, an unrelated file, a malformed temp file, and a final blob.
    final_meta = backend.put_object(io.BytesIO(b"final-immutable-data"))
    prefix_dir = root / "objects" / final_meta.key.value[:2]
    recent_tmp = prefix_dir / f".{final_meta.key.value}.aaaaaaaaaaaaaaaa.ada.tmp"
    recent_tmp.write_bytes(b"fresh")
    malformed_tmp = prefix_dir / "bad.ada.tmp"
    malformed_tmp.write_bytes(b"malformed")
    unrelated = prefix_dir / "README.txt"
    unrelated.write_bytes(b"unrelated")

    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    with subprocess.Popen(
        [sys.executable, "-c", _SUBPROCESS_WRITER_CODE, str(root), key.value, "nonempty"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    ) as proc:
        try:
            assert proc.stdout is not None
            assert proc.stdout.readline().strip() == "LOCKED"
            # Simulate hard crash (SIGKILL / TerminateProcess): OS must release lock & handle.
            proc.kill()
            proc.wait(timeout=5.0)
        finally:
            if proc.poll() is None:
                proc.kill()

    crashed_temps = [p for p in _list_temp_files(root) if key.value in p.name]
    assert len(crashed_temps) == 1
    assert not _blob_path(root, key).exists()

    # Backdate the crashed writer's temp file past TTL while recent_tmp stays fresh.
    old_mtime = time.time() - 60.0
    os.utime(crashed_temps[0], (old_mtime, old_mtime))

    cleanup = backend.cleanup_stale_temp_files(ttl_seconds=10.0)
    assert cleanup.removed_count == 1
    assert cleanup.skipped_recent_count == 1
    assert cleanup.failed_count == 0
    assert not crashed_temps[0].exists()
    assert recent_tmp.exists()
    assert malformed_tmp.exists()
    assert unrelated.exists()
    assert backend.exists(final_meta.key) is True


def test_streaming_integrity_semantics_partial_and_closed(tmp_path: Path) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root, chunk_size_bytes=8)

    payload = b"0123456789abcdefghijklmnopqrstuvwxyz"
    valid_sha = hashlib.sha256(payload).hexdigest()
    meta = backend.put_object(io.BytesIO(payload))
    blob = _blob_path(root, meta.key)

    # 1. Valid complete read via open_read and iter_chunks.
    with backend.open_read(meta.key, expected_sha256=valid_sha) as handle:
        assert handle.read() == payload
    assert b"".join(backend.iter_chunks(meta.key, expected_sha256=valid_sha)) == payload

    # 2. Early exit from open_read WITH valid expected_sha256 (already pre-verified).
    with backend.open_read(meta.key, expected_sha256=valid_sha) as handle:
        assert handle.read(4) == b"0123"
    assert handle.closed is True

    # 3. Tamper with stored object.
    corrupted = bytearray(payload)
    corrupted[20] ^= 0xFF
    blob.write_bytes(bytes(corrupted))

    # 4. open_read detects corruption BEFORE yielding even if caller plans not to read.
    with (
        pytest.raises(StorageIntegrityMismatchError),
        backend.open_read(meta.key, expected_sha256=valid_sha),
    ):
        pass

    # 5. Complete iter_chunks detects corruption at EOF.
    with pytest.raises(StorageIntegrityMismatchError):
        list(backend.iter_chunks(meta.key, expected_sha256=valid_sha))

    # 6. Partially consumed iter_chunks is NOT integrity-verified (yields first chunk).
    it_partial = backend.iter_chunks(meta.key, chunk_size=8, expected_sha256=valid_sha)
    first_chunk = next(it_partial)
    assert first_chunk == b"01234567"
    it_partial.close()

    # 7. Explicitly closed iterator before consuming anything closes cleanly.
    it_closed = backend.iter_chunks(meta.key, chunk_size=8, expected_sha256=valid_sha)
    it_closed.close()

    # 8. Omitting expected_sha256 performs no integrity verification.
    with backend.open_read(meta.key) as handle:
        assert handle.read() == bytes(corrupted)
    assert b"".join(backend.iter_chunks(meta.key)) == bytes(corrupted)

    # 9. Empty file with wrong expected_sha256 fails on both APIs.
    empty_meta = backend.put_object(io.BytesIO(b""))
    wrong_sha = hashlib.sha256(b"not-empty").hexdigest()
    with (
        pytest.raises(StorageIntegrityMismatchError),
        backend.open_read(empty_meta.key, expected_sha256=wrong_sha),
    ):
        pass
    with pytest.raises(StorageIntegrityMismatchError):
        list(backend.iter_chunks(empty_meta.key, expected_sha256=wrong_sha))

    # 10. Truncated object detected.
    blob.write_bytes(payload[:5])
    assert backend.verify_integrity(meta.key, valid_sha) is False


def test_post_commit_unlink_failure_returns_metadata_and_is_recoverable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root, temp_ttl_seconds=0.0)
    key = StorageObjectKey.generate()
    payload = b"already-committed-payload"
    expected_sha = hashlib.sha256(payload).hexdigest()

    real_unlink = os.unlink

    def fail_temp_unlink(path: os.PathLike[str] | str) -> None:
        if str(path).endswith(".ada.tmp"):
            raise OSError("simulated unlink failure after commit")
        real_unlink(path)

    monkeypatch.setattr(local_fs_module.os, "unlink", fail_temp_unlink)

    # Object IS published atomically; caller MUST receive valid metadata (not misleading error).
    meta = backend.put_object(io.BytesIO(payload), key=key)
    assert meta.key == key
    assert meta.size_bytes == len(payload)
    assert meta.sha256 == expected_sha
    assert backend.exists(key) is True
    assert len(_list_temp_files(root)) == 1

    # Restore real unlink and run cleanup; leftover hardlinked .ada.tmp is removed safely
    # while the committed .blob stays intact.
    monkeypatch.setattr(local_fs_module.os, "unlink", real_unlink)
    cleanup = backend.cleanup_stale_temp_files(ttl_seconds=0.0)
    assert cleanup.removed_count == 1
    assert _list_temp_files(root) == []
    with backend.open_read(key, expected_sha256=expected_sha) as handle:
        assert handle.read() == payload


def test_lock_failure_and_unknown_platform_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root)
    key = StorageObjectKey.generate()

    # 1. If exclusive lock acquisition fails during put_object on POSIX/NT, fail cleanly.
    monkeypatch.setattr(local_fs_module, "_try_acquire_exclusive_file_lock", lambda _fd: False)
    with pytest.raises(StorageWriteError):
        backend.put_object(io.BytesIO(b"should-not-write"), key=key)
    assert not _blob_path(root, key).exists()
    assert _list_temp_files(root) == []

    # 2. If cleanup cannot acquire lock (including unknown OS fail-closed), skip file safely.
    prefix_dir = root / "objects" / key.value[:2]
    prefix_dir.mkdir(parents=True, exist_ok=True)
    stale_tmp = prefix_dir / f".{key.value}.0123456789abcdef.ada.tmp"
    stale_tmp.write_bytes(b"uncertain")
    old = time.time() - 7200.0
    os.utime(stale_tmp, (old, old))

    result = backend.cleanup_stale_temp_files(ttl_seconds=60.0)
    assert result.removed_count == 0
    assert result.skipped_active_count == 1
    assert stale_tmp.exists()


def test_broken_symlink_storage_root_rejected_on_init(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken_root = tmp_path / "dangling_link"
    assert not broken_root.exists()
    monkeypatch.setattr(local_fs_module, "_is_reparse_or_symlink", lambda p: p == broken_root)
    with pytest.raises(StorageUnavailableError) as exc_info:
        _make_backend(broken_root)
    assert str(broken_root) not in str(exc_info.value)


def test_link_failure_unlocks_closes_and_removes_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "storage"
    backend = _make_backend(root)
    key = StorageObjectKey.generate()

    def boom_link(_src: os.PathLike[str] | str, _dst: os.PathLike[str] | str) -> None:
        raise OSError("link failed")

    monkeypatch.setattr(local_fs_module.os, "link", boom_link)

    def chunks() -> Iterator[bytes]:
        yield b"data-to-rollback"

    with pytest.raises(StorageWriteError):
        backend.put_object(chunks(), key=key)
    assert not _blob_path(root, key).exists()
    assert _list_temp_files(root) == []
