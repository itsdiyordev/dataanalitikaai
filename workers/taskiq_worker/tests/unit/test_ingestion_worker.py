"""Unit tests for Taskiq Worker ingestion modules & XACK matrix (TASK 2.4)."""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError

from taskiq_worker.ingestion.client import InternalIngestionClient
from taskiq_worker.ingestion.contracts import parse_ingestion_envelope
from taskiq_worker.ingestion.runner import DatasetIngestionRunner
from taskiq_worker.ingestion.temp_store import TempQuotaExceededError, WorkerTempStore
from taskiq_worker.settings import WorkerSettings


def _make_envelope(file_format: str = "csv", sha: str = "a" * 64, size: int = 12) -> Any:
    ver_id = uuid4()
    return parse_ingestion_envelope(
        {
            "outbox_event_id": str(uuid4()),
            "event_type": "dataset.ingestion.requested",
            "schema_version": "1.0",
            "aggregate_type": "dataset_version",
            "aggregate_id": str(ver_id),
            "created_at": "2027-01-02T12:00:00Z",
            "correlation_id": "corr-w1",
            "payload": {
                "workspace_id": str(uuid4()),
                "dataset_id": str(uuid4()),
                "dataset_version_id": str(ver_id),
                "file_format": file_format,
                "raw_sha256": sha,
                "raw_file_size_bytes": size,
                "generation": 1,
                "attempt_reason": "initial_upload",
            },
        }
    )


def test_worker_settings_cross_field_validation() -> None:
    secret = "worker-hmac-secret-well-over-32-bytes!!"
    ok = WorkerSettings(
        _env_file=None,
        INGESTION_ENABLED=True,
        INGESTION_API_BASE_URL="http://127.0.0.1:8000",
        INGESTION_HMAC_ACTIVE_KEY_ID="k1",
        INGESTION_HMAC_ACTIVE_KEY=secret,
        INGESTION_PROCESSING_TIMEOUT_SECONDS=180,
        INGESTION_LEASE_TTL_SECONDS=60,
        INGESTION_HEARTBEAT_INTERVAL_SECONDS=15,
        INGESTION_SHUTDOWN_GRACE_SECONDS=15,
        INGESTION_HTTP_TIMEOUT_SECONDS=10,
        REDIS_PENDING_IDLE_TIMEOUT_MS=300_000,
    )
    assert ok.ingestion_enabled is True

    # Heartbeat too slow (> lease/4)
    with pytest.raises(ValidationError, match="INGESTION_HEARTBEAT_INTERVAL_SECONDS"):
        WorkerSettings(
            _env_file=None,
            INGESTION_ENABLED=True,
            INGESTION_API_BASE_URL="http://127.0.0.1:8000",
            INGESTION_HMAC_ACTIVE_KEY_ID="k1",
            INGESTION_HMAC_ACTIVE_KEY=secret,
            INGESTION_LEASE_TTL_SECONDS=60,
            INGESTION_HEARTBEAT_INTERVAL_SECONDS=20,
        )

    # Worst-case processing >= REDIS_PENDING_IDLE_TIMEOUT_MS / 1000
    with pytest.raises(ValidationError, match="REDIS_PENDING_IDLE_TIMEOUT_MS"):
        WorkerSettings(
            _env_file=None,
            INGESTION_ENABLED=True,
            INGESTION_API_BASE_URL="http://127.0.0.1:8000",
            INGESTION_HMAC_ACTIVE_KEY_ID="k1",
            INGESTION_HMAC_ACTIVE_KEY=secret,
            INGESTION_PROCESSING_TIMEOUT_SECONDS=290,
            INGESTION_SHUTDOWN_GRACE_SECONDS=15,
            INGESTION_HTTP_TIMEOUT_SECONDS=10,
            REDIS_PENDING_IDLE_TIMEOUT_MS=300_000,
        )


def test_temp_store_quota_cleanup_and_finally(tmp_path: Path) -> None:
    store = WorkerTempStore(base_dir=str(tmp_path / "t"), max_total_bytes=10_000_000)
    stale = store.root / "ada_ing_oldfile.raw"
    stale.write_bytes(b"old")
    old_ts = time.time() - 7200
    os.utime(stale, (old_ts, old_ts))
    assert store.cleanup_abandoned(ttl_seconds=3600) == 1
    assert not stale.exists()

    with store.allocate_file(suffix=".raw") as path:
        assert path.parent == store.root
        path.write_bytes(b"data")
    assert not path.exists()

    with pytest.raises(TempQuotaExceededError):
        store.check_free_space(20_000_000)


def test_xack_matrix_and_claim_nonce_uniqueness(tmp_path: Path) -> None:
    seen_nonces: list[str] = []

    def _make_runner(handler: Any) -> DatasetIngestionRunner:
        transport = httpx.MockTransport(handler)
        client = InternalIngestionClient(
            base_url="http://api.internal",
            active_key_id="k1",
            active_key="worker-secret-over-32-bytes-long-12345",
            transport=transport,
        )
        store = WorkerTempStore(base_dir=str(tmp_path / uuid4().hex), max_total_bytes=10_000_000)
        return DatasetIngestionRunner(
            client=client,
            temp_store=store,
            worker_id="w1",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
        )

    async def scenario() -> None:
        env = _make_envelope()

        # 503 REPLAY_PROTECTION_UNAVAILABLE -> MUST NOT XACK!
        def h_503(req: httpx.Request) -> httpx.Response:
            seen_nonces.append(req.headers["X-Internal-Nonce"])
            return httpx.Response(
                503,
                json={
                    "error": {
                        "code": "REPLAY_PROTECTION_UNAVAILABLE",
                        "message": "down",
                        "retryable": True,
                    }
                },
            )

        out_503 = await _make_runner(h_503).run(env)
        assert out_503.should_ack is False
        out_503_b = await _make_runner(h_503).run(env)
        assert out_503_b.should_ack is False
        assert seen_nonces[0] != seen_nonces[1]

        # 409 LEASE_BUSY -> XACK
        out_busy = await _make_runner(
            lambda _: httpx.Response(
                409,
                json={"error": {"code": "LEASE_BUSY", "message": "busy", "retryable": False}},
            )
        ).run(env)
        assert out_busy.should_ack is True and out_busy.status == "skipped_busy"

        # 409 BACKOFF_ACTIVE -> XACK
        out_bo = await _make_runner(
            lambda _: httpx.Response(
                409,
                json={"error": {"code": "BACKOFF_ACTIVE", "message": "wait", "retryable": False}},
            )
        ).run(env)
        assert out_bo.should_ack is True and out_bo.status == "skipped_backoff"

        # 200 skipped_stale_generation -> XACK
        out_stale = await _make_runner(
            lambda _: httpx.Response(
                200,
                json={"decision": "skipped_stale_generation", "current_generation": 2},
            )
        ).run(env)
        assert out_stale.should_ack is True and out_stale.status == "skipped_stale_generation"

        # 200 already_terminal -> XACK
        out_term = await _make_runner(
            lambda _: httpx.Response(
                200,
                json={"decision": "already_terminal", "current_status": "processed"},
            )
        ).run(env)
        assert out_term.should_ack is True and out_term.status == "skipped_terminal"

    asyncio.run(scenario())


def test_runner_csv_to_parquet_end_to_end_via_asgi_mock(tmp_path: Path) -> None:
    csv_bytes = b"id,name,amount\n1,alice,10.5\n2,bob,20.0\n"
    csv_sha = hashlib.sha256(csv_bytes).hexdigest()
    env = _make_envelope("csv", csv_sha, len(csv_bytes))
    captured: dict[str, Any] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/claim"):
            return httpx.Response(
                200,
                json={
                    "decision": "claimed",
                    "attempt_id": str(uuid4()),
                    "lease_token": str(uuid4()),
                    "lease_expires_at": "2027-01-02T12:05:00Z",
                    "capability_token": "tok",
                    "file_format": "csv",
                    "raw_sha256": csv_sha,
                    "raw_file_size_bytes": len(csv_bytes),
                    "attempt_number": 1,
                    "processing_limits": {"max_input_bytes": 10_000_000},
                    "csv_options": {"delimiter": ","},
                },
            )
        if req.url.path.endswith("/raw"):
            return httpx.Response(200, content=csv_bytes)
        if req.url.path.endswith("/status"):
            return httpx.Response(200, json={"status": "converting"})
        if req.url.path.endswith("/parquet"):
            data = req.read()
            assert data.startswith(b"PAR1") and data.endswith(b"PAR1")
            captured["pq_size"] = len(data)
            return httpx.Response(
                200,
                json={
                    "artifact_id": str(uuid4()),
                    "parquet_sha256": req.headers["X-Content-SHA256"],
                    "parquet_file_size_bytes": len(data),
                },
            )
        if req.url.path.endswith("/complete"):
            import json

            captured["complete"] = json.loads(req.read().decode("utf-8"))
            return httpx.Response(
                200,
                json={
                    "status": "processed",
                    "completed_at": "2027-01-02T12:00:05Z",
                    "idempotent_replay": False,
                },
            )
        return httpx.Response(404)

    async def scenario() -> None:
        client = InternalIngestionClient(
            base_url="http://api.internal",
            active_key_id="k1",
            active_key="worker-secret-over-32-bytes-long-12345",
            transport=httpx.MockTransport(handler),
        )
        store = WorkerTempStore(base_dir=str(tmp_path / "run"), max_total_bytes=10_000_000)
        runner = DatasetIngestionRunner(
            client=client,
            temp_store=store,
            worker_id="w1",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
        )
        outcome = await runner.run(env)
        assert outcome.status == "processed"
        assert outcome.should_ack is True
        assert captured["complete"]["row_count"] == 2
        assert captured["complete"]["column_count"] == 3
        assert captured["complete"]["converted_to_parquet"] is True
        assert list(store.root.iterdir()) == []

    asyncio.run(scenario())


def test_parse_ingestion_envelope_rejects_xlsx_and_storage_key() -> None:
    ver_id = uuid4()
    with pytest.raises(ValidationError):
        parse_ingestion_envelope(
            {
                "outbox_event_id": str(uuid4()),
                "event_type": "dataset.ingestion.requested",
                "schema_version": "1.0",
                "aggregate_type": "dataset_version",
                "aggregate_id": str(ver_id),
                "created_at": "2027-01-02T12:00:00Z",
                "correlation_id": None,
                "payload": {
                    "workspace_id": str(uuid4()),
                    "dataset_id": str(uuid4()),
                    "dataset_version_id": str(ver_id),
                    "file_format": "xlsx",
                    "raw_sha256": "a" * 64,
                    "raw_file_size_bytes": 10,
                    "generation": 1,
                    "attempt_reason": "initial_upload",
                    "raw_storage_key": "forbidden",
                },
            }
        )


def test_temp_quota_concurrent_and_edge_cases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Worker aggregate temp quota regression tests C1-C5."""
    import shutil
    import threading
    from collections import namedtuple

    FakeUsage = namedtuple("FakeUsage", ["total", "used", "free"])

    # C1: Concurrent quota reservation never exceeds max_total_bytes.
    store = WorkerTempStore(base_dir=str(tmp_path / "c1"), max_total_bytes=1_000)
    barrier = threading.Barrier(6)
    lock = threading.Lock()
    granted = 0
    rejected = 0
    peak_reserved = 0

    def _worker() -> None:
        nonlocal granted, rejected, peak_reserved
        barrier.wait()
        try:
            with store.reserve(400):
                with lock:
                    granted += 1
                    peak_reserved = max(peak_reserved, store.reserved_bytes)
                time.sleep(0.03)
        except TempQuotaExceededError:
            with lock:
                rejected += 1

    threads = [threading.Thread(target=_worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert granted == 2
    assert rejected == 4
    assert peak_reserved <= 1_000
    assert store.reserved_bytes == 0

    # C2: Deterministic rejection beyond remaining capacity.
    r1 = store.reserve(700)
    try:
        assert store.reserved_bytes == 700
        with pytest.raises(TempQuotaExceededError):
            store.reserve(301)
        assert store.reserved_bytes == 700
        r2 = store.reserve(300)
        try:
            assert store.reserved_bytes == 1_000
            with pytest.raises(TempQuotaExceededError):
                store.reserve(1)
        finally:
            r2.release()
    finally:
        r1.release()
    assert store.reserved_bytes == 0

    # C3: Exception inside context manager releases reserved bytes cleanly.
    with pytest.raises(RuntimeError, match="boom"), store.reserve(600):
        assert store.reserved_bytes == 600
        raise RuntimeError("boom")
    assert store.reserved_bytes == 0

    # C4: Repeated release is strictly idempotent and never goes negative.
    ra = store.reserve(500)
    rb = store.reserve(250)
    assert store.reserved_bytes == 750
    ra.release()
    ra.release()
    ra.release()
    assert store.reserved_bytes == 250
    rb.release()
    rb.release()
    assert store.reserved_bytes == 0

    # C5: Actual disk exhaustion fails safely even when logical quota permits.
    disk_store = WorkerTempStore(base_dir=str(tmp_path / "c5"), max_total_bytes=10_000_000)
    monkeypatch.setattr(shutil, "disk_usage", lambda _path: FakeUsage(10_000, 9_900, 100))
    with pytest.raises(TempQuotaExceededError, match="free disk space"):
        disk_store.reserve(500)
    assert disk_store.reserved_bytes == 0

    # C3 + C5 end-to-end through DatasetIngestionRunner (releases reservation & fails safely).
    env = _make_envelope(file_format="csv", sha="b" * 64, size=500)
    fail_codes: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/claim"):
            return httpx.Response(
                200,
                json={
                    "decision": "claimed",
                    "attempt_id": str(uuid4()),
                    "lease_token": str(uuid4()),
                    "lease_expires_at": "2027-01-02T12:05:00Z",
                    "capability_token": "tok",
                    "file_format": "csv",
                    "raw_sha256": "b" * 64,
                    "raw_file_size_bytes": 500,
                    "attempt_number": 1,
                    "processing_limits": {"max_input_bytes": 10_000_000},
                    "csv_options": {"delimiter": ","},
                },
            )
        if req.url.path.endswith("/fail"):
            import json

            fail_codes.append(json.loads(req.read().decode("utf-8"))["error_code"])
            return httpx.Response(
                200,
                json={
                    "status": "retry_scheduled",
                    "is_terminal": False,
                    "next_attempt_at": "2027-01-02T12:05:00Z",
                    "generation": 2,
                },
            )
        return httpx.Response(404)

    async def _run_runner_c5() -> None:
        client = InternalIngestionClient(
            base_url="http://api.internal",
            active_key_id="k1",
            active_key="worker-secret-over-32-bytes-long-12345",
            transport=httpx.MockTransport(_handler),
        )
        runner = DatasetIngestionRunner(
            client=client,
            temp_store=disk_store,
            worker_id="w-c5",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
        )
        out = await runner.run(env)
        assert out.status == "retry_scheduled"
        assert out.error_code == "STORAGE_WRITE_FAILED"
        assert out.should_ack is True
        assert fail_codes == ["STORAGE_WRITE_FAILED"]
        assert disk_store.reserved_bytes == 0

    asyncio.run(_run_runner_c5())


def test_temp_quota_strict_dynamic_growth_and_enforcement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Strict aggregate temp quota regression tests C6-C12."""
    import json
    import shutil
    import threading
    from collections import namedtuple

    from taskiq_worker.ingestion.temp_store import QuotaEnforcedBinaryWriter

    FakeUsage = namedtuple("FakeUsage", ["total", "used", "free"])

    # ------------------------------------------------------------------
    # C6: Dynamic reservation growth succeeds when quota permits
    # ------------------------------------------------------------------
    store = WorkerTempStore(base_dir=str(tmp_path / "c6"), max_total_bytes=1_000)
    with store.reserve(200, owner="task-c6") as res:
        assert res.reserved_bytes == 200
        assert store.reserved_bytes == 200
        assert store.available_quota == 800
        new_total = res.grow(300, owner="task-c6")
        assert new_total == 500
        assert store.reserved_bytes == 500
        assert store.available_quota == 500
    assert store.reserved_bytes == 0
    assert store.available_quota == 1_000
    assert store.active_reservation_count == 0

    # ------------------------------------------------------------------
    # C7: Growth rejection happens BEFORE additional bytes hit disk
    # ------------------------------------------------------------------
    store_c7 = WorkerTempStore(base_dir=str(tmp_path / "c7"), max_total_bytes=1_000)
    with (
        store_c7.reserve(700, owner="task-fill"),
        store_c7.reserve(200, owner="task-grow") as r_grow,
        store_c7.allocate_managed_file(r_grow, suffix=".parquet", owner="task-grow") as mf,
        mf.open_writer() as writer,
    ):
        writer.write(b"x" * 200)
        writer.flush()
        assert writer.file_size == 200
        assert mf.path.stat().st_size == 200
        # 100 bytes remain globally; requesting 101 bytes must fail BEFORE write.
        with pytest.raises(TempQuotaExceededError):
            r_grow.grow(101, owner="task-grow")
        with pytest.raises(TempQuotaExceededError):
            writer.write(b"y" * 101)
        assert writer.quota_error is not None
        assert mf.path.stat().st_size == 200
        assert r_grow.reserved_bytes == 200
        assert store_c7.reserved_bytes == 900
    assert store_c7.reserved_bytes == 0
    assert store_c7.written_bytes == 0
    assert list(store_c7.root.iterdir()) == []

    # ------------------------------------------------------------------
    # C8: Actual Parquet output larger than CSV source (allow & reject)
    # ------------------------------------------------------------------
    tiny_csv = b"id,name\n1,alice\n2,bob\n"
    tiny_sha = hashlib.sha256(tiny_csv).hexdigest()
    env_c8 = _make_envelope(file_format="csv", sha=tiny_sha, size=len(tiny_csv))
    measured_pq_size = 0

    def _make_c8_handler(out_codes: list[str]) -> Any:
        def _handler(req: httpx.Request) -> httpx.Response:
            nonlocal measured_pq_size
            if req.url.path.endswith("/claim"):
                return httpx.Response(
                    200,
                    json={
                        "decision": "claimed",
                        "attempt_id": str(uuid4()),
                        "lease_token": str(uuid4()),
                        "lease_expires_at": "2027-01-02T12:05:00Z",
                        "capability_token": "tok",
                        "file_format": "csv",
                        "raw_sha256": tiny_sha,
                        "raw_file_size_bytes": len(tiny_csv),
                        "attempt_number": 1,
                        "processing_limits": {"max_input_bytes": 10_000_000},
                        "csv_options": {"delimiter": ","},
                    },
                )
            if req.url.path.endswith("/raw"):
                return httpx.Response(200, content=tiny_csv)
            if req.url.path.endswith("/status"):
                return httpx.Response(200, json={"status": "converting"})
            if req.url.path.endswith("/parquet"):
                data = req.read()
                measured_pq_size = len(data)
                return httpx.Response(
                    200,
                    json={
                        "artifact_id": str(uuid4()),
                        "parquet_sha256": req.headers["X-Content-SHA256"],
                        "parquet_file_size_bytes": len(data),
                    },
                )
            if req.url.path.endswith("/complete"):
                return httpx.Response(
                    200,
                    json={
                        "status": "processed",
                        "completed_at": "2027-01-02T12:00:05Z",
                        "idempotent_replay": False,
                    },
                )
            if req.url.path.endswith("/fail"):
                out_codes.append(json.loads(req.read().decode("utf-8"))["error_code"])
                return httpx.Response(
                    200,
                    json={
                        "status": "retry_scheduled",
                        "is_terminal": False,
                        "next_attempt_at": "2027-01-02T12:05:00Z",
                        "generation": 2,
                    },
                )
            return httpx.Response(404)

        return _handler

    # C8a: Dynamic growth allows Parquet output larger than tiny CSV when quota permits.
    store_c8_ok = WorkerTempStore(base_dir=str(tmp_path / "c8_ok"), max_total_bytes=64 * 1024)
    codes_ok: list[str] = []
    runner_c8_ok = DatasetIngestionRunner(
        client=InternalIngestionClient(
            base_url="http://api.internal",
            active_key_id="k1",
            active_key="worker-secret-over-32-bytes-long-12345",
            transport=httpx.MockTransport(_make_c8_handler(codes_ok)),
        ),
        temp_store=store_c8_ok,
        worker_id="w-c8-ok",
        processing_timeout_seconds=30,
        heartbeat_interval_seconds=15,
    )
    out_ok = asyncio.run(runner_c8_ok.run(env_c8))
    assert out_ok.status == "processed"
    assert measured_pq_size > len(tiny_csv)  # Proves Parquet really IS larger than CSV!
    assert store_c8_ok.reserved_bytes == 0
    assert store_c8_ok.written_bytes == 0
    assert list(store_c8_ok.root.iterdir()) == []

    # C8b: Strict quota fits raw CSV but rejects Parquet output exceeding remaining quota.
    tight_quota = len(tiny_csv) + max(1, measured_pq_size // 4)
    store_c8_tight = WorkerTempStore(
        base_dir=str(tmp_path / "c8_tight"), max_total_bytes=tight_quota
    )
    codes_tight: list[str] = []
    runner_c8_tight = DatasetIngestionRunner(
        client=InternalIngestionClient(
            base_url="http://api.internal",
            active_key_id="k1",
            active_key="worker-secret-over-32-bytes-long-12345",
            transport=httpx.MockTransport(_make_c8_handler(codes_tight)),
        ),
        temp_store=store_c8_tight,
        worker_id="w-c8-tight",
        processing_timeout_seconds=30,
        heartbeat_interval_seconds=15,
    )
    out_tight = asyncio.run(runner_c8_tight.run(env_c8))
    assert out_tight.status == "retry_scheduled"
    assert out_tight.error_code == "STORAGE_WRITE_FAILED"
    assert codes_tight == ["STORAGE_WRITE_FAILED"]
    assert store_c8_tight.reserved_bytes == 0
    assert store_c8_tight.written_bytes == 0
    assert list(store_c8_tight.root.iterdir()) == []

    # ------------------------------------------------------------------
    # C9: Concurrent dynamic growth stays strictly within global quota
    # ------------------------------------------------------------------
    store_c9 = WorkerTempStore(base_dir=str(tmp_path / "c9"), max_total_bytes=1_000)
    barrier = threading.Barrier(8)
    stat_lock = threading.Lock()
    growth_ok = 0
    growth_denied = 0
    peak_reserved = 0
    peak_written = 0

    def _concurrent_grow(idx: int) -> None:
        nonlocal growth_ok, growth_denied, peak_reserved, peak_written
        owner = f"worker-{idx}"
        with (
            store_c9.reserve(50, owner=owner) as res,
            store_c9.allocate_managed_file(res, suffix=".parquet", owner=owner) as mf,
            mf.open_writer() as writer,
        ):
            writer.write(b"a" * 50)
            barrier.wait()
            try:
                writer.write(b"b" * 200)
                with stat_lock:
                    growth_ok += 1
                    peak_reserved = max(peak_reserved, store_c9.reserved_bytes)
                    peak_written = max(peak_written, store_c9.written_bytes)
            except TempQuotaExceededError:
                with stat_lock:
                    growth_denied += 1
            time.sleep(0.02)

    threads = [threading.Thread(target=_concurrent_grow, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # 8 * 50 = 400 base reserved -> 600 remains -> exactly 3 tasks can grow by 200!
    assert growth_ok == 3
    assert growth_denied == 5
    assert peak_reserved <= 1_000
    assert peak_written <= peak_reserved
    assert store_c9.reserved_bytes == 0
    assert store_c9.written_bytes == 0
    assert store_c9.active_reservation_count == 0
    assert list(store_c9.root.iterdir()) == []

    # ------------------------------------------------------------------
    # C10: Write exception rollback and asyncio.CancelledError cleanup
    # ------------------------------------------------------------------
    store_c10 = WorkerTempStore(base_dir=str(tmp_path / "c10"), max_total_bytes=10_000)

    class _FailingFh:
        def seekable(self) -> bool:
            return True

        def seek(self, offset: int, whence: int = 0) -> int:
            return offset

        def write(self, _data: bytes) -> int:
            raise OSError("simulated ENOSPC")

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    with store_c10.reserve(500, owner="task-fail") as res_f:
        q_writer = QuotaEnforcedBinaryWriter(_FailingFh(), res_f, owner="task-fail")  # type: ignore[arg-type]
        with pytest.raises(OSError, match="simulated ENOSPC"):
            q_writer.write(b"z" * 120)
        assert res_f.written_bytes == 0
        assert store_c10.written_bytes == 0
    assert store_c10.reserved_bytes == 0
    assert store_c10.active_reservation_count == 0

    # Task cancellation inside runner releases temp files and reservations.
    entered_status = asyncio.Event()
    fail_called = False

    def _cancel_handler(req: httpx.Request) -> httpx.Response:
        nonlocal fail_called
        if req.url.path.endswith("/claim"):
            return httpx.Response(
                200,
                json={
                    "decision": "claimed",
                    "attempt_id": str(uuid4()),
                    "lease_token": str(uuid4()),
                    "lease_expires_at": "2027-01-02T12:05:00Z",
                    "capability_token": "tok",
                    "file_format": "csv",
                    "raw_sha256": tiny_sha,
                    "raw_file_size_bytes": len(tiny_csv),
                    "attempt_number": 1,
                    "processing_limits": {"max_input_bytes": 10_000_000},
                    "csv_options": {"delimiter": ","},
                },
            )
        if req.url.path.endswith("/raw"):
            return httpx.Response(200, content=tiny_csv)
        if req.url.path.endswith("/status"):
            entered_status.set()
            return httpx.Response(200, json={"status": "converting"})
        if req.url.path.endswith("/fail"):
            fail_called = True
            return httpx.Response(
                200,
                json={
                    "status": "retry_scheduled",
                    "is_terminal": False,
                    "next_attempt_at": "2027-01-02T12:05:00Z",
                    "generation": 2,
                },
            )
        return httpx.Response(404)

    async def _run_cancel() -> None:
        runner_cancel = DatasetIngestionRunner(
            client=InternalIngestionClient(
                base_url="http://api.internal",
                active_key_id="k1",
                active_key="worker-secret-over-32-bytes-long-12345",
                transport=httpx.MockTransport(_cancel_handler),
            ),
            temp_store=store_c10,
            worker_id="w-cancel",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
        )
        task = asyncio.create_task(runner_cancel.run(env_c8))
        await asyncio.wait_for(entered_status.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_cancel())
    assert store_c10.reserved_bytes == 0
    assert store_c10.written_bytes == 0
    assert store_c10.active_reservation_count == 0
    assert list(store_c10.root.iterdir()) == []

    # ------------------------------------------------------------------
    # C11: Reservation ownership & idempotent release
    # ------------------------------------------------------------------
    store_c11 = WorkerTempStore(base_dir=str(tmp_path / "c11"), max_total_bytes=1_000)
    res_a = store_c11.reserve(300, owner="task-a")
    res_b = store_c11.reserve(200, owner="task-b")
    with pytest.raises(PermissionError):
        store_c11.release(res_a, owner="task-b")
    with pytest.raises(PermissionError):
        res_a.grow(50, owner="task-b")
    with pytest.raises(PermissionError):
        res_a.record_write(50, owner="task-b")
    assert res_a.is_released is False
    assert store_c11.reserved_bytes == 500
    store_c11.release(res_a, owner="task-a")
    store_c11.release(res_a, owner="task-a")
    assert store_c11.reserved_bytes == 200
    store_c11.release(res_b, owner="task-b")
    assert store_c11.reserved_bytes == 0
    assert store_c11.active_reservation_count == 0

    # ------------------------------------------------------------------
    # C12: Actual filesystem exhaustion during dynamic growth
    # ------------------------------------------------------------------
    store_c12 = WorkerTempStore(base_dir=str(tmp_path / "c12"), max_total_bytes=10_000_000)
    with (
        store_c12.reserve(100, owner="task-c12") as r12,
        store_c12.allocate_managed_file(r12, suffix=".parquet", owner="task-c12") as mf12,
        mf12.open_writer() as w12,
    ):
        w12.write(b"k" * 100)
        w12.flush()
        assert mf12.path.stat().st_size == 100
        # Simulate disk almost full even though logical quota has ~9.9MB free.
        monkeypatch.setattr(shutil, "disk_usage", lambda _p: FakeUsage(10_000, 9_950, 50))
        with pytest.raises(TempQuotaExceededError, match="free disk space"):
            w12.write(b"m" * 200)
        assert mf12.path.stat().st_size == 100
        assert r12.reserved_bytes == 100
    assert store_c12.reserved_bytes == 0
    assert store_c12.written_bytes == 0
    assert list(store_c12.root.iterdir()) == []


def test_c10_background_thread_cancellation_lifecycle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deterministic C10-A through C10-E tests for thread-backed cancellation safety."""
    import json
    import threading

    import taskiq_worker.ingestion.runner as runner_mod
    from taskiq_worker.ingestion.temp_store import ManagedTempFile

    tiny_csv = b"id,name\n1,alice\n2,bob\n"
    tiny_sha = hashlib.sha256(tiny_csv).hexdigest()
    env = _make_envelope(file_format="csv", sha=tiny_sha, size=len(tiny_csv))

    def _make_handler(
        *, fail_codes: list[str] | None = None, completed: list[dict[str, Any]] | None = None
    ) -> Any:
        def _handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/claim"):
                return httpx.Response(
                    200,
                    json={
                        "decision": "claimed",
                        "attempt_id": str(uuid4()),
                        "lease_token": str(uuid4()),
                        "lease_expires_at": "2027-01-02T12:05:00Z",
                        "capability_token": "tok",
                        "file_format": "csv",
                        "raw_sha256": tiny_sha,
                        "raw_file_size_bytes": len(tiny_csv),
                        "attempt_number": 1,
                        "processing_limits": {"max_input_bytes": 10_000_000},
                        "csv_options": {"delimiter": ","},
                    },
                )
            if req.url.path.endswith("/raw"):
                return httpx.Response(200, content=tiny_csv)
            if req.url.path.endswith("/status"):
                return httpx.Response(200, json={"status": "converting"})
            if req.url.path.endswith("/parquet"):
                data = req.read()
                return httpx.Response(
                    200,
                    json={
                        "artifact_id": str(uuid4()),
                        "parquet_sha256": req.headers["X-Content-SHA256"],
                        "parquet_file_size_bytes": len(data),
                    },
                )
            if req.url.path.endswith("/complete"):
                if completed is not None:
                    completed.append(json.loads(req.read().decode("utf-8")))
                return httpx.Response(
                    200,
                    json={
                        "status": "processed",
                        "completed_at": "2027-01-02T12:00:05Z",
                        "idempotent_replay": False,
                    },
                )
            if req.url.path.endswith("/fail"):
                if fail_codes is not None:
                    fail_codes.append(json.loads(req.read().decode("utf-8"))["error_code"])
                return httpx.Response(
                    200,
                    json={
                        "status": "retry_scheduled",
                        "is_terminal": False,
                        "next_attempt_at": "2027-01-02T12:05:00Z",
                        "generation": 2,
                    },
                )
            return httpx.Response(404)

        return _handler

    real_run_csv_sync = runner_mod._run_csv_sync

    # ------------------------------------------------------------------
    # C10-A: Cancellation while background writer is actively blocked
    # ------------------------------------------------------------------
    async def _run_c10a() -> None:
        entered_write = threading.Event()
        release_write = threading.Event()
        writer_finished = threading.Event()
        captured_path: list[Path] = []
        writer_ref: list[Any] = []
        writer_err: list[BaseException] = []

        def _blocking_csv(raw_p: Path, pq_file: ManagedTempFile, _lim: Any, _opt: Any) -> Any:
            captured_path.append(pq_file.path)
            with pq_file.open_writer() as w:
                writer_ref.append(w)
                w.write(b"PAR1-part1-")
                w.flush()
                entered_write.set()
                assert release_write.wait(timeout=10.0), "test watchdog fired"
                try:
                    w.write(b"part2-PAR1")
                    w.flush()
                except BaseException as exc:
                    writer_err.append(exc)
                    raise
                finally:
                    writer_finished.set()
            return real_run_csv_sync(raw_p, pq_file, _lim, _opt)

        monkeypatch.setattr(runner_mod, "_run_csv_sync", _blocking_csv)
        store = WorkerTempStore(base_dir=str(tmp_path / "c10a"), max_total_bytes=64 * 1024)
        runner = DatasetIngestionRunner(
            client=InternalIngestionClient(
                base_url="http://api.internal",
                active_key_id="k1",
                active_key="worker-secret-over-32-bytes-long-12345",
                transport=httpx.MockTransport(_make_handler()),
            ),
            temp_store=store,
            worker_id="w-c10a",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
            bg_io_escalation_seconds=0.05,
        )
        task = asyncio.create_task(runner.run(env))
        # Deterministically wait until the worker thread is inside physical write!
        while not entered_write.is_set():
            await asyncio.sleep(0.005)

        task.cancel()
        # Wait until cancellation enters draining & marks cleanup_pending.
        while not any(op.cleanup_pending for op in runner.active_background_operations):
            await asyncio.sleep(0.005)

        # Invariant checks WHILE background writer is still blocked!
        assert not task.done()
        assert store.reserved_bytes > 0
        assert store.active_reservation_count == 1
        assert len(runner.active_background_operations) == 1
        assert runner.active_background_operations[0].cancel_requested is True
        assert captured_path[0].exists()
        assert not writer_ref[0].closed

        # Now release writer; it MUST complete without descriptor error!
        release_write.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10.0)

        assert writer_finished.is_set()
        assert writer_err == []
        assert runner.active_background_operations == ()
        assert store.reserved_bytes == 0
        assert store.written_bytes == 0
        assert store.active_reservation_count == 0
        assert list(store.root.iterdir()) == []

    asyncio.run(_run_c10a())

    # ------------------------------------------------------------------
    # C10-B: Writer remains blocked PAST the old 2.0s bounded wait
    # ------------------------------------------------------------------
    async def _run_c10b() -> None:
        entered_write = threading.Event()
        release_write = threading.Event()
        captured_path: list[Path] = []
        writer_ref: list[Any] = []
        writer_err: list[BaseException] = []

        def _slow_csv(raw_p: Path, pq_file: ManagedTempFile, _lim: Any, _opt: Any) -> Any:
            captured_path.append(pq_file.path)
            with pq_file.open_writer() as w:
                writer_ref.append(w)
                w.write(b"PAR1-slow-")
                w.flush()
                entered_write.set()
                assert release_write.wait(timeout=10.0), "test watchdog fired"
                try:
                    w.write(b"done-PAR1")
                    w.flush()
                except BaseException as exc:
                    writer_err.append(exc)
                    raise
            return real_run_csv_sync(raw_p, pq_file, _lim, _opt)

        monkeypatch.setattr(runner_mod, "_run_csv_sync", _slow_csv)
        store = WorkerTempStore(base_dir=str(tmp_path / "c10b"), max_total_bytes=64 * 1024)
        runner = DatasetIngestionRunner(
            client=InternalIngestionClient(
                base_url="http://api.internal",
                active_key_id="k1",
                active_key="worker-secret-over-32-bytes-long-12345",
                transport=httpx.MockTransport(_make_handler()),
            ),
            temp_store=store,
            worker_id="w-c10b",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
            bg_io_escalation_seconds=2.0,
        )
        task = asyncio.create_task(runner.run(env))
        while not entered_write.is_set():
            await asyncio.sleep(0.005)

        task.cancel()
        # Wait specifically until the REAL 2.0s escalation mark is crossed!
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and not any(
            op.cleanup_pending for op in runner.active_background_operations
        ):
            await asyncio.sleep(0.01)
        await asyncio.sleep(2.1)

        # Past old 2.0s window: reservation, writer, and file MUST STILL be alive!
        assert not task.done()
        assert store.reserved_bytes > 0
        assert store.active_reservation_count == 1
        assert captured_path[0].exists()
        assert not writer_ref[0].closed
        assert len(runner.active_background_operations) == 1

        release_write.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10.0)

        assert writer_err == []
        assert runner.active_background_operations == ()
        assert store.reserved_bytes == 0
        assert store.written_bytes == 0
        assert store.active_reservation_count == 0
        assert list(store.root.iterdir()) == []

    asyncio.run(_run_c10b())

    # ------------------------------------------------------------------
    # C10-C: OSError during active background I/O while parent is cancelled
    # ------------------------------------------------------------------
    async def _run_c10c() -> None:
        import gc

        entered_write = threading.Event()
        release_write = threading.Event()
        thread_done = threading.Event()
        events_lock = threading.Lock()
        events: list[str] = []
        captured_path: list[Path] = []
        writer_ref: list[Any] = []
        loop_errors: list[dict[str, Any]] = []
        expected_msg = "simulated disk write failure during cancellation"

        def _record(step: str) -> None:
            with events_lock:
                events.append(step)

        def _failing_csv(_raw_p: Path, pq_file: ManagedTempFile, _lim: Any, _opt: Any) -> Any:
            captured_path.append(pq_file.path)
            try:
                with pq_file.open_writer() as w:
                    writer_ref.append(w)
                    w.write(b"partial")
                    w.flush()
                    _record("active")
                    entered_write.set()
                    assert release_write.wait(timeout=10.0), "test watchdog fired"
                    _record("oserror_raised")
                    raise OSError(expected_msg)
            finally:
                _record("thread_completed")
                thread_done.set()

        monkeypatch.setattr(runner_mod, "_run_csv_sync", _failing_csv)
        store = WorkerTempStore(base_dir=str(tmp_path / "c10c"), max_total_bytes=64 * 1024)
        runner = DatasetIngestionRunner(
            client=InternalIngestionClient(
                base_url="http://api.internal",
                active_key_id="k1",
                active_key="worker-secret-over-32-bytes-long-12345",
                transport=httpx.MockTransport(_make_handler()),
            ),
            temp_store=store,
            worker_id="w-c10c",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
            bg_io_escalation_seconds=0.05,
        )

        loop = asyncio.get_running_loop()
        prev_handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda _loop, ctx: loop_errors.append(ctx))
        try:
            task = asyncio.create_task(runner.run(env))
            # Stage A: deterministically wait until background thread is inside write().
            assert await asyncio.to_thread(entered_write.wait, 10.0)

            # Stage B: cancel parent task while thread is actively blocked.
            task.cancel()
            _record("cancel_requested")
            deadline = time.monotonic() + 5.0
            while not any(op.cleanup_pending for op in runner.active_background_operations):
                assert time.monotonic() < deadline, "cleanup_pending was not entered"
                await asyncio.sleep(0)

            # Stage C: verify resource ownership while thread is STILL blocked.
            assert not thread_done.is_set()
            assert not task.done()
            assert captured_path[0].exists()
            assert not writer_ref[0].closed
            assert store.active_reservation_count == 1
            assert store.reserved_bytes > 0
            assert len(runner.active_background_operations) == 1
            tracked_op = runner.active_background_operations[0]
            assert tracked_op.cancel_requested is True
            assert tracked_op.cleanup_pending is True
            _record("resources_retained")

            # Stage D: release thread so it raises OSError AFTER cancellation.
            release_write.set()

            # Stage E: await parent task and verify cancellation + exception retrieval.
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=10.0)
            _record("resources_released")

            # Force GC so any unretrieved Task exception warning fires on the loop.
            del task
            gc.collect()
            await asyncio.sleep(0)
        finally:
            loop.set_exception_handler(prev_handler)

        assert thread_done.is_set()
        assert tracked_op.completed is True
        assert tracked_op.cleanup_pending is False
        assert tracked_op.task.done() is True
        assert isinstance(tracked_op.failed_with, OSError)
        assert str(tracked_op.failed_with) == expected_msg
        assert loop_errors == [], f"Unexpected loop exceptions: {loop_errors}"
        assert events == [
            "active",
            "cancel_requested",
            "resources_retained",
            "oserror_raised",
            "thread_completed",
            "resources_released",
        ]
        assert writer_ref[0].closed is True
        assert not captured_path[0].exists()
        assert store.reserved_bytes == 0
        assert store.written_bytes == 0
        assert store.active_reservation_count == 0
        assert runner.active_background_operations == ()
        assert list(store.root.iterdir()) == []

    asyncio.run(_run_c10c())

    # ------------------------------------------------------------------
    # C10-D: Repeated cancellation while draining keeps ownership valid
    # ------------------------------------------------------------------
    async def _run_c10d() -> None:
        entered_write = threading.Event()
        release_write = threading.Event()
        captured_path: list[Path] = []
        writer_ref: list[Any] = []

        def _hold_csv(raw_p: Path, pq_file: ManagedTempFile, _lim: Any, _opt: Any) -> Any:
            captured_path.append(pq_file.path)
            with pq_file.open_writer() as w:
                writer_ref.append(w)
                w.write(b"PAR1-hold-")
                w.flush()
                entered_write.set()
                assert release_write.wait(timeout=10.0), "test watchdog fired"
                w.write(b"ok-PAR1")
                w.flush()
            return real_run_csv_sync(raw_p, pq_file, _lim, _opt)

        monkeypatch.setattr(runner_mod, "_run_csv_sync", _hold_csv)
        store = WorkerTempStore(base_dir=str(tmp_path / "c10d"), max_total_bytes=64 * 1024)
        runner = DatasetIngestionRunner(
            client=InternalIngestionClient(
                base_url="http://api.internal",
                active_key_id="k1",
                active_key="worker-secret-over-32-bytes-long-12345",
                transport=httpx.MockTransport(_make_handler()),
            ),
            temp_store=store,
            worker_id="w-c10d",
            processing_timeout_seconds=30,
            heartbeat_interval_seconds=15,
            bg_io_escalation_seconds=0.05,
        )
        task = asyncio.create_task(runner.run(env))
        while not entered_write.is_set():
            await asyncio.sleep(0.005)

        # Cancel THREE times while the background writer is blocked!
        task.cancel()
        await asyncio.sleep(0.02)
        task.cancel()
        await asyncio.sleep(0.02)
        task.cancel()
        await asyncio.sleep(0.02)

        assert not task.done()
        assert store.active_reservation_count == 1
        assert store.reserved_bytes > 0
        assert len(runner.active_background_operations) == 1
        assert captured_path[0].exists()
        assert not writer_ref[0].closed

        release_write.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10.0)

        assert runner.active_background_operations == ()
        assert store.reserved_bytes == 0
        assert store.written_bytes == 0
        assert store.active_reservation_count == 0
        assert list(store.root.iterdir()) == []

    asyncio.run(_run_c10d())

    # ------------------------------------------------------------------
    # C10-E: Normal non-cancelled CSV processing regression
    # ------------------------------------------------------------------
    monkeypatch.setattr(runner_mod, "_run_csv_sync", real_run_csv_sync)
    completed: list[dict[str, Any]] = []
    store_e = WorkerTempStore(base_dir=str(tmp_path / "c10e"), max_total_bytes=64 * 1024)
    runner_e = DatasetIngestionRunner(
        client=InternalIngestionClient(
            base_url="http://api.internal",
            active_key_id="k1",
            active_key="worker-secret-over-32-bytes-long-12345",
            transport=httpx.MockTransport(_make_handler(completed=completed)),
        ),
        temp_store=store_e,
        worker_id="w-c10e",
        processing_timeout_seconds=30,
        heartbeat_interval_seconds=15,
    )
    out_e = asyncio.run(runner_e.run(env))
    assert out_e.status == "processed"
    assert out_e.should_ack is True
    assert len(completed) == 1
    assert completed[0]["row_count"] == 2
    assert completed[0]["converted_to_parquet"] is True
    assert runner_e.active_background_operations == ()
    assert store_e.reserved_bytes == 0
    assert store_e.written_bytes == 0
    assert store_e.active_reservation_count == 0
    assert list(store_e.root.iterdir()) == []
