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
