"""Full cross-process End-to-End ingestion tests (TASK 2.4).

Exercises the REAL stack without mocking DB, Redis, Storage, HTTP, or PyArrow:
- FastAPI ``create_app()`` served via real TCP Uvicorn subprocess
- PostgreSQL 18.7 (Alembic head ``0011_dataset_ingestion_pipeline``)
- Redis 8.12.2 (fail-closed nonce store + Streams)
- ``LocalFilesystemStorageBackend``
- Real ``workers/taskiq_worker/.venv`` subprocess running
  ``InternalIngestionClient`` + ``DatasetIngestionRunner`` + ``tabular_processing``
  (``pyarrow==27.0.0``).
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import threading
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
import uvicorn
from alembic import command
from alembic.config import Config
from sqlalchemy import select, text

from autonomous_data_analyst.bootstrap.app import create_app
from autonomous_data_analyst.bootstrap.config import AppEnv, Settings
from autonomous_data_analyst.infrastructure.database.engine import DatabaseManager
from autonomous_data_analyst.infrastructure.outbox.models import OutboxEvent
from autonomous_data_analyst.infrastructure.storage import create_storage_backend
from autonomous_data_analyst.modules.datasets.enums import DatasetFileFormat, DatasetVersionStatus
from autonomous_data_analyst.modules.datasets.models import DatasetIngestionArtifact, DatasetVersion
from autonomous_data_analyst.modules.identity.models import User
from autonomous_data_analyst.modules.workspaces.models import Workspace, WorkspaceMembership
from autonomous_data_analyst.ports.storage import StorageObjectKey

TEST_DB_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
REPO_ROOT = Path(__file__).resolve().parents[4]

pytestmark = pytest.mark.skipif(
    not TEST_DB_URL or not TEST_REDIS_URL,
    reason="TEST_DATABASE_URL and TEST_REDIS_URL are required for E2E ingestion tests.",
)

_SVC_KEY = "e2e-service-hmac-key-with-more-than-32-bytes!!"
_CAP_KEY = "e2e-capability-sign-key-more-than-32-bytes!!"
_JWT_KEY = "e2e-user-jwt-signing-key-distinct-32-bytes!!"


def _worker_python() -> Path:
    win = REPO_ROOT / "workers/taskiq_worker/.venv/Scripts/python.exe"
    posix = REPO_ROOT / "workers/taskiq_worker/.venv/bin/python"
    if win.is_file():
        return win
    if posix.is_file():
        return posix
    pytest.skip("workers/taskiq_worker/.venv is not installed in this environment.")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _ensure_migrated() -> None:
    assert TEST_DB_URL is not None
    api_dir = REPO_ROOT / "apps/api"
    cfg = Config(str(api_dir / "alembic.ini"))
    cfg.set_main_option("script_location", str(api_dir / "migrations"))
    prev = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = TEST_DB_URL
    try:
        command.upgrade(cfg, "head")
    finally:
        if prev is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev


def _make_parquet_bytes(worker_py: Path) -> bytes:
    code = (
        "import io, base64, pyarrow as pa, pyarrow.parquet as pq; "
        "t = pa.table({'id': [1, 2, 3], 'city': ['Tashkent', 'Berlin', 'Tokyo']}); "
        "buf = io.BytesIO(); pq.write_table(t, buf); "
        "print(base64.b64encode(buf.getvalue()).decode())"
    )
    out = subprocess.check_output([str(worker_py), "-c", code], text=True).strip()
    import base64

    return base64.b64decode(out)


def _run_worker_subprocess(
    worker_py: Path,
    *,
    api_base_url: str,
    envelope: dict[str, Any],
    temp_dir: Path,
) -> dict[str, Any]:
    script = (
        "import asyncio, json, os, sys\n"
        "from taskiq_worker.ingestion.client import InternalIngestionClient\n"
        "from taskiq_worker.ingestion.contracts import parse_ingestion_envelope\n"
        "from taskiq_worker.ingestion.runner import DatasetIngestionRunner\n"
        "from taskiq_worker.ingestion.temp_store import WorkerTempStore\n"
        "async def main():\n"
        "    raw = json.loads(sys.stdin.read())\n"
        "    env = parse_ingestion_envelope(raw)\n"
        "    client = InternalIngestionClient(\n"
        "        base_url=os.environ['INGESTION_API_BASE_URL'],\n"
        "        active_key_id=os.environ['INGESTION_HMAC_ACTIVE_KEY_ID'],\n"
        "        active_key=os.environ['INGESTION_HMAC_ACTIVE_KEY'],\n"
        "    )\n"
        "    store = WorkerTempStore(\n"
        "        base_dir=os.environ['INGESTION_TEMP_DIR'],\n"
        "        max_total_bytes=64*1024*1024,\n"
        "    )\n"
        "    runner = DatasetIngestionRunner(\n"
        "        client=client, temp_store=store, worker_id='e2e-worker-1',\n"
        "        processing_timeout_seconds=60.0, heartbeat_interval_seconds=15.0,\n"
        "    )\n"
        "    out = await runner.run(env)\n"
        "    print(json.dumps({**out.to_summary(), 'should_ack': out.should_ack}))\n"
        "asyncio.run(main())\n"
    )
    env = os.environ.copy()
    # Explicitly strip any PG/JWT/capability secrets to prove worker isolation!
    for forbidden in (
        "DATABASE_URL",
        "TEST_DATABASE_URL",
        "JWT_SIGNING_KEY",
        "INGESTION_CAPABILITY_ACTIVE_KEY_ID",
        "INGESTION_CAPABILITY_KEYRING_JSON",
        "STORAGE_LOCAL_ROOT",
    ):
        env.pop(forbidden, None)
    env["INGESTION_API_BASE_URL"] = api_base_url
    env["INGESTION_HMAC_ACTIVE_KEY_ID"] = "k1"
    env["INGESTION_HMAC_ACTIVE_KEY"] = _SVC_KEY
    env["INGESTION_TEMP_DIR"] = str(temp_dir)
    proc = subprocess.run(
        [str(worker_py), "-c", script],
        input=json.dumps(envelope),
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
        check=False,
    )
    assert proc.returncode == 0, f"Worker failed: stderr={proc.stderr}\nstdout={proc.stdout}"
    result: dict[str, Any] = json.loads(proc.stdout.strip().splitlines()[-1])
    return result


def test_e2e_csv_parquet_zero_copy_and_malformed_csv(tmp_path: Path) -> None:
    assert TEST_DB_URL is not None and TEST_REDIS_URL is not None
    worker_py = _worker_python()
    _ensure_migrated()

    storage_root = tmp_path / "storage"
    port = _free_port()
    api_url = f"http://127.0.0.1:{port}"
    settings = Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        DATABASE_URL=TEST_DB_URL,
        REDIS_URL=TEST_REDIS_URL,
        JWT_SIGNING_KEY=_JWT_KEY,
        STORAGE_LOCAL_ROOT=str(storage_root),
        INGESTION_INTERNAL_ENABLED=True,
        INGESTION_HMAC_ACTIVE_KEY_ID="k1",
        INGESTION_HMAC_KEYRING_JSON=json.dumps({"k1": _SVC_KEY}),
        INGESTION_CAPABILITY_ACTIVE_KEY_ID="c1",
        INGESTION_CAPABILITY_KEYRING_JSON=json.dumps({"c1": _CAP_KEY}),
        INGESTION_DISPATCH_ENABLED=True,
    )
    app = create_app(settings)
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)

    def _serve() -> None:
        asyncio.run(server.serve(), loop_factory=asyncio.SelectorEventLoop)

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    try:
        # Wait until API is live.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            try:
                r = httpx.get(f"{api_url}/health/live", timeout=1.0)
                if r.status_code == 200:
                    break
            except Exception:
                time.sleep(0.1)
        else:
            raise AssertionError("E2E uvicorn server did not start in time.")

        # Register real user & login to get JWT access token
        e2e_email = f"e2e-{uuid4().hex}@example.com"
        e2e_pw = "VeryStrongPassword!2027"
        reg = httpx.post(
            f"{api_url}/api/v1/auth/register",
            json={"email": e2e_email, "password": e2e_pw, "locale": "en"},
            timeout=10.0,
        )
        assert reg.status_code == 201, reg.text
        login = httpx.post(
            f"{api_url}/api/v1/auth/login",
            json={"email": e2e_email, "password": e2e_pw},
            timeout=10.0,
        )
        assert login.status_code == 200, login.text
        access_token = login.json()["data"]["access_token"]
        auth_headers = {"Authorization": f"Bearer {access_token}"}

        # Security check: user JWT must be rejected on /internal/v1/ingestion/*
        bad_int = httpx.post(
            f"{api_url}/internal/v1/ingestion/attempts/claim",
            json={},
            headers=auth_headers,
            timeout=5.0,
        )
        assert bad_int.status_code == 401

        # 1) E2E CSV upload -> Outbox -> real Worker -> Parquet -> processed
        csv_bytes = b"id,name,revenue\n1,alpha,100.5\n2,beta,250.0\n"
        up_csv = httpx.post(
            f"{api_url}/api/v1/datasets/uploads",
            headers=auth_headers,
            data={"name": "E2E CSV"},
            files={"file": ("sales.csv", csv_bytes, "text/csv")},
            timeout=15.0,
        )
        assert up_csv.status_code == 201, up_csv.text
        csv_ver_id = up_csv.json()["data"]["dataset_version_id"]

        # 2) E2E Parquet upload -> Outbox -> real Worker -> zero-copy -> processed
        pq_bytes = _make_parquet_bytes(worker_py)
        up_pq = httpx.post(
            f"{api_url}/api/v1/datasets/uploads",
            headers=auth_headers,
            data={"name": "E2E Parquet"},
            files={"file": ("cities.parquet", pq_bytes, "application/octet-stream")},
            timeout=15.0,
        )
        assert up_pq.status_code == 201, up_pq.text
        pq_ver_id = up_pq.json()["data"]["dataset_version_id"]

        # 3) E2E Malformed CSV -> controlled terminal failed
        bad_csv = b'id,name\n1,"unterminated quote\n'
        up_bad = httpx.post(
            f"{api_url}/api/v1/datasets/uploads",
            headers=auth_headers,
            data={"name": "E2E Bad CSV"},
            files={"file": ("broken.csv", bad_csv, "text/csv")},
            timeout=15.0,
        )
        assert up_bad.status_code == 201, up_bad.text
        bad_ver_id = up_bad.json()["data"]["dataset_version_id"]

        async def _load_outbox(vid: str) -> dict[str, Any]:
            mgr = DatabaseManager.from_settings(settings)
            try:
                async with mgr.session_factory() as s:
                    oe = (
                        await s.execute(
                            select(OutboxEvent).where(
                                OutboxEvent.aggregate_id == uuid_from_str(vid)
                            )
                        )
                    ).scalar_one()
                    return {
                        "outbox_event_id": str(oe.id),
                        "event_type": oe.event_type,
                        "schema_version": oe.schema_version,
                        "aggregate_type": oe.aggregate_type,
                        "aggregate_id": str(oe.aggregate_id),
                        "created_at": oe.created_at.isoformat(),
                        "correlation_id": oe.correlation_id,
                        "payload": oe.payload,
                    }
            finally:
                await mgr.dispose()

        def uuid_from_str(val: str) -> Any:
            from uuid import UUID

            return UUID(val)

        temp_dir = tmp_path / "worker_tmp"
        csv_env = asyncio.run(_load_outbox(csv_ver_id), loop_factory=asyncio.SelectorEventLoop)
        csv_res = _run_worker_subprocess(
            worker_py, api_base_url=api_url, envelope=csv_env, temp_dir=temp_dir
        )
        assert csv_res["status"] == "processed" and csv_res["should_ack"] is True

        # Replay duplicate delivery of CSV event -> skipped_terminal + ACK
        csv_dup = _run_worker_subprocess(
            worker_py, api_base_url=api_url, envelope=csv_env, temp_dir=temp_dir
        )
        assert csv_dup["status"] == "skipped_terminal" and csv_dup["should_ack"] is True

        pq_env = asyncio.run(_load_outbox(pq_ver_id), loop_factory=asyncio.SelectorEventLoop)
        pq_res = _run_worker_subprocess(
            worker_py, api_base_url=api_url, envelope=pq_env, temp_dir=temp_dir
        )
        assert pq_res["status"] == "processed" and pq_res["should_ack"] is True

        bad_env = asyncio.run(_load_outbox(bad_ver_id), loop_factory=asyncio.SelectorEventLoop)
        bad_res = _run_worker_subprocess(
            worker_py, api_base_url=api_url, envelope=bad_env, temp_dir=temp_dir
        )
        assert bad_res["status"] == "failed" and bad_res["should_ack"] is True

        # Verify authoritative PostgreSQL + Storage + Audit outcomes
        storage = create_storage_backend(settings)

        async def _verify_db() -> None:
            mgr = DatabaseManager.from_settings(settings)
            try:
                async with mgr.session_factory() as s:
                    v_csv = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == uuid_from_str(csv_ver_id)
                            )
                        )
                    ).scalar_one()
                    assert v_csv.status == DatasetVersionStatus.PROCESSED.value
                    assert v_csv.row_count == 2 and v_csv.col_count == 3
                    assert v_csv.parquet_storage_key is not None
                    assert v_csv.parquet_storage_key != v_csv.raw_storage_key
                    assert v_csv.profile_json is None
                    assert storage.exists(StorageObjectKey.parse(v_csv.raw_storage_key or ""))
                    assert storage.exists(StorageObjectKey.parse(v_csv.parquet_storage_key))

                    v_pq = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == uuid_from_str(pq_ver_id)
                            )
                        )
                    ).scalar_one()
                    assert v_pq.status == DatasetVersionStatus.PROCESSED.value
                    assert v_pq.parquet_storage_key == v_pq.raw_storage_key  # zero-copy!
                    assert v_pq.row_count == 3 and v_pq.col_count == 2
                    assert v_pq.parquet_sha256 == v_pq.sha256

                    v_bad = (
                        await s.execute(
                            select(DatasetVersion).where(
                                DatasetVersion.id == uuid_from_str(bad_ver_id)
                            )
                        )
                    ).scalar_one()
                    assert v_bad.status == DatasetVersionStatus.FAILED.value
                    assert v_bad.error_code == "CSV_MALFORMED_ROW"
                    assert v_bad.parquet_storage_key is None
                    assert storage.exists(StorageObjectKey.parse(v_bad.raw_storage_key or ""))

                    aud_rows = (
                        (
                            await s.execute(
                                text(
                                    "SELECT action_type FROM public.audit_events "
                                    "WHERE resource_id IN (:c, :p, :b)"
                                ),
                                {"c": csv_ver_id, "p": pq_ver_id, "b": bad_ver_id},
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert "dataset.ingestion.requested" in aud_rows
                    assert "dataset.ingestion.completed" in aud_rows
                    assert "dataset.ingestion.failed" in aud_rows
            finally:
                # Clean up E2E rows so subsequent migration downgrade tests stay hermetic.
                async with mgr.session_factory() as cleanup_s, cleanup_s.begin():
                    await cleanup_s.execute(
                        text("DELETE FROM public.outbox_events WHERE aggregate_id IN (:c, :p, :b)"),
                        {
                            "c": uuid_from_str(csv_ver_id),
                            "p": uuid_from_str(pq_ver_id),
                            "b": uuid_from_str(bad_ver_id),
                        },
                    )
                    await cleanup_s.execute(
                        text(
                            "DELETE FROM public.dataset_ingestion_artifacts "
                            "WHERE dataset_version_id IN (:c, :p, :b)"
                        ),
                        {
                            "c": uuid_from_str(csv_ver_id),
                            "p": uuid_from_str(pq_ver_id),
                            "b": uuid_from_str(bad_ver_id),
                        },
                    )
                    await cleanup_s.execute(
                        text("DELETE FROM public.users WHERE email_normalized = :em"),
                        {"em": e2e_email.lower()},
                    )
                await mgr.dispose()

        asyncio.run(_verify_db(), loop_factory=asyncio.SelectorEventLoop)
    finally:
        server.should_exit = True
        thread.join(timeout=10.0)


_ = (DatasetFileFormat, DatasetIngestionArtifact, User, Workspace, WorkspaceMembership)
