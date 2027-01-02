"""Real PostgreSQL 18.7 + Redis 8.12.2 + Taskiq Worker E2E & failure-injection tests."""

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Coroutine
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy import text

from outbox_dispatcher.database import DispatcherDatabaseManager
from outbox_dispatcher.errors import DispatcherPersistenceError, LostLeaseError
from outbox_dispatcher.publisher import PublishOutcome, PublishStatus, TaskiqRedisPublisher
from outbox_dispatcher.repository import OutboxClaimRepository
from outbox_dispatcher.runner import OutboxDispatcherRunner
from outbox_dispatcher.settings import DispatcherSettings

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
REPO_ROOT = Path(__file__).resolve().parents[4]
TASKIQ_WORKER_DIR = REPO_ROOT / "workers" / "taskiq_worker"
TASKIQ_WORKER_PYTHON = (
    TASKIQ_WORKER_DIR
    / ".venv"
    / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
)

pytestmark = pytest.mark.skipif(
    not (TEST_DATABASE_URL and TEST_REDIS_URL),
    reason="TEST_DATABASE_URL and TEST_REDIS_URL are required.",
)


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _ns() -> tuple[str, str, str]:
    run_id = uuid4().hex[:12]
    return f"ada:t174:stream:{run_id}", f"ada_t174_grp_{run_id}", f"ada:t174:res:{run_id}"


def _settings(
    pg_url: str,
    redis_url: str,
    queue_name: str,
    group_name: str,
    *,
    lease_seconds: float = 60.0,
    renewal_seconds: float = 15.0,
    statement_timeout_ms: int = 15_000,
    batch_size: int = 50,
    poll_ms: int = 150,
) -> DispatcherSettings:
    return DispatcherSettings(
        _env_file=None,
        OUTBOX_ENV="test",
        OUTBOX_DISPATCHER_ID="disp-e2e-test",
        OUTBOX_DATABASE_URL=pg_url,
        OUTBOX_REDIS_URL=redis_url,
        OUTBOX_REDIS_QUEUE_NAME=queue_name,
        OUTBOX_REDIS_CONSUMER_GROUP=group_name,
        OUTBOX_REDIS_CONSUMER_GROUP_START_ID="0",
        OUTBOX_LEASE_DURATION_SECONDS=lease_seconds,
        OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS=renewal_seconds,
        OUTBOX_DB_STATEMENT_TIMEOUT_MS=statement_timeout_ms,
        OUTBOX_BATCH_SIZE=batch_size,
        OUTBOX_POLL_INTERVAL_MS=poll_ms,
    )


async def _truncate(mgr: DispatcherDatabaseManager) -> None:
    async with mgr.engine.begin() as conn:
        await conn.execute(text("DELETE FROM public.outbox_events"))


async def _insert_outbox(
    mgr: DispatcherDatabaseManager,
    *,
    event_type: str = "diagnostic.transport_probe",
    schema_version: str = "1.0",
    payload: dict[str, Any] | None = None,
    correlation_id: str = "corr_e2e_1",
) -> UUID:
    eid = uuid4()
    async with mgr.engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO public.outbox_events "
                "(id, event_type, schema_version, aggregate_type, aggregate_id, payload, "
                "correlation_id, idempotency_key) "
                "VALUES (:id, :et, :sv, 'diagnostic_probe', :aid, CAST(:p AS jsonb), :c, :ik)"
            ),
            {
                "id": eid,
                "et": event_type,
                "sv": schema_version,
                "aid": uuid4(),
                "p": json.dumps(payload or {"probe": True}),
                "c": correlation_id,
                "ik": f"t174:{eid}",
            },
        )
    return eid


def _stop_proc(proc: subprocess.Popen[str]) -> str:
    if proc.poll() is None:
        if sys.platform == "win32":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10.0)
        except subprocess.TimeoutExpired:
            if sys.platform == "win32":
                subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True)
            else:
                proc.kill()
            proc.wait(timeout=5.0)
    out = proc.stdout.read() if proc.stdout is not None and not proc.stdout.closed else ""
    if proc.stdout is not None and not proc.stdout.closed:
        proc.stdout.close()
    return out


@pytest.mark.skipif(
    not TASKIQ_WORKER_PYTHON.exists(),
    reason="workers/taskiq_worker/.venv is not installed.",
)
def test_e2e_dispatcher_to_taskiq_worker_and_graceful_shutdown() -> None:
    """Tests 1 & 7: Real API-style PG row -> Dispatcher subprocess -> Redis -> Taskiq Worker."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g, rp = _ns()

    async def scenario() -> None:
        mgr = DispatcherDatabaseManager.from_settings(
            _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
        )
        worker_proc: subprocess.Popen[str] | None = None
        disp_proc: subprocess.Popen[str] | None = None
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            try:
                await _truncate(mgr)
                eid1 = await _insert_outbox(mgr, payload={"seq": 1}, correlation_id="corr_e2e_1")
                eid2 = await _insert_outbox(mgr, payload={"seq": 2}, correlation_id="corr_e2e_2")

                flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
                worker_env = os.environ.copy()
                worker_env.update(
                    {
                        "WORKER_ENV": "test",
                        "WORKER_LOG_LEVEL": "INFO",
                        "REDIS_URL": TEST_REDIS_URL,
                        "REDIS_QUEUE_NAME": q,
                        "REDIS_CONSUMER_GROUP": g,
                        "REDIS_CONSUMER_GROUP_START_ID": "0",
                        "REDIS_RESULT_PREFIX": rp,
                        "REDIS_RESULT_BACKEND_ENABLED": "true",
                        "REDIS_RESULT_EX_TIME_SECONDS": "60",
                        "REDIS_XREAD_BLOCK_MS": "200",
                    }
                )
                worker_proc = subprocess.Popen(
                    [
                        str(TASKIQ_WORKER_PYTHON),
                        "-m",
                        "taskiq",
                        "worker",
                        "taskiq_worker.broker:broker",
                        "taskiq_worker.tasks",
                        "--workers",
                        "1",
                    ],
                    cwd=str(TASKIQ_WORKER_DIR),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    env=worker_env,
                    creationflags=flags,
                )

                disp_env = os.environ.copy()
                disp_env.update(
                    {
                        "OUTBOX_ENV": "test",
                        "OUTBOX_LOG_LEVEL": "INFO",
                        "OUTBOX_DISPATCHER_ID": "disp-e2e-proc",
                        "OUTBOX_DATABASE_URL": TEST_DATABASE_URL,
                        "OUTBOX_REDIS_URL": TEST_REDIS_URL,
                        "OUTBOX_REDIS_QUEUE_NAME": q,
                        "OUTBOX_REDIS_CONSUMER_GROUP": g,
                        "OUTBOX_POLL_INTERVAL_MS": "150",
                        "OUTBOX_LEASE_DURATION_SECONDS": "30",
                        "OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS": "10",
                    }
                )
                disp_proc = subprocess.Popen(
                    [sys.executable, "-m", "outbox_dispatcher"],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    env=disp_env,
                    creationflags=flags,
                )

                # Wait until both events are marked published and leases cleared in PostgreSQL.
                deadline = time.monotonic() + 20.0
                while time.monotonic() < deadline:
                    async with mgr.engine.connect() as conn:
                        rows = (
                            (
                                await conn.execute(
                                    text(
                                        "SELECT id, published_at, lease_owner, lease_expires_at "
                                        "FROM public.outbox_events WHERE id IN (:e1, :e2)"
                                    ),
                                    {"e1": eid1, "e2": eid2},
                                )
                            )
                            .mappings()
                            .all()
                        )
                    if len(rows) == 2 and all(r["published_at"] is not None for r in rows):
                        assert all(r["lease_owner"] is None for r in rows)
                        assert all(r["lease_expires_at"] is None for r in rows)
                        break
                    await asyncio.sleep(0.15)
                else:
                    raise AssertionError("Outbox events were not marked published in time.")

                # Confirm Taskiq Worker executed platform.transport_probe and stored JSON result.
                deadline = time.monotonic() + 15.0
                seen_ids: set[str] = set()
                while time.monotonic() < deadline and len(seen_ids) < 2:
                    keys = [k async for k in rc.scan_iter(match=f"{rp}*")]
                    for k in keys:
                        raw = await rc.get(k)
                        if not raw:
                            continue
                        doc = json.loads(raw)
                        ret = doc.get("return_value")
                        if isinstance(ret, dict) and ret.get("status") == "received":
                            seen_ids.add(ret["outbox_event_id"])
                    if len(seen_ids) < 2:
                        await asyncio.sleep(0.15)
                assert seen_ids == {str(eid1), str(eid2)}

                disp_logs = _stop_proc(disp_proc)
                disp_proc = None
                assert "outbox_dispatcher_shutdown" in disp_logs
                assert "outbox_event_marked_published" in disp_logs
            finally:
                if disp_proc is not None:
                    _stop_proc(disp_proc)
                if worker_proc is not None:
                    _stop_proc(worker_proc)
                await rc.delete(q, f"autoclaim:{g}:{q}", f"autoclaim_cursor:{g}:{q}")
                keys = [k async for k in rc.scan_iter(match=f"{rp}*")]
                if keys:
                    await rc.delete(*keys)
                await _truncate(mgr)
                await mgr.dispose()

    _run(scenario())


def test_redis_unavailable_and_unsupported_event_type_schedule_retry() -> None:
    """Tests 2 & 6: Redis outage and unknown event type keep published_at NULL & schedule retry."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g, _ = _ns()

    async def scenario() -> None:
        # 1. Redis unavailable
        bad_settings = _settings(TEST_DATABASE_URL, "redis://:bad@127.0.0.1:59997/0", q, g)
        mgr = DispatcherDatabaseManager.from_settings(bad_settings)
        repo = OutboxClaimRepository(mgr.session_factory, bad_settings)
        pub_down = TaskiqRedisPublisher(bad_settings)
        runner_down = OutboxDispatcherRunner(repo, pub_down, bad_settings)
        try:
            await _truncate(mgr)
            eid_down = await _insert_outbox(mgr)
            await runner_down.process_one_batch()
            async with mgr.engine.connect() as conn:
                row = (
                    (
                        await conn.execute(
                            text(
                                "SELECT published_at, lease_owner, last_error_code, "
                                "next_attempt_at > clock_timestamp() AS is_future "
                                "FROM public.outbox_events WHERE id = :id"
                            ),
                            {"id": eid_down},
                        )
                    )
                    .mappings()
                    .one()
                )
                assert row["published_at"] is None
                assert row["lease_owner"] is None
                assert row["last_error_code"] == "PUBLISH_CONNECTION_ERROR"
                assert row["is_future"] is True

            # 2. Unsupported event type never hits Redis Stream
            good_settings = _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
            pub_good = TaskiqRedisPublisher(good_settings)
            await pub_good.startup()
            runner_good = OutboxDispatcherRunner(repo, pub_good, good_settings)
            try:
                await _truncate(mgr)
                eid_bad = await _insert_outbox(mgr, event_type="unknown.business_event")
                await runner_good.process_one_batch()
                async with mgr.engine.connect() as conn:
                    row = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT published_at, lease_owner, last_error_code "
                                    "FROM public.outbox_events WHERE id = :id"
                                ),
                                {"id": eid_bad},
                            )
                        )
                        .mappings()
                        .one()
                    )
                    assert row["published_at"] is None
                    assert row["lease_owner"] is None
                    assert row["last_error_code"] == "UNSUPPORTED_EVENT_TYPE"
                async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
                    assert await rc.xlen(q) == 0
                    await rc.delete(q)
            finally:
                await pub_good.shutdown()
        finally:
            await pub_down.shutdown()
            await _truncate(mgr)
            await mgr.dispose()

    _run(scenario())


def test_redis_accepted_pg_failure_produces_safe_duplicate_with_same_id() -> None:
    """Test 3: Redis succeeds, mark_published fails -> lease expires -> republish same outbox_id."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g, _ = _ns()

    async def scenario() -> None:
        settings = _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
        mgr = DispatcherDatabaseManager.from_settings(settings)
        repo = OutboxClaimRepository(mgr.session_factory, settings)
        pub = TaskiqRedisPublisher(settings)
        await pub.startup()
        try:
            async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
                await _truncate(mgr)
                eid = await _insert_outbox(mgr, payload={"at_least_once": True})

                # Pass 1: Redis accepts, PostgreSQL mark_published fails.
                real_mark = repo.mark_published
                repo.mark_published = AsyncMock(  # type: ignore[method-assign]
                    side_effect=DispatcherPersistenceError("simulated pg outage")
                )
                runner = OutboxDispatcherRunner(repo, pub, settings)
                await runner.process_one_batch()

                # Event remains unpublished; Redis stream ALREADY has copy #1!
                assert await rc.xlen(q) == 1
                async with mgr.engine.connect() as conn:
                    assert (
                        await conn.execute(
                            text("SELECT published_at FROM public.outbox_events WHERE id = :id"),
                            {"id": eid},
                        )
                    ).scalar_one() is None

                # Expire lease and restore mark_published.
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.outbox_events "
                            "SET lease_expires_at = clock_timestamp() - interval '2 seconds' "
                            "WHERE id = :id"
                        ),
                        {"id": eid},
                    )
                repo.mark_published = real_mark  # type: ignore[method-assign]

                # Pass 2: Republished -> Redis now has 2 messages with SAME outbox_event_id!
                await runner.process_one_batch()
                entries = await rc.xrange(q)
                assert len(entries) == 2
                outbox_ids = []
                task_ids = []
                for _, fields in entries:
                    msg = json.loads(fields["data"])
                    outbox_ids.append(msg["kwargs"]["envelope"]["outbox_event_id"])
                    task_ids.append(msg["task_id"])
                assert outbox_ids == [str(eid), str(eid)]
                assert len(set(task_ids)) == 2  # distinct transport IDs per attempt

                async with mgr.engine.connect() as conn:
                    pub_at = (
                        await conn.execute(
                            text("SELECT published_at FROM public.outbox_events WHERE id = :id"),
                            {"id": eid},
                        )
                    ).scalar_one()
                    assert pub_at is not None
                await rc.delete(q)
        finally:
            await pub.shutdown()
            await _truncate(mgr)
            await mgr.dispose()

    _run(scenario())


def test_lost_lease_fencing_and_active_batch_lease_renewal() -> None:
    """Tests 4 & 5: Stale mark_published rejected; heartbeat protects active batch past lease."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g, _ = _ns()

    async def scenario() -> None:
        settings = _settings(
            TEST_DATABASE_URL,
            TEST_REDIS_URL,
            q,
            g,
            lease_seconds=1.5,
            renewal_seconds=0.25,
            statement_timeout_ms=1000,
        )
        mgr_a = DispatcherDatabaseManager.from_settings(settings)
        mgr_b = DispatcherDatabaseManager.from_settings(settings)
        repo_a = OutboxClaimRepository(mgr_a.session_factory, settings)
        repo_b = OutboxClaimRepository(mgr_b.session_factory, settings)
        try:
            await _truncate(mgr_a)
            # Test 4: Stale mark_published fencing
            (eid,) = [await _insert_outbox(mgr_a)]
            ba = await repo_a.claim_batch(batch_size=1)
            tok_a = ba[0].lease_owner
            async with mgr_a.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.outbox_events "
                        "SET lease_expires_at = clock_timestamp() - interval '2 seconds' "
                        "WHERE id = :id"
                    ),
                    {"id": eid},
                )
            bb = await repo_b.claim_batch(batch_size=1)
            tok_b = bb[0].lease_owner
            assert tok_a != tok_b

            # Stale owner A cannot mark_published or renew B's lease.
            with pytest.raises(LostLeaseError):
                await repo_a.mark_published(event_id=eid, lease_token=tok_a)
            assert await repo_a.renew_lease(event_ids=[eid], lease_token=tok_a) == 0

            # B still holds unpublished row.
            completed = await repo_b.mark_published(event_id=eid, lease_token=tok_b)
            assert completed.published_at is not None
            # Already-published row cannot be renewed.
            assert await repo_b.renew_lease(event_ids=[eid], lease_token=tok_b) == 0

            # Test 5: Heartbeat renews active batch exceeding initial 1.5s lease!
            await _truncate(mgr_a)
            ids = [await _insert_outbox(mgr_a, payload={"i": i}) for i in range(3)]
            stolen_attempts = 0

            class SlowFakePublisher:
                async def publish(self, _event: Any) -> PublishOutcome:
                    nonlocal stolen_attempts
                    await asyncio.sleep(0.75)  # 3 * 0.75s = 2.25s > 1.5s initial lease!
                    stolen = await repo_b.claim_batch(batch_size=3)
                    stolen_attempts += len(stolen)
                    return PublishOutcome(status=PublishStatus.PUBLISHED, transport_task_id="t")

            runner = OutboxDispatcherRunner(repo_a, SlowFakePublisher(), settings)  # type: ignore[arg-type]
            assert await runner.process_one_batch() == 3
            assert stolen_attempts == 0
            async with mgr_a.engine.connect() as conn:
                pub_count = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE id = ANY(:ids) AND published_at IS NOT NULL"
                        ),
                        {"ids": ids},
                    )
                ).scalar_one()
                assert pub_count == 3
        finally:
            await _truncate(mgr_a)
            await mgr_a.dispose()
            await mgr_b.dispose()

    _run(scenario())


def test_heartbeat_real_stolen_lease_still_halts_batch() -> None:
    """Confirm lease fencing stays intact: a real stolen lease stops subsequent batch updates."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g, _ = _ns()

    async def scenario() -> None:
        settings = _settings(
            TEST_DATABASE_URL,
            TEST_REDIS_URL,
            q,
            g,
            lease_seconds=1.5,
            renewal_seconds=0.1,
            statement_timeout_ms=1000,
        )
        mgr_a = DispatcherDatabaseManager.from_settings(settings)
        mgr_b = DispatcherDatabaseManager.from_settings(settings)
        repo_a = OutboxClaimRepository(mgr_a.session_factory, settings)
        repo_b = OutboxClaimRepository(mgr_b.session_factory, settings)
        try:
            await _truncate(mgr_a)
            ids = [await _insert_outbox(mgr_a, payload={"i": i}) for i in range(2)]
            publish_calls = 0

            class StealingFakePublisher:
                async def publish(self, event: Any) -> PublishOutcome:
                    nonlocal publish_calls
                    publish_calls += 1
                    if publish_calls == 1:
                        # Force expiry and real takeover of the second row while event 1 publishes.
                        async with mgr_b.engine.begin() as conn:
                            await conn.execute(
                                text(
                                    "UPDATE public.outbox_events "
                                    "SET lease_expires_at = clock_timestamp() "
                                    "- interval '2 seconds' "
                                    "WHERE id = :id"
                                ),
                                {"id": ids[1]},
                            )
                        stolen = await repo_b.claim_batch(batch_size=1)
                        assert len(stolen) == 1
                        # Give heartbeat time to observe the stolen lease.
                        await asyncio.sleep(0.25)
                    return PublishOutcome(status=PublishStatus.PUBLISHED, transport_task_id="t")

            runner = OutboxDispatcherRunner(repo_a, StealingFakePublisher(), settings)  # type: ignore[arg-type]
            await runner.process_one_batch()
            # Stale owner A must stop before publishing the stolen second event.
            assert publish_calls == 1
            async with mgr_a.engine.connect() as conn:
                pub_count = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE id = ANY(:ids) AND published_at IS NOT NULL"
                        ),
                        {"ids": ids},
                    )
                ).scalar_one()
                assert pub_count == 0
        finally:
            await _truncate(mgr_a)
            await mgr_a.dispose()
            await mgr_b.dispose()

    _run(scenario())


def test_heartbeat_no_false_positive_when_tick_races_mark_published() -> None:
    """Deterministically interleave mark_published with heartbeat; zero false lease_lost."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g, _ = _ns()

    async def scenario() -> None:
        settings = _settings(
            TEST_DATABASE_URL,
            TEST_REDIS_URL,
            q,
            g,
            lease_seconds=2.0,
            renewal_seconds=0.05,
            statement_timeout_ms=1000,
        )
        mgr = DispatcherDatabaseManager.from_settings(settings)
        repo = OutboxClaimRepository(mgr.session_factory, settings)
        try:
            await _truncate(mgr)
            ids = [await _insert_outbox(mgr, payload={"i": i}) for i in range(3)]
            orig_mark = repo.mark_published
            first_mark_entered = asyncio.Event()

            async def delayed_mark(*args: Any, **kwargs: Any) -> Any:
                first_mark_entered.set()
                await asyncio.sleep(0.15)  # spans 3 heartbeat intervals while finalizing
                return await orig_mark(*args, **kwargs)

            repo.mark_published = delayed_mark  # type: ignore[method-assign]

            class FastFakePublisher:
                async def publish(self, _event: Any) -> PublishOutcome:
                    return PublishOutcome(status=PublishStatus.PUBLISHED, transport_task_id="t")

            runner = OutboxDispatcherRunner(repo, FastFakePublisher(), settings)  # type: ignore[arg-type]
            await runner.process_one_batch()
            assert first_mark_entered.is_set()
            async with mgr.engine.connect() as conn:
                pub_count = (
                    await conn.execute(
                        text(
                            "SELECT count(*) FROM public.outbox_events "
                            "WHERE id = ANY(:ids) AND published_at IS NOT NULL"
                        ),
                        {"ids": ids},
                    )
                ).scalar_one()
                assert pub_count == 3
        finally:
            await _truncate(mgr)
            await mgr.dispose()

    _run(scenario())
