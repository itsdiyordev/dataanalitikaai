"""Real Redis Stream delivery semantics & recovery integration tests (TASK 1.7.1)."""

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Coroutine
from contextlib import suppress
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from taskiq_worker.broker import ReliableRedisStreamBroker, create_broker
from taskiq_worker.settings import WorkerSettings

TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
_TESTS_INTEGRATION_DIR = str(Path(__file__).resolve().parent)

pytestmark = pytest.mark.skipif(not TEST_REDIS_URL, reason="TEST_REDIS_URL is not set.")


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    return asyncio.run(coro)


def _new_namespace() -> tuple[str, str, str, str]:
    run_id = uuid4().hex[:12]
    return (
        f"ada:sem:stream:{run_id}",
        f"ada_sem_group_{run_id}",
        f"ada:sem:result:{run_id}",
        f"ada:sem:mark:{run_id}",
    )


def _spawn_worker(
    *,
    queue_name: str,
    group_name: str,
    result_prefix: str,
    idle_timeout_ms: int = 300,
    recovery_interval_s: float = 0.1,
    recovery_lock_timeout_s: float = 5.0,
    start_id: str = "0",
    task_modules: tuple[str, ...] = ("taskiq_worker.tasks", "semantic_tasks"),
) -> subprocess.Popen[str]:
    assert TEST_REDIS_URL is not None
    env = os.environ.copy()
    existing_py = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        f"{_TESTS_INTEGRATION_DIR}{os.pathsep}{existing_py}"
        if existing_py
        else _TESTS_INTEGRATION_DIR
    )
    env.update(
        {
            "WORKER_ENV": "test",
            "WORKER_LOG_LEVEL": "INFO",
            "REDIS_URL": TEST_REDIS_URL,
            "REDIS_QUEUE_NAME": queue_name,
            "REDIS_CONSUMER_GROUP": group_name,
            "REDIS_CONSUMER_GROUP_START_ID": start_id,
            "REDIS_PENDING_IDLE_TIMEOUT_MS": str(idle_timeout_ms),
            "REDIS_RECOVERY_INTERVAL_SECONDS": str(recovery_interval_s),
            "REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS": str(recovery_lock_timeout_s),
            "REDIS_RESULT_PREFIX": result_prefix,
            "REDIS_RESULT_BACKEND_ENABLED": "true",
            "REDIS_RESULT_EX_TIME_SECONDS": "60",
            "REDIS_XREAD_BLOCK_MS": "200",
        }
    )
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "taskiq",
            "worker",
            "taskiq_worker.broker:broker",
            *task_modules,
            "--workers",
            "1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        creationflags=flags,
        start_new_session=(sys.platform != "win32"),
    )


def _kill_process_tree(proc: subprocess.Popen[str]) -> None:
    """Forcefully kill Taskiq supervisor and its spawned child worker process."""
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
            capture_output=True,
        )
    else:
        # Taskiq spawns non-daemon child workers via multiprocessing ("spawn");
        # kill the entire POSIX process group so no orphan worker survives.
        with suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)


def _stop_worker(proc: subprocess.Popen[str], *, force: bool = False) -> None:
    if proc.poll() is None:
        if force:
            _kill_process_tree(proc)
        elif sys.platform == "win32":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=8.0)
        except subprocess.TimeoutExpired:
            _kill_process_tree(proc)
            proc.wait(timeout=5.0)
    if proc.stdout is not None:
        proc.stdout.close()


async def _wait_for_group(
    client: Redis, queue_name: str, group_name: str, timeout: float = 12.0
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            groups = await client.xinfo_groups(queue_name)
            if any(g.get("name") == group_name for g in groups):
                return
        except Exception:
            pass
        await asyncio.sleep(0.1)
    raise AssertionError(f"Consumer group {group_name} not created within {timeout}s.")


async def _wait_for_event_prefix(
    client: Redis, marker_key: str, prefix: str, timeout: float = 12.0
) -> list[str]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        events = await client.lrange(f"{marker_key}:events", 0, -1)
        if any(e.startswith(prefix) for e in events):
            return list(events)
        await asyncio.sleep(0.05)
    raise AssertionError(f"Timed out waiting for event {prefix!r} on {marker_key}.")


async def _pending_count(client: Redis, queue_name: str, group_name: str) -> int:
    info = await client.xpending(queue_name, group_name)
    return int(info["pending"])


async def _cleanup_keys(
    client: Redis, queue_name: str, group_name: str, result_prefix: str, marker_key: str
) -> None:
    await client.delete(
        queue_name,
        f"autoclaim:{group_name}:{queue_name}",
        f"autoclaim_cursor:{group_name}:{queue_name}",
    )
    for pat in (f"{result_prefix}*", f"{marker_key}*"):
        keys = [k async for k in client.scan_iter(match=pat)]
        if keys:
            await client.delete(*keys)


def _client_broker(
    queue_name: str,
    group_name: str,
    result_prefix: str,
    *,
    start_id: str = "0",
) -> ReliableRedisStreamBroker:
    assert TEST_REDIS_URL is not None
    return create_broker(
        WorkerSettings(
            _env_file=None,
            WORKER_ENV="test",
            REDIS_URL=TEST_REDIS_URL,
            REDIS_QUEUE_NAME=queue_name,
            REDIS_CONSUMER_GROUP=group_name,
            REDIS_CONSUMER_GROUP_START_ID=start_id,  # type: ignore[arg-type]
            REDIS_RESULT_PREFIX=result_prefix,
            REDIS_RESULT_BACKEND_ENABLED=True,
            REDIS_RESULT_EX_TIME_SECONDS=60,
            REDIS_XREAD_BLOCK_MS=200,
        )
    )


async def _stub_record(marker_key: str, sleep_seconds: float = 0.0) -> str:
    raise AssertionError("stub")


async def _stub_hold(marker_key: str, release_key: str) -> str:
    raise AssertionError("stub")


async def _stub_fail(marker_key: str) -> str:
    raise AssertionError("stub")


def test_crash_before_ack_recovered_without_new_message() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp, mk = _new_namespace()
    release_key = f"{mk}:release"

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            worker_a = _spawn_worker(
                queue_name=q, group_name=g, result_prefix=rp, idle_timeout_ms=300
            )
            worker_b: subprocess.Popen[str] | None = None
            try:
                await _wait_for_group(rc, q, g)
                broker = _client_broker(q, g, rp)
                await broker.startup()
                try:
                    task = broker.register_task(_stub_hold, task_name="semantic.hold_until_key")
                    await task.kiq(mk, release_key)
                finally:
                    await broker.shutdown()

                # Wait deterministically until Worker A has received & started the task.
                await _wait_for_event_prefix(rc, mk, "start:")
                assert await _pending_count(rc, q, g) == 1

                # Forcefully terminate Worker A BEFORE completion / XACK.
                _stop_worker(worker_a, force=True)
                assert await _pending_count(rc, q, g) == 1

                # Allow Worker B to release the reclaimed task; DO NOT publish a 2nd message!
                await rc.set(release_key, "1")
                worker_b = _spawn_worker(
                    queue_name=q,
                    group_name=g,
                    result_prefix=rp,
                    idle_timeout_ms=300,
                    recovery_interval_s=0.1,
                )
                events = await _wait_for_event_prefix(rc, mk, "done:", timeout=12.0)
                assert len([e for e in events if e.startswith("start:")]) == 2
                # Wait briefly for XACK to finalize after completion.
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and await _pending_count(rc, q, g) != 0:
                    await asyncio.sleep(0.05)
                assert await _pending_count(rc, q, g) == 0
            finally:
                _stop_worker(worker_a, force=True)
                if worker_b is not None:
                    _stop_worker(worker_b)
                await _cleanup_keys(rc, q, g, rp, mk)

    _run(scenario())


def test_initial_consumer_group_position_consumes_preexisting_message() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp, mk = _new_namespace()

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            # Publish directly into Redis Stream BEFORE any consumer group exists!
            raw_msg = json.dumps(
                {
                    "task_id": uuid4().hex,
                    "task_name": "semantic.record",
                    "labels": {},
                    "args": [mk, 0.0],
                    "kwargs": {},
                }
            ).encode()
            await rc.xadd(q, {"data": raw_msg})
            assert await rc.xinfo_groups(q) == []

            worker = _spawn_worker(queue_name=q, group_name=g, result_prefix=rp, start_id="0")
            try:
                await _wait_for_event_prefix(rc, mk, "done:", timeout=12.0)
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and await _pending_count(rc, q, g) != 0:
                    await asyncio.sleep(0.05)
                assert await _pending_count(rc, q, g) == 0
                assert int(await rc.get(f"{mk}:count") or "0") == 1
            finally:
                _stop_worker(worker)
                await _cleanup_keys(rc, q, g, rp, mk)

    _run(scenario())


def test_long_running_task_redelivery_after_short_idle_timeout() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp, mk = _new_namespace()

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            worker_a = _spawn_worker(
                queue_name=q,
                group_name=g,
                result_prefix=rp,
                idle_timeout_ms=300,
                recovery_interval_s=0.1,
            )
            worker_b: subprocess.Popen[str] | None = None
            try:
                await _wait_for_group(rc, q, g)
                broker = _client_broker(q, g, rp)
                await broker.startup()
                try:
                    task = broker.register_task(_stub_record, task_name="semantic.record")
                    await task.kiq(mk, 1.2)
                finally:
                    await broker.shutdown()

                await _wait_for_event_prefix(rc, mk, "start:")
                worker_b = _spawn_worker(
                    queue_name=q,
                    group_name=g,
                    result_prefix=rp,
                    idle_timeout_ms=300,
                    recovery_interval_s=0.1,
                )
                # Expect duplicate execution (>1) while Worker A is still running past idle_timeout.
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    if int(await rc.get(f"{mk}:count") or "0") >= 2:
                        break
                    await asyncio.sleep(0.05)
                count = int(await rc.get(f"{mk}:count") or "0")
                assert count >= 2, f"Expected duplicate redelivery past idle_timeout, got {count}"
            finally:
                _stop_worker(worker_a)
                if worker_b is not None:
                    _stop_worker(worker_b)
                await _cleanup_keys(rc, q, g, rp, mk)

    _run(scenario())


def test_recovery_lock_expiration_and_multi_worker_recovery() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp, mk = _new_namespace()
    release_key = f"{mk}:release"
    lock_key = f"autoclaim:{g}:{q}"

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            worker_a = _spawn_worker(
                queue_name=q, group_name=g, result_prefix=rp, idle_timeout_ms=60_000
            )
            worker_b: subprocess.Popen[str] | None = None
            worker_c: subprocess.Popen[str] | None = None
            try:
                await _wait_for_group(rc, q, g)
                broker = _client_broker(q, g, rp)
                await broker.startup()
                try:
                    task = broker.register_task(_stub_hold, task_name="semantic.hold_until_key")
                    await task.kiq(mk, release_key)
                finally:
                    await broker.shutdown()

                await _wait_for_event_prefix(rc, mk, "start:")
                _stop_worker(worker_a, force=True)

                # Simulate a dead worker's recovery lock with finite TTL (1.0s).
                await rc.set(lock_key, "stale-lock-token", ex=1)
                await rc.set(release_key, "1")

                worker_b = _spawn_worker(
                    queue_name=q,
                    group_name=g,
                    result_prefix=rp,
                    idle_timeout_ms=1000,
                    recovery_interval_s=0.1,
                    recovery_lock_timeout_s=5.0,
                )
                worker_c = _spawn_worker(
                    queue_name=q,
                    group_name=g,
                    result_prefix=rp,
                    idle_timeout_ms=1000,
                    recovery_interval_s=0.1,
                    recovery_lock_timeout_s=5.0,
                )
                # After the 1s lock expires, one worker reclaims & completes the pending entry.
                events = await _wait_for_event_prefix(rc, mk, "done:", timeout=12.0)
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and await _pending_count(rc, q, g) != 0:
                    await asyncio.sleep(0.05)
                assert await _pending_count(rc, q, g) == 0
                assert await rc.get(lock_key) != "stale-lock-token"
                # Stop active recovery loops cleanly before asserting no leaked lock key,
                # avoiding a race where the peer worker briefly holds its own lock scan.
                _stop_worker(worker_b)
                worker_b = None
                _stop_worker(worker_c)
                worker_c = None
                lock_deadline = time.monotonic() + 2.0
                while time.monotonic() < lock_deadline and await rc.exists(lock_key) != 0:
                    await asyncio.sleep(0.05)
                assert await rc.exists(lock_key) == 0
                count = int(await rc.get(f"{mk}:count") or "0")
                assert count == 2, (
                    f"Expected exactly 2 executions (A + 1 recovery), got {count}: {events}"
                )
            finally:
                _stop_worker(worker_a, force=True)
                if worker_b is not None:
                    _stop_worker(worker_b)
                if worker_c is not None:
                    _stop_worker(worker_c)
                await _cleanup_keys(rc, q, g, rp, mk)

    _run(scenario())


def test_single_normal_message_two_workers_and_exception_ack() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp, mk = _new_namespace()
    mk_fail = f"{mk}:fail"

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            worker_a = _spawn_worker(queue_name=q, group_name=g, result_prefix=rp)
            worker_b = _spawn_worker(queue_name=q, group_name=g, result_prefix=rp)
            try:
                await _wait_for_group(rc, q, g)
                broker = _client_broker(q, g, rp)
                await broker.startup()
                try:
                    rec = broker.register_task(_stub_record, task_name="semantic.record")
                    h_ok = await rec.kiq(mk, 0.0)
                    r_ok = await h_ok.wait_result(timeout=12.0)
                    assert not r_ok.is_err
                    assert int(await rc.get(f"{mk}:count") or "0") == 1

                    # Task exception is saved in result backend and ACKed by Taskiq Receiver.
                    fail = broker.register_task(_stub_fail, task_name="semantic.fail")
                    h_fail = await fail.kiq(mk_fail)
                    r_fail = await h_fail.wait_result(timeout=12.0)
                    assert r_fail.is_err
                    assert int(await rc.get(f"{mk_fail}:count") or "0") == 1
                finally:
                    await broker.shutdown()

                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and await _pending_count(rc, q, g) != 0:
                    await asyncio.sleep(0.05)
                assert await _pending_count(rc, q, g) == 0
            finally:
                _stop_worker(worker_a)
                _stop_worker(worker_b)
                await _cleanup_keys(rc, q, g, rp, mk)

    _run(scenario())


def test_graceful_shutdown_completes_or_leaves_pending_safely() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp, mk = _new_namespace()

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            worker = _spawn_worker(
                queue_name=q, group_name=g, result_prefix=rp, idle_timeout_ms=60_000
            )
            try:
                await _wait_for_group(rc, q, g)
                broker = _client_broker(q, g, rp)
                await broker.startup()
                try:
                    rec = broker.register_task(_stub_record, task_name="semantic.record")
                    await rec.kiq(mk, 0.6)
                finally:
                    await broker.shutdown()

                await _wait_for_event_prefix(rc, mk, "start:")
                _stop_worker(worker, force=False)
                # Either task finished and was ACKed (done present & pending==0),
                # OR shutdown interrupted it before ACK (pending==1, recoverable later).
                events = await rc.lrange(f"{mk}:events", 0, -1)
                pending = await _pending_count(rc, q, g)
                done = any(e.startswith("done:") for e in events)
                assert (done and pending == 0) or (not done and pending == 1)
            finally:
                _stop_worker(worker, force=True)
                await _cleanup_keys(rc, q, g, rp, mk)

    _run(scenario())


def test_recovery_handles_redis_disconnect_gracefully() -> None:
    assert TEST_REDIS_URL is not None
    broker = _client_broker("ada:sem:disc", "ada_sem_disc", "ada:sem:disc_res")

    async def scenario() -> None:
        fake_lock = MagicMock()
        fake_lock.acquire = AsyncMock(return_value=True)
        fake_lock.release = AsyncMock(side_effect=RedisConnectionError("secret_pw_drop"))
        fake_redis = MagicMock()
        fake_redis.lock = MagicMock(return_value=fake_lock)
        fake_redis.get = AsyncMock(return_value=b"0-0")
        fake_redis.xautoclaim = AsyncMock(side_effect=RedisConnectionError("secret_pw_drop"))

        entries = await broker._claim_pending_entries(fake_redis, "ada:sem:disc")
        assert entries == []
        fake_lock.release.assert_awaited_once()

    _run(scenario())
