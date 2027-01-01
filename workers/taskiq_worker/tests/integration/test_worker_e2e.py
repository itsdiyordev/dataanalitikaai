"""End-to-end Redis Stream Taskiq smoke test (requires TEST_REDIS_URL).

Starts ``taskiq worker`` as an independent OS subprocess, publishes
``platform.ping`` into a unique isolated Redis Stream, verifies completion
and deterministic output, stops the worker cleanly, and cleans up keys.
"""

import asyncio
import os
import signal
import subprocess
import sys
import time
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from taskiq_worker.broker import create_broker
from taskiq_worker.settings import WorkerSettings

TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")


@pytest.mark.skipif(not TEST_REDIS_URL, reason="TEST_REDIS_URL is not set.")
def test_taskiq_worker_e2e_diagnostic_ping() -> None:
    assert TEST_REDIS_URL is not None
    run_id = uuid4().hex[:12]
    queue_name = f"ada:e2e:stream:{run_id}"
    group_name = f"ada_e2e_group_{run_id}"
    result_prefix = f"ada:e2e:result:{run_id}"
    correlation_id = f"e2e-{run_id}"

    env = os.environ.copy()
    env.update(
        {
            "WORKER_ENV": "test",
            "WORKER_LOG_LEVEL": "INFO",
            "REDIS_URL": TEST_REDIS_URL,
            "REDIS_QUEUE_NAME": queue_name,
            "REDIS_CONSUMER_GROUP": group_name,
            "REDIS_RESULT_PREFIX": result_prefix,
            "REDIS_RESULT_BACKEND_ENABLED": "true",
            "REDIS_RESULT_EX_TIME_SECONDS": "60",
            "REDIS_XREAD_BLOCK_MS": "500",
        }
    )

    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    with subprocess.Popen(
        [
            sys.executable,
            "-m",
            "taskiq",
            "worker",
            "taskiq_worker.broker:broker",
            "taskiq_worker.tasks",
            "--workers",
            "1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        creationflags=creationflags,
    ) as worker_proc:
        try:

            async def run_producer() -> tuple[dict[str, str], bool]:
                redis_client: Redis = Redis.from_url(TEST_REDIS_URL, decode_responses=True)  # type: ignore[no-untyped-call]
                try:
                    # Wait until the independent worker creates the stream consumer group.
                    deadline = time.monotonic() + 15.0
                    group_ready = False
                    while time.monotonic() < deadline:
                        if worker_proc.poll() is not None:
                            out = worker_proc.stdout.read() if worker_proc.stdout else ""
                            raise AssertionError(f"Worker exited prematurely:\n{out}")
                        try:
                            groups = await redis_client.xinfo_groups(queue_name)
                            if any(g.get("name") == group_name for g in groups):
                                group_ready = True
                                break
                        except Exception:
                            pass
                        await asyncio.sleep(0.2)
                    assert group_ready, f"Consumer group {group_name} was not created in time."

                    settings = WorkerSettings(
                        _env_file=None,
                        WORKER_ENV="test",
                        REDIS_URL=TEST_REDIS_URL,
                        REDIS_QUEUE_NAME=queue_name,
                        REDIS_CONSUMER_GROUP=group_name,
                        REDIS_RESULT_PREFIX=result_prefix,
                        REDIS_RESULT_BACKEND_ENABLED=True,
                        REDIS_RESULT_EX_TIME_SECONDS=60,
                        REDIS_XREAD_BLOCK_MS=500,
                    )
                    broker = create_broker(settings)
                    await broker.startup()
                    try:
                        ping_task = broker.register_task(
                            func=_noop_ping,
                            task_name="platform.ping",
                        )
                        handle = await ping_task.kiq(correlation_id)
                        result = await handle.wait_result(timeout=15.0)
                        assert not result.is_err, f"Task failed: {result.error!r}"
                        payload = result.return_value
                        assert isinstance(payload, dict)
                        pong_ok = bool(await redis_client.ping())
                        return payload, pong_ok
                    finally:
                        await broker.shutdown()
                finally:
                    # Clean up isolated test stream and result keys.
                    await redis_client.delete(queue_name)
                    keys = [k async for k in redis_client.scan_iter(match=f"{result_prefix}*")]
                    if keys:
                        await redis_client.delete(*keys)
                    await redis_client.aclose()

            payload, redis_alive = asyncio.run(run_producer())
            assert payload == {
                "status": "pong",
                "correlation_id": correlation_id,
                "worker": "taskiq_worker",
            }
            assert redis_alive is True
        finally:
            if worker_proc.poll() is None:
                if sys.platform == "win32":
                    worker_proc.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    worker_proc.send_signal(signal.SIGTERM)
                try:
                    worker_proc.wait(timeout=8.0)
                except subprocess.TimeoutExpired:
                    worker_proc.kill()
                    worker_proc.wait(timeout=5.0)


async def _noop_ping(correlation_id: str) -> dict[str, str]:
    """Client-side stub matching ``platform.ping`` task name without importing worker tasks."""
    raise AssertionError("Producer stub must never execute locally.")
