"""Redis Stream XAUTOCLAIM cursor pagination & deleted PEL entry tests (TASK 1.7.1.1)."""

import asyncio
import json
import logging
import os
from collections.abc import Coroutine
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from taskiq_worker.broker import ReliableRedisStreamBroker, create_broker
from taskiq_worker.settings import WorkerSettings

TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(not TEST_REDIS_URL, reason="TEST_REDIS_URL is not set.")


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    return asyncio.run(coro)


def _new_ns() -> tuple[str, str, str]:
    run_id = uuid4().hex[:12]
    return f"ada:pel:stream:{run_id}", f"ada_pel_group_{run_id}", f"ada:pel:res:{run_id}"


def _make_broker(
    queue_name: str,
    group_name: str,
    result_prefix: str,
    *,
    consumer_name: str = "recovery-worker",
    idle_timeout_ms: int = 300_000,
    batch_size: int = 100,
) -> ReliableRedisStreamBroker:
    assert TEST_REDIS_URL is not None
    broker = create_broker(
        WorkerSettings(
            _env_file=None,
            WORKER_ENV="test",
            REDIS_URL=TEST_REDIS_URL,
            REDIS_QUEUE_NAME=queue_name,
            REDIS_CONSUMER_GROUP=group_name,
            REDIS_CONSUMER_GROUP_START_ID="0",
            REDIS_PENDING_IDLE_TIMEOUT_MS=idle_timeout_ms,
            REDIS_UNACKED_BATCH_SIZE=batch_size,
            REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS=30.0,
            REDIS_RECOVERY_INTERVAL_SECONDS=0.05,
            REDIS_RESULT_PREFIX=result_prefix,
            REDIS_RESULT_BACKEND_ENABLED=False,
            REDIS_XREAD_BLOCK_MS=100,
        )
    )
    broker.consumer_name = consumer_name
    return broker


async def _cleanup(rc: Redis, q: str, g: str) -> None:
    await rc.delete(q, f"autoclaim:{g}:{q}", f"autoclaim_cursor:{g}:{q}")


def test_large_pel_pagination_prevents_starvation_past_1000_entries() -> None:
    """First 1000 PEL entries are fresh; 150 entries beyond position 1000 are eligible.

    With COUNT=100, Redis XAUTOCLAIM inspects at most ~1000 entries per call.
    A broker hardcoded to start_id="0-0" would starve entries 1000..1149 forever.
    """
    assert TEST_REDIS_URL is not None
    q, g, rp = _new_ns()
    cursor_key = f"autoclaim_cursor:{g}:{q}"
    total_count = 1150
    fresh_count = 1000

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=False) as rc:
            try:
                await rc.xgroup_create(q, g, id="0", mkstream=True)

                # Pipeline 1150 messages into the stream.
                pipe = rc.pipeline(transaction=False)
                for idx in range(total_count):
                    payload = json.dumps({"idx": idx}).encode()
                    pipe.xadd(q, {b"data": payload})
                msg_ids: list[bytes] = await pipe.execute()
                assert len(msg_ids) == total_count

                # Move all 1150 entries into the consumer group's PEL under dead_consumer.
                fetched = await rc.xreadgroup(g, "dead_consumer", {q: ">"}, count=total_count)
                assert sum(len(entries) for _, entries in fetched) == total_count

                # Set first 1000 entries to fresh idle time (0 ms) and last 150 to eligible (600s).
                fresh_ids = msg_ids[:fresh_count]
                eligible_ids = msg_ids[fresh_count:]
                for start in range(0, len(fresh_ids), 200):
                    await rc.xclaim(
                        q, g, "active_consumer", 0, fresh_ids[start : start + 200], idle=0
                    )
                await rc.xclaim(q, g, "dead_consumer", 0, eligible_ids, idle=600_000)

                # Use two separate broker instances to prove cursor survives restart/handoff.
                broker_1 = _make_broker(
                    q, g, rp, consumer_name="rec-1", idle_timeout_ms=300_000, batch_size=100
                )
                broker_2 = _make_broker(
                    q, g, rp, consumer_name="rec-2", idle_timeout_ms=300_000, batch_size=100
                )

                claimed_ids: set[bytes] = set()
                # First call scans the first ~1000 fresh entries and advances the Redis cursor.
                first_batch = await broker_1._claim_pending_entries(rc, q)
                for mid, _ in first_batch:
                    claimed_ids.add(mid)
                cursor_after_first = await rc.get(cursor_key)
                assert cursor_after_first is not None and cursor_after_first != b"0-0"

                # Subsequent calls from a restarted broker continue from persisted cursor.
                for _ in range(10):
                    batch = await broker_2._claim_pending_entries(rc, q)
                    for mid, _ in batch:
                        claimed_ids.add(mid)
                    if await rc.get(cursor_key) is None:
                        break

                # Eligible entries beyond position 1000 MUST all be recovered.
                assert set(eligible_ids).issubset(claimed_ids)
                # Fresh entries in positions 0..999 MUST NOT be reclaimed.
                assert claimed_ids.isdisjoint(set(fresh_ids))
                # Wrap-around to 0-0 deletes cursor key cleanly.
                assert await rc.get(cursor_key) is None
            finally:
                await _cleanup(rc, q, g)

    _run(scenario())


def test_deleted_pel_entry_cleaned_without_redundant_xack_and_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp = _new_ns()

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=False) as rc:
            try:
                await rc.xgroup_create(q, g, id="0", mkstream=True)
                msg_id: bytes = await rc.xadd(q, {b"data": b'{"task":"gone"}'})
                await rc.xreadgroup(g, "dead_consumer", {q: ">"}, count=1)
                await rc.xclaim(q, g, "dead_consumer", 0, [msg_id], idle=600_000)
                assert int((await rc.xpending(q, g))["pending"]) == 1

                # Delete the stream entry while it is still pending in the PEL.
                assert await rc.xdel(q, msg_id) == 1

                broker = _make_broker(q, g, rp, idle_timeout_ms=100, batch_size=10)
                xack_spy = AsyncMock(wraps=rc.xack)
                rc.xack = xack_spy  # type: ignore[method-assign]

                with caplog.at_level(logging.WARNING, logger="taskiq_worker.broker"):
                    entries = await broker._claim_pending_entries(rc, q)

                assert entries == []
                # Redis 8.12.2 removes deleted IDs from PEL via XAUTOCLAIM; no redundant XACK.
                assert xack_spy.await_count == 0
                assert int((await rc.xpending(q, g))["pending"]) == 0
                assert any(
                    getattr(rec, "event", None) == "pending_entries_deleted_in_stream"
                    and getattr(rec, "deleted_count", None) == 1
                    for rec in caplog.records
                )
            finally:
                await _cleanup(rc, q, g)

    _run(scenario())


def test_cursor_preserved_on_redis_error_and_unexpected_shape() -> None:
    assert TEST_REDIS_URL is not None
    broker = _make_broker("ada:pel:err", "ada_pel_err", "ada:pel:err_res")

    async def scenario() -> None:
        fake_lock = MagicMock()
        fake_lock.acquire = AsyncMock(return_value=True)
        fake_lock.release = AsyncMock(return_value=None)

        fake_redis = MagicMock()
        fake_redis.lock = MagicMock(return_value=fake_lock)
        fake_redis.get = AsyncMock(return_value=b"100-5")
        fake_redis.set = AsyncMock(return_value=True)
        fake_redis.delete = AsyncMock(return_value=1)

        # 1. Redis error during XAUTOCLAIM -> cursor MUST NOT advance.
        fake_redis.xautoclaim = AsyncMock(side_effect=RedisConnectionError("secret_drop"))
        assert await broker._claim_pending_entries(fake_redis, "ada:pel:err") == []
        fake_redis.set.assert_not_awaited()
        fake_redis.delete.assert_not_awaited()

        # 2. Unexpected response shape -> cursor MUST NOT advance.
        fake_redis.xautoclaim = AsyncMock(return_value="bad-shape")
        assert await broker._claim_pending_entries(fake_redis, "ada:pel:err") == []
        fake_redis.set.assert_not_awaited()
        fake_redis.delete.assert_not_awaited()

        # 3. Corrupted cursor value safely falls back to "0-0".
        fake_redis.get = AsyncMock(return_value=b"not-a-stream-id")
        fake_redis.xautoclaim = AsyncMock(return_value=[b"0-0", [], []])
        assert await broker._claim_pending_entries(fake_redis, "ada:pel:err") == []
        assert fake_redis.xautoclaim.await_args is not None
        assert fake_redis.xautoclaim.await_args.kwargs["start_id"] == "0-0"
        fake_redis.delete.assert_awaited_once()

    _run(scenario())


def test_malformed_entry_without_data_field_is_acked_safely() -> None:
    assert TEST_REDIS_URL is not None
    q, g, rp = _new_ns()

    async def scenario() -> None:
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=False) as rc:
            try:
                await rc.xgroup_create(q, g, id="0", mkstream=True)
                await rc.xadd(q, {b"wrong_field": b"bad"})
                broker = _make_broker(q, g, rp, idle_timeout_ms=100, batch_size=10)

                async def pull_once() -> None:
                    gen = broker.listen()
                    try:
                        await asyncio.wait_for(anext(gen), timeout=0.4)
                    except (TimeoutError, StopAsyncIteration):
                        pass
                    finally:
                        await gen.aclose()

                await pull_once()
                assert int((await rc.xpending(q, g))["pending"]) == 0
            finally:
                await _cleanup(rc, q, g)

    _run(scenario())
