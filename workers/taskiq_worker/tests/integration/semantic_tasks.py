"""Test-only tasks used strictly by ``test_delivery_semantics.py``."""

import asyncio
import os

from redis.asyncio import Redis

from taskiq_worker.broker import broker


def _redis() -> Redis:
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


@broker.task(task_name="semantic.record")
async def semantic_record(marker_key: str, sleep_seconds: float = 0.0) -> str:
    """Increment execution counter, mark start, optionally sleep, then mark done."""
    async with _redis() as client:
        attempt = await client.incr(f"{marker_key}:count")
        await client.rpush(f"{marker_key}:events", f"start:{os.getpid()}:{attempt}")
        if sleep_seconds > 0:
            await asyncio.sleep(sleep_seconds)
        await client.rpush(f"{marker_key}:events", f"done:{os.getpid()}:{attempt}")
    return f"ok:{attempt}"


@broker.task(task_name="semantic.hold_until_key")
async def semantic_hold_until_key(marker_key: str, release_key: str) -> str:
    """Signal started and block until ``release_key`` appears in Redis."""
    async with _redis() as client:
        attempt = await client.incr(f"{marker_key}:count")
        await client.rpush(f"{marker_key}:events", f"start:{os.getpid()}:{attempt}")
        while not await client.exists(release_key):
            await asyncio.sleep(0.05)
        await client.rpush(f"{marker_key}:events", f"done:{os.getpid()}:{attempt}")
    return f"released:{attempt}"


@broker.task(task_name="semantic.fail")
async def semantic_fail(marker_key: str) -> str:
    """Record execution and raise an ordinary task exception."""
    async with _redis() as client:
        await client.incr(f"{marker_key}:count")
    raise RuntimeError("intentional_diagnostic_error")
