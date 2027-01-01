"""Deterministic Redis publish outcome & fault-injection tests (TASK 1.7.4.1)."""

import asyncio
import json
import os
import sys
from collections.abc import Coroutine
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import text
from taskiq_redis import RedisStreamBroker

from outbox_dispatcher.database import DispatcherDatabaseManager
from outbox_dispatcher.publisher import PublishStatus, TaskiqRedisPublisher
from outbox_dispatcher.repository import OutboxClaimRepository
from outbox_dispatcher.runner import OutboxDispatcherRunner
from outbox_dispatcher.settings import DispatcherSettings

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")

pytestmark = pytest.mark.skipif(
    not (TEST_DATABASE_URL and TEST_REDIS_URL),
    reason="TEST_DATABASE_URL and TEST_REDIS_URL are required.",
)


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _ns() -> tuple[str, str]:
    run_id = uuid4().hex[:12]
    return f"ada:t1741:stream:{run_id}", f"ada_t1741_grp_{run_id}"


def _settings(pg_url: str, redis_url: str, q: str, g: str) -> DispatcherSettings:
    return DispatcherSettings(
        _env_file=None,
        OUTBOX_ENV="test",
        OUTBOX_DISPATCHER_ID="disp-outcome-test",
        OUTBOX_DATABASE_URL=pg_url,
        OUTBOX_REDIS_URL=redis_url,
        OUTBOX_REDIS_QUEUE_NAME=q,
        OUTBOX_REDIS_CONSUMER_GROUP=g,
        OUTBOX_REDIS_CONSUMER_GROUP_START_ID="0",
        OUTBOX_LEASE_DURATION_SECONDS=30.0,
        OUTBOX_LEASE_RENEWAL_INTERVAL_SECONDS=10.0,
    )


async def _truncate(mgr: DispatcherDatabaseManager) -> None:
    async with mgr.engine.begin() as conn:
        await conn.execute(text("DELETE FROM public.outbox_events"))


async def _insert(mgr: DispatcherDatabaseManager, payload: dict[str, Any]) -> UUID:
    eid = uuid4()
    async with mgr.engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO public.outbox_events "
                "(id, event_type, schema_version, aggregate_type, aggregate_id, payload, "
                "correlation_id, idempotency_key) "
                "VALUES (:id, 'diagnostic.transport_probe', '1.0', 'diagnostic_probe', "
                ":aid, CAST(:p AS jsonb), 'corr_1741', :ik)"
            ),
            {"id": eid, "aid": uuid4(), "p": json.dumps(payload), "ik": f"t1741:{eid}"},
        )
    return eid


def test_explicit_zero_redis_retries_configured() -> None:
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g = _ns()
    settings = _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
    publisher = TaskiqRedisPublisher(settings)
    pool = publisher._broker.connection_pool  # noqa: SLF001
    retry_obj = pool.connection_kwargs["retry"]
    assert retry_obj._retries == 0  # noqa: SLF001
    assert pool.connection_kwargs["retry_on_timeout"] is False
    assert pool.connection_kwargs["retry_on_error"] == []


@pytest.mark.parametrize(
    ("fault", "expected_code"),
    [
        (RedisConnectionError("lost reply after xadd"), "PUBLISH_CONNECTION_ERROR"),
        (RedisTimeoutError("reply timed out after xadd"), "PUBLISH_TIMEOUT"),
    ],
)
def test_xadd_accepted_then_response_lost_classified_ambiguous_and_recovered(
    fault: BaseException,
    expected_code: str,
) -> None:
    """Tests 1 & 4: Real XADD succeeds, reply is lost -> AMBIGUOUS_FAILURE -> retry -> 2 msgs."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g = _ns()

    async def scenario() -> None:
        settings = _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
        mgr = DispatcherDatabaseManager.from_settings(settings)
        repo = OutboxClaimRepository(mgr.session_factory, settings)
        real_broker = RedisStreamBroker(
            url=TEST_REDIS_URL,
            queue_name=q,
            consumer_group_name=g,
            consumer_id="0",
            mkstream=True,
        )
        await real_broker.startup()
        try:
            async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
                await _truncate(mgr)
                eid = await _insert(mgr, {"fault": expected_code})

                # Wrapper executes real XADD first, then injects lost-response fault once.
                real_kick = real_broker.kick
                fault_pending = True

                async def flaky_kick(msg: Any) -> None:
                    nonlocal fault_pending
                    await real_kick(msg)
                    if fault_pending:
                        fault_pending = False
                        raise fault

                real_broker.kick = flaky_kick  # type: ignore[method-assign]
                pub = TaskiqRedisPublisher(settings, broker=real_broker)
                runner = OutboxDispatcherRunner(repo, pub, settings)

                # Attempt 1: XADD executed on Redis, client raises fault -> AMBIGUOUS_FAILURE.
                claimed_1 = await repo.claim_batch(batch_size=1)
                assert len(claimed_1) == 1
                outcome_1 = await pub.publish(claimed_1[0])
                assert outcome_1.status is PublishStatus.AMBIGUOUS_FAILURE
                assert outcome_1.error_code == expected_code

                # Release for retry (never mark published).
                await repo.release_for_retry(
                    event_id=eid,
                    lease_token=claimed_1[0].lease_owner,
                    attempt_count=claimed_1[0].attempt_count,
                    error_code=outcome_1.error_code,
                )
                assert await rc.xlen(q) == 1

                # Make event eligible again and dispatch attempt 2.
                async with mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "UPDATE public.outbox_events "
                            "SET next_attempt_at = clock_timestamp() - interval '1 second' "
                            "WHERE id = :id"
                        ),
                        {"id": eid},
                    )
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
                assert len(set(task_ids)) == 2

                async with mgr.engine.connect() as conn:
                    row = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT published_at, last_error_code "
                                    "FROM public.outbox_events WHERE id = :id"
                                ),
                                {"id": eid},
                            )
                        )
                        .mappings()
                        .one()
                    )
                    assert row["published_at"] is not None
                    assert row["last_error_code"] == expected_code
                await rc.delete(q)
        finally:
            await real_broker.shutdown()
            await _truncate(mgr)
            await mgr.dispose()

    _run(scenario())


def test_redis_server_rejection_classified_definite_failure() -> None:
    """Test 3: Real Redis WRONGTYPE rejection on XADD -> DEFINITE_FAILURE (PUBLISH_REJECTED)."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g = _ns()

    async def scenario() -> None:
        settings = _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
        mgr = DispatcherDatabaseManager.from_settings(settings)
        repo = OutboxClaimRepository(mgr.session_factory, settings)
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as rc:
            # Occupy the stream key with a STRING so Redis rejects XADD with WRONGTYPE.
            await rc.set(q, "not-a-stream")
            pub = TaskiqRedisPublisher(settings)
            try:
                await _truncate(mgr)
                eid = await _insert(mgr, {"reject": True})
                claimed = await repo.claim_batch(batch_size=1)
                outcome = await pub.publish(claimed[0])
                assert outcome.status is PublishStatus.DEFINITE_FAILURE
                assert outcome.error_code == "PUBLISH_REJECTED"

                # Sanity check: ResponseError path also verified directly on mocked broker.
                fake_broker = MagicMock()
                fake_broker.kick = AsyncMock(side_effect=ResponseError("OOM command not allowed"))
                fake_pub = TaskiqRedisPublisher(settings, broker=fake_broker)
                fake_out = await fake_pub.publish(claimed[0])
                assert fake_out.status is PublishStatus.DEFINITE_FAILURE
                assert fake_out.error_code == "PUBLISH_REJECTED"

                # Event remains unpublished in PostgreSQL.
                async with mgr.engine.connect() as conn:
                    assert (
                        await conn.execute(
                            text("SELECT published_at FROM public.outbox_events WHERE id = :id"),
                            {"id": eid},
                        )
                    ).scalar_one() is None
            finally:
                await pub.shutdown()
                await rc.delete(q)
                await _truncate(mgr)
                await mgr.dispose()

    _run(scenario())


def test_cancellation_during_publish_is_reraised_and_leaves_event_recoverable() -> None:
    """Test 5: CancelledError during kick() propagates, does not publish, keeps lease."""
    assert TEST_DATABASE_URL is not None and TEST_REDIS_URL is not None
    q, g = _ns()

    async def scenario() -> None:
        settings = _settings(TEST_DATABASE_URL, TEST_REDIS_URL, q, g)
        mgr = DispatcherDatabaseManager.from_settings(settings)
        repo = OutboxClaimRepository(mgr.session_factory, settings)
        fake_broker = MagicMock()
        fake_broker.kick = AsyncMock(side_effect=asyncio.CancelledError())
        pub = TaskiqRedisPublisher(settings, broker=fake_broker)
        try:
            await _truncate(mgr)
            eid = await _insert(mgr, {"cancel": True})
            claimed = await repo.claim_batch(batch_size=1)
            tok_a = claimed[0].lease_owner

            with pytest.raises(asyncio.CancelledError):
                await pub.publish(claimed[0])

            # Event MUST stay unpublished and keep its original lease until expiry.
            async with mgr.engine.connect() as conn:
                row = (
                    (
                        await conn.execute(
                            text(
                                "SELECT published_at, lease_owner "
                                "FROM public.outbox_events WHERE id = :id"
                            ),
                            {"id": eid},
                        )
                    )
                    .mappings()
                    .one()
                )
                assert row["published_at"] is None
                assert row["lease_owner"] == tok_a

            # After lease expires, another claim recovers it cleanly.
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.outbox_events "
                        "SET lease_expires_at = clock_timestamp() - interval '2 seconds' "
                        "WHERE id = :id"
                    ),
                    {"id": eid},
                )
            reclaimed = await repo.claim_batch(batch_size=1)
            assert len(reclaimed) == 1
            assert reclaimed[0].id == eid
            assert reclaimed[0].lease_owner != tok_a
        finally:
            await _truncate(mgr)
            await mgr.dispose()

    _run(scenario())
