"""Real PostgreSQL 18.7 Outbox Dispatcher concurrency, fencing, retry & RBAC tests."""

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import Coroutine
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from outbox_dispatcher.database import DispatcherDatabaseManager
from outbox_dispatcher.errors import InvalidErrorCodeError, LostLeaseError
from outbox_dispatcher.repository import OutboxClaimRepository
from outbox_dispatcher.settings import DispatcherSettings

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
REPO_ROOT = Path(__file__).resolve().parents[4]
ROLE_SQL_PATH = REPO_ROOT / "infra" / "postgres" / "01_create_outbox_dispatcher_role.sql"

pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; real PostgreSQL dispatcher tests skipped.",
)

_SUBPROCESS_CLAIM_CODE = """
import asyncio, json, os, sys
from pathlib import Path
from outbox_dispatcher.database import DispatcherDatabaseManager
from outbox_dispatcher.repository import OutboxClaimRepository
from outbox_dispatcher.settings import DispatcherSettings

url = os.environ["OUTBOX_DATABASE_URL"]
batch_size = int(sys.argv[1])
ready_file = Path(sys.argv[2])
go_file = Path(sys.argv[3])

async def main():
    settings = DispatcherSettings(_env_file=None, OUTBOX_DATABASE_URL=url)
    mgr = DispatcherDatabaseManager.from_settings(settings)
    repo = OutboxClaimRepository(mgr.session_factory, settings)
    try:
        ready_file.write_text("ready", encoding="utf-8")
        while not go_file.exists():
            await asyncio.sleep(0.01)
        claimed = await repo.claim_batch(batch_size=batch_size)
        print(json.dumps([str(e.id) for e in claimed]), flush=True)
    finally:
        await mgr.dispose()

if sys.platform == "win32":
    asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)
else:
    asyncio.run(main())
"""


def _run(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _settings(url: str) -> DispatcherSettings:
    return DispatcherSettings(
        _env_file=None,
        OUTBOX_ENV="test",
        OUTBOX_DATABASE_URL=url,
        OUTBOX_BATCH_SIZE=50,
        OUTBOX_LEASE_DURATION_SECONDS=60.0,
        OUTBOX_RETRY_BASE_SECONDS=5.0,
        OUTBOX_RETRY_MAX_SECONDS=900.0,
        OUTBOX_RETRY_JITTER_RATIO=0.20,
    )


async def _truncate_outbox(mgr: DispatcherDatabaseManager) -> None:
    async with mgr.engine.begin() as conn:
        await conn.execute(text("DELETE FROM public.outbox_events"))


async def _insert_events(
    mgr: DispatcherDatabaseManager,
    count: int,
    *,
    aggregate_type: str = "disp_test",
    next_attempt_offset_seconds: int = 0,
    published: bool = False,
) -> list[UUID]:
    ids: list[UUID] = []
    async with mgr.engine.begin() as conn:
        for i in range(count):
            eid = uuid4()
            ids.append(eid)
            await conn.execute(
                text(
                    "INSERT INTO public.outbox_events "
                    "(id, event_type, schema_version, aggregate_type, aggregate_id, payload, "
                    "correlation_id, idempotency_key, next_attempt_at, published_at) "
                    "VALUES (:id, 'diagnostic.ping', '1.0', :agg, :agg_id, "
                    "CAST(:payload AS jsonb), :corr, :idem, "
                    "clock_timestamp() + make_interval(secs => :offset), "
                    "CASE WHEN :pub THEN clock_timestamp() ELSE NULL END)"
                ),
                {
                    "id": eid,
                    "agg": aggregate_type,
                    "agg_id": uuid4(),
                    "payload": json.dumps({"idx": i}),
                    "corr": f"corr_{i}",
                    "idem": f"disp_idem:{eid}",
                    "offset": next_attempt_offset_seconds,
                    "pub": published,
                },
            )
    return ids


def test_two_independent_processes_claim_disjoint_batches(tmp_path: Path) -> None:
    """Test 1: Two real OS processes concurrently claim 10 each of 20 eligible events."""
    assert TEST_DATABASE_URL is not None

    async def scenario() -> None:
        mgr = DispatcherDatabaseManager.from_settings(_settings(TEST_DATABASE_URL))
        try:
            await _truncate_outbox(mgr)
            all_ids = {str(eid) for eid in await _insert_events(mgr, 20)}

            r1 = tmp_path / "r1"
            r2 = tmp_path / "r2"
            go = tmp_path / "go"
            env = os.environ.copy()
            env["OUTBOX_DATABASE_URL"] = TEST_DATABASE_URL

            with (
                subprocess.Popen(
                    [sys.executable, "-c", _SUBPROCESS_CLAIM_CODE, "10", str(r1), str(go)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=env,
                ) as p1,
                subprocess.Popen(
                    [sys.executable, "-c", _SUBPROCESS_CLAIM_CODE, "10", str(r2), str(go)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=env,
                ) as p2,
            ):
                while not (r1.exists() and r2.exists()):
                    await asyncio.sleep(0.02)
                go.write_text("go", encoding="utf-8")
                out1, err1 = p1.communicate(timeout=15.0)
                out2, err2 = p2.communicate(timeout=15.0)
                assert p1.returncode == 0, f"p1 failed: {err1}"
                assert p2.returncode == 0, f"p2 failed: {err2}"

            batch1 = set(json.loads(out1.strip()))
            batch2 = set(json.loads(out2.strip()))
            assert len(batch1) == 10
            assert len(batch2) == 10
            assert batch1.isdisjoint(batch2)
            assert batch1 | batch2 == all_ids
        finally:
            await _truncate_outbox(mgr)
            await mgr.dispose()

    _run(scenario())


def test_more_workers_than_events_and_claim_filters() -> None:
    """Tests 2, 6, 7, 8: Over-provisioned workers, future schedule, published, immutability."""
    assert TEST_DATABASE_URL is not None

    async def scenario() -> None:
        settings = _settings(TEST_DATABASE_URL)
        mgr_a = DispatcherDatabaseManager.from_settings(settings)
        mgr_b = DispatcherDatabaseManager.from_settings(settings)
        repo_a = OutboxClaimRepository(mgr_a.session_factory, settings)
        repo_b = OutboxClaimRepository(mgr_b.session_factory, settings)
        try:
            await _truncate_outbox(mgr_a)
            eligible = await _insert_events(mgr_a, 5)
            future_ids = await _insert_events(mgr_a, 2, next_attempt_offset_seconds=3600)
            published_ids = await _insert_events(mgr_a, 2, published=True)

            b1, b2 = await asyncio.gather(
                repo_a.claim_batch(batch_size=10),
                repo_b.claim_batch(batch_size=10),
            )
            claimed_ids = {e.id for e in b1} | {e.id for e in b2}
            assert len(b1) + len(b2) == 5
            assert claimed_ids == set(eligible)
            assert claimed_ids.isdisjoint(set(future_ids))
            assert claimed_ids.isdisjoint(set(published_ids))

            # Verify event identity & payload untouched after claim.
            for evt in [*b1, *b2]:
                assert evt.event_type == "diagnostic.ping"
                assert evt.schema_version == "1.0"
                assert evt.aggregate_type == "disp_test"
                assert evt.attempt_count == 1
                assert evt.idempotency_key == f"disp_idem:{evt.id}"
                assert "idx" in evt.payload
        finally:
            await _truncate_outbox(mgr_a)
            await mgr_a.dispose()
            await mgr_b.dispose()

    _run(scenario())


def test_expired_lease_recovery_stale_fencing_and_retry_scheduling() -> None:
    """Tests 3, 4, 5: Expired lease reclaim, stale-owner fencing, retry backoff & eligibility."""
    assert TEST_DATABASE_URL is not None

    async def scenario() -> None:
        settings = _settings(TEST_DATABASE_URL)
        mgr = DispatcherDatabaseManager.from_settings(settings)
        repo = OutboxClaimRepository(mgr.session_factory, settings)
        try:
            await _truncate_outbox(mgr)
            (eid,) = await _insert_events(mgr, 1)

            # Dispatcher A claims.
            batch_a = await repo.claim_batch(batch_size=1)
            assert len(batch_a) == 1
            tok_a = batch_a[0].lease_owner
            assert batch_a[0].attempt_count == 1

            # Expire lease via PostgreSQL server time.
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.outbox_events "
                        "SET lease_expires_at = clock_timestamp() - interval '5 seconds' "
                        "WHERE id = :id"
                    ),
                    {"id": eid},
                )

            # Dispatcher B reclaims with a NEW token and attempt_count=2.
            batch_b = await repo.claim_batch(batch_size=1)
            assert len(batch_b) == 1
            tok_b = batch_b[0].lease_owner
            assert tok_b != tok_a
            assert batch_b[0].attempt_count == 2

            # Stale owner A MUST be fenced from modifying the row.
            with pytest.raises(LostLeaseError):
                await repo.release_for_retry(
                    event_id=eid,
                    lease_token=tok_a,
                    attempt_count=1,
                    error_code="PUBLISH_TIMEOUT",
                )

            # Verify B's lease stayed intact.
            async with mgr.engine.connect() as conn:
                owner = (
                    await conn.execute(
                        text("SELECT lease_owner FROM public.outbox_events WHERE id = :id"),
                        {"id": eid},
                    )
                ).scalar_one()
                assert owner == tok_b

            # Invalid error code rejected.
            with pytest.raises(InvalidErrorCodeError):
                await repo.release_for_retry(
                    event_id=eid,
                    lease_token=tok_b,
                    attempt_count=2,
                    error_code="raw secret error",
                )

            # Owner B releases for retry cleanly.
            rel = await repo.release_for_retry(
                event_id=eid,
                lease_token=tok_b,
                attempt_count=2,
                error_code="PUBLISH_CONNECTION_ERROR",
            )
            assert rel.attempt_count == 2  # NOT incremented on release
            assert rel.last_error_code == "PUBLISH_CONNECTION_ERROR"

            # Verify lease cleared and next_attempt_at is in the future (not immediately claimable).
            assert await repo.claim_batch(batch_size=1) == []
            async with mgr.engine.connect() as conn:
                row = (
                    (
                        await conn.execute(
                            text(
                                "SELECT lease_owner, lease_expires_at, published_at, "
                                "next_attempt_at > clock_timestamp() AS is_future "
                                "FROM public.outbox_events WHERE id = :id"
                            ),
                            {"id": eid},
                        )
                    )
                    .mappings()
                    .one()
                )
                assert row["lease_owner"] is None
                assert row["lease_expires_at"] is None
                assert row["published_at"] is None
                assert row["is_future"] is True

            # Move next_attempt_at to past -> claimable again!
            async with mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.outbox_events "
                        "SET next_attempt_at = clock_timestamp() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": eid},
                )
            reclaimed = await repo.claim_batch(batch_size=1)
            assert len(reclaimed) == 1
            assert reclaimed[0].attempt_count == 3
        finally:
            await _truncate_outbox(mgr)
            await mgr.dispose()

    _run(scenario())


def test_restricted_dispatcher_role_enforces_column_privileges() -> None:
    """Verify `infra/postgres/01_create_outbox_dispatcher_role.sql` privileges on real PG."""
    assert TEST_DATABASE_URL is not None
    login_role = f"tmp_disp_login_{uuid4().hex[:8]}"
    login_pw = f"tmp_{uuid4().hex}"
    role_sql = ROLE_SQL_PATH.read_text(encoding="utf-8")

    async def scenario() -> None:
        admin_mgr = DispatcherDatabaseManager.from_settings(_settings(TEST_DATABASE_URL))
        restricted_mgr: DispatcherDatabaseManager | None = None
        try:
            await _truncate_outbox(admin_mgr)
            (eid,) = await _insert_events(admin_mgr, 1)

            # Execute actual provisioning SQL + create temporary restricted login.
            async with admin_mgr.engine.begin() as conn:
                await conn.execute(text(role_sql))
                await conn.execute(
                    text(
                        f"CREATE ROLE {login_role} LOGIN PASSWORD '{login_pw}' "
                        "NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT"
                    )
                )
                await conn.execute(text(f"GRANT ada_outbox_dispatcher TO {login_role}"))

            from sqlalchemy.engine import make_url

            restricted_url = (
                make_url(TEST_DATABASE_URL)
                .set(username=login_role, password=login_pw)
                .render_as_string(hide_password=False)
            )
            restricted_settings = _settings(restricted_url)
            restricted_mgr = DispatcherDatabaseManager.from_settings(restricted_settings)
            repo = OutboxClaimRepository(restricted_mgr.session_factory, restricted_settings)

            # 1. Allowed: claim, renew_lease, release_for_retry, and mark_published work.
            claimed = await repo.claim_batch(batch_size=1)
            assert len(claimed) == 1
            assert claimed[0].id == eid
            renewed = await repo.renew_lease(event_ids=[eid], lease_token=claimed[0].lease_owner)
            assert renewed == 1
            await repo.release_for_retry(
                event_id=eid,
                lease_token=claimed[0].lease_owner,
                attempt_count=claimed[0].attempt_count,
                error_code="PUBLISH_BROKER_ERROR",
            )
            async with admin_mgr.engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE public.outbox_events "
                        "SET next_attempt_at = clock_timestamp() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": eid},
                )
            reclaimed = await repo.claim_batch(batch_size=1)
            assert len(reclaimed) == 1
            completed = await repo.mark_published(
                event_id=eid, lease_token=reclaimed[0].lease_owner
            )
            assert completed.event_id == eid
            assert completed.published_at is not None

            # 2. Denied: mutating payload, event_type, INSERT, DELETE.
            denied_statements = [
                "UPDATE public.outbox_events SET payload = '{}'::jsonb",
                "UPDATE public.outbox_events SET event_type = 'hacked.event'",
                "DELETE FROM public.outbox_events",
            ]
            for stmt in denied_statements:
                with pytest.raises(ProgrammingError):
                    async with restricted_mgr.engine.begin() as conn:
                        await conn.execute(text(stmt))

            with pytest.raises(ProgrammingError):
                async with restricted_mgr.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO public.outbox_events "
                            "(id, event_type, schema_version, aggregate_type, aggregate_id, "
                            "payload) VALUES (:id, 'a.b', '1.0', 'agg', :aid, '{}'::jsonb)"
                        ),
                        {"id": uuid4(), "aid": uuid4()},
                    )

            # 3. Inspect EXPLAIN plan shape on claim query (sanity check).
            async with admin_mgr.engine.connect() as conn:
                plan_rows = (
                    (
                        await conn.execute(
                            text(
                                "EXPLAIN SELECT id FROM public.outbox_events "
                                "WHERE published_at IS NULL "
                                "AND next_attempt_at <= clock_timestamp() "
                                "AND (lease_expires_at IS NULL "
                                "OR lease_expires_at <= clock_timestamp()) "
                                "ORDER BY next_attempt_at, created_at, id "
                                "FOR UPDATE SKIP LOCKED LIMIT 50"
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert len(plan_rows) > 0
        finally:
            if restricted_mgr is not None:
                await restricted_mgr.dispose()
            await _truncate_outbox(admin_mgr)
            async with admin_mgr.engine.begin() as conn:
                await conn.execute(text(f"DROP ROLE IF EXISTS {login_role}"))
            await admin_mgr.dispose()

    _run(scenario())
