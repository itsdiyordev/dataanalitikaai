"""Real PostgreSQL 18.7 Transactional Outbox integration & hardening tests (TASK 1.7.2.1)."""

import asyncio
import logging
import os
import sys
from collections.abc import Coroutine
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError

from autonomous_data_analyst.bootstrap.config import AppEnv, Settings, get_settings
from autonomous_data_analyst.infrastructure.database import DatabaseManager, session_scope
from autonomous_data_analyst.infrastructure.outbox import (
    DuplicateOutboxEventError,
    OutboxEvent,
    OutboxEventEnvelope,
    OutboxEventImmutableError,
    OutboxPersistenceError,
    OutboxProducer,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
API_ROOT = Path(__file__).resolve().parents[2]

pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; real PostgreSQL outbox tests skipped.",
)


def _run_async(coro: Coroutine[Any, Any, Any]) -> Any:
    if sys.platform == "win32":
        return asyncio.run(coro, loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(coro)


def _make_settings(url: str) -> Settings:
    return Settings(
        _env_file=None,
        APP_ENV=AppEnv.TEST,
        DATABASE_URL=url,
        DB_POOL_SIZE=6,
        DB_MAX_OVERFLOW=4,
    )


def _run_alembic_cycle(url: str, *, include_downgrade: bool = False) -> None:
    """Run real Alembic upgrade (and optional downgrade/upgrade) using Settings."""
    old_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    try:
        cfg = Config(str(API_ROOT / "alembic.ini"))
        command.upgrade(cfg, "head")
        if include_downgrade:
            command.downgrade(cfg, "base")
            command.upgrade(cfg, "head")
    finally:
        if old_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = old_url
        get_settings.cache_clear()


@pytest.fixture(scope="module")
def migrated_db_url() -> str:
    assert TEST_DATABASE_URL is not None
    _run_alembic_cycle(TEST_DATABASE_URL, include_downgrade=True)
    return TEST_DATABASE_URL


def test_alembic_migration_schema_indexes_and_constraints(migrated_db_url: str) -> None:
    async def scenario() -> None:
        manager = DatabaseManager.from_settings(_make_settings(migrated_db_url))
        try:
            async with manager.engine.connect() as conn:
                cols = {
                    row[0]: row[1]
                    for row in (
                        await conn.execute(
                            text(
                                "SELECT column_name, data_type FROM information_schema.columns "
                                "WHERE table_schema='public' AND table_name='outbox_events'"
                            )
                        )
                    ).all()
                }
                assert cols["id"] == "uuid"
                assert cols["payload"] == "jsonb"
                assert cols["created_at"] == "timestamp with time zone"
                assert cols["published_at"] == "timestamp with time zone"
                assert cols["next_attempt_at"] == "timestamp with time zone"
                assert cols["lease_expires_at"] == "timestamp with time zone"
                assert cols["last_error_at"] == "timestamp with time zone"
                assert cols["attempt_count"] == "integer"

                idx_defs = {
                    row[0]: row[1]
                    for row in (
                        await conn.execute(
                            text(
                                "SELECT indexname, indexdef FROM pg_indexes "
                                "WHERE schemaname='public' AND tablename='outbox_events'"
                            )
                        )
                    ).all()
                }
                assert {
                    "pk_outbox_events",
                    "uq_outbox_events_idempotency_key",
                    "ix_outbox_events_pending_dispatch",
                    "ix_outbox_events_lease_recovery",
                    "ix_outbox_events_aggregate",
                }.issubset(idx_defs.keys())
                uq_def = idx_defs["uq_outbox_events_idempotency_key"].lower()
                assert "create unique index" in uq_def
                assert "idempotency_key is not null" in uq_def

                checks = {
                    row[0]
                    for row in (
                        await conn.execute(
                            text(
                                "SELECT conname FROM pg_constraint "
                                "WHERE conrelid='outbox_events'::regclass AND contype='c'"
                            )
                        )
                    ).all()
                }
                assert {
                    "ck_outbox_events_attempt_count_non_negative",
                    "ck_outbox_events_payload_is_object",
                    "ck_outbox_events_event_type_non_empty",
                    "ck_outbox_events_schema_version_non_empty",
                    "ck_outbox_events_aggregate_type_non_empty",
                    "ck_outbox_events_idempotency_key_non_empty",
                    "ck_outbox_events_lease_consistency",
                }.issubset(checks)
        finally:
            await manager.dispose()

    _run_async(scenario())


def test_atomic_commit_rollback_and_duplicate_rolls_back_business(
    migrated_db_url: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    biz_table = f"tmp_biz_{uuid4().hex[:12]}"
    producer = OutboxProducer()
    secret_value = "NEVER_LOG_THIS_PAYLOAD_42"

    async def scenario() -> None:
        manager = DatabaseManager.from_settings(_make_settings(migrated_db_url))
        try:
            async with manager.engine.begin() as conn:
                await conn.execute(
                    text(f"CREATE TABLE {biz_table} (id UUID PRIMARY KEY, label TEXT NOT NULL)")
                )

            # Scenario 1: Normal commit + invisibility before commit.
            biz_ok_id = uuid4()
            idem_key = f"idem:{biz_ok_id}"
            evt_ok = OutboxEventEnvelope(
                event_type="diagnostic.ping",
                schema_version="1.0",
                aggregate_type="test_record",
                aggregate_id=biz_ok_id,
                payload={"ref": str(biz_ok_id), "secret": secret_value},
                correlation_id="corr_atomic_ok",
                idempotency_key=idem_key,
            )
            with caplog.at_level(logging.INFO, logger="autonomous_data_analyst.outbox.producer"):
                async with session_scope(manager.session_factory) as s1, s1.begin():
                    await s1.execute(
                        text(f"INSERT INTO {biz_table} (id, label) VALUES (:id, :lbl)"),
                        {"id": biz_ok_id, "lbl": "committed"},
                    )
                    res = await producer.append_event(s1, evt_ok)
                    assert res.event_id == evt_ok.id

                    async with manager.engine.connect() as reader:
                        uncommitted_count = (
                            await reader.execute(
                                text("SELECT count(*) FROM outbox_events WHERE id = :id"),
                                {"id": res.event_id},
                            )
                        ).scalar_one()
                        assert uncommitted_count == 0

            async with manager.engine.connect() as reader:
                assert (
                    await reader.execute(
                        text(f"SELECT count(*) FROM {biz_table} WHERE id = :id"),
                        {"id": biz_ok_id},
                    )
                ).scalar_one() == 1
                assert (
                    await reader.execute(
                        text("SELECT count(*) FROM outbox_events WHERE id = :id"),
                        {"id": evt_ok.id},
                    )
                ).scalar_one() == 1
            assert secret_value not in caplog.text

            # Scenario 2: Normal rollback.
            biz_rb_id = uuid4()
            evt_rb = OutboxEventEnvelope(
                event_type="diagnostic.ping",
                schema_version="1.0",
                aggregate_type="test_record",
                aggregate_id=biz_rb_id,
                payload={"ref": str(biz_rb_id)},
                idempotency_key=f"idem:{biz_rb_id}",
            )
            with pytest.raises(RuntimeError, match="force rollback"):
                async with session_scope(manager.session_factory) as s2, s2.begin():
                    await s2.execute(
                        text(f"INSERT INTO {biz_table} (id, label) VALUES (:id, :lbl)"),
                        {"id": biz_rb_id, "lbl": "rolled_back"},
                    )
                    await producer.append_event(s2, evt_rb)
                    raise RuntimeError("force rollback")

            async with manager.engine.connect() as reader:
                assert (
                    await reader.execute(
                        text(f"SELECT count(*) FROM {biz_table} WHERE id = :id"),
                        {"id": biz_rb_id},
                    )
                ).scalar_one() == 0
                assert (
                    await reader.execute(
                        text("SELECT count(*) FROM outbox_events WHERE id = :id"),
                        {"id": evt_rb.id},
                    )
                ).scalar_one() == 0

            # Scenario 3: Duplicate event inside business transaction rolls back business row.
            # Default behavior raises DuplicateOutboxEventError for ALL duplicate variations!
            variants = [
                # Exact match (new event ID)
                dict(
                    event_type="diagnostic.ping",
                    schema_version="1.0",
                    aggregate_type="test_record",
                    aggregate_id=biz_ok_id,
                    payload={"ref": str(biz_ok_id), "secret": secret_value},
                    correlation_id="corr_atomic_ok",
                ),
                # Different event_type
                dict(
                    event_type="other.event",
                    schema_version="1.0",
                    aggregate_type="test_record",
                    aggregate_id=biz_ok_id,
                    payload={"ref": str(biz_ok_id)},
                    correlation_id="corr_atomic_ok",
                ),
                # Different schema_version
                dict(
                    event_type="diagnostic.ping",
                    schema_version="2.0",
                    aggregate_type="test_record",
                    aggregate_id=biz_ok_id,
                    payload={"ref": str(biz_ok_id)},
                    correlation_id="corr_atomic_ok",
                ),
                # Different aggregate_type & aggregate_id
                dict(
                    event_type="diagnostic.ping",
                    schema_version="1.0",
                    aggregate_type="different_agg",
                    aggregate_id=uuid4(),
                    payload={"ref": "other"},
                    correlation_id="corr_atomic_ok",
                ),
                # Different payload
                dict(
                    event_type="diagnostic.ping",
                    schema_version="1.0",
                    aggregate_type="test_record",
                    aggregate_id=biz_ok_id,
                    payload={"tampered": True},
                    correlation_id="corr_atomic_ok",
                ),
                # Different correlation_id
                dict(
                    event_type="diagnostic.ping",
                    schema_version="1.0",
                    aggregate_type="test_record",
                    aggregate_id=biz_ok_id,
                    payload={"ref": str(biz_ok_id), "secret": secret_value},
                    correlation_id="corr_different",
                ),
            ]
            for variant in variants:
                biz_dup_id = uuid4()
                dup_evt = OutboxEventEnvelope(idempotency_key=idem_key, **variant)  # type: ignore[arg-type]
                with pytest.raises(DuplicateOutboxEventError) as exc_info:
                    async with session_scope(manager.session_factory) as s_dup, s_dup.begin():
                        await s_dup.execute(
                            text(f"INSERT INTO {biz_table} (id, label) VALUES (:id, :lbl)"),
                            {"id": biz_dup_id, "lbl": "must_roll_back"},
                        )
                        await producer.append_event(s_dup, dup_evt)
                assert secret_value not in str(exc_info.value)
                assert "INSERT INTO" not in str(exc_info.value)

                async with manager.engine.connect() as reader:
                    assert (
                        await reader.execute(
                            text(f"SELECT count(*) FROM {biz_table} WHERE id = :id"),
                            {"id": biz_dup_id},
                        )
                    ).scalar_one() == 0

            # Original outbox event remains completely unchanged.
            async with session_scope(manager.session_factory) as reader_sess:
                original = (
                    await reader_sess.execute(
                        select(OutboxEvent).where(OutboxEvent.idempotency_key == idem_key)
                    )
                ).scalar_one()
                assert original.id == evt_ok.id
                assert original.event_type == "diagnostic.ping"
                assert original.schema_version == "1.0"
                assert original.aggregate_type == "test_record"
                assert original.aggregate_id == biz_ok_id
                assert original.payload == {"ref": str(biz_ok_id), "secret": secret_value}
                assert original.correlation_id == "corr_atomic_ok"
        finally:
            async with manager.engine.begin() as conn:
                await conn.execute(text(f"DROP TABLE IF EXISTS {biz_table}"))
                await conn.execute(
                    text("DELETE FROM outbox_events WHERE aggregate_type = 'test_record'")
                )
            await manager.dispose()

    _run_async(scenario())


def test_concurrent_duplicate_business_transactions_with_barrier(migrated_db_url: str) -> None:
    """Scenario 4: Two real concurrent business+outbox transactions race via Barrier(2)."""
    biz_table = f"tmp_conc_biz_{uuid4().hex[:12]}"
    shared_idem_key = f"conc-biz:{uuid4().hex}"
    producer = OutboxProducer()

    async def scenario() -> None:
        manager = DatabaseManager.from_settings(_make_settings(migrated_db_url))
        try:
            async with manager.engine.begin() as conn:
                await conn.execute(
                    text(f"CREATE TABLE {biz_table} (id UUID PRIMARY KEY, worker TEXT NOT NULL)")
                )

            barrier = asyncio.Barrier(2)

            async def attempt(worker_label: str) -> str:
                biz_id = uuid4()
                evt = OutboxEventEnvelope(
                    event_type="diagnostic.ping",
                    schema_version="1.0",
                    aggregate_type="conc_record",
                    aggregate_id=biz_id,
                    payload={"worker": worker_label},
                    idempotency_key=shared_idem_key,
                )
                try:
                    async with session_scope(manager.session_factory) as session, session.begin():
                        await session.execute(
                            text(f"INSERT INTO {biz_table} (id, worker) VALUES (:id, :w)"),
                            {"id": biz_id, "w": worker_label},
                        )
                        # Synchronize both sessions right before inserting the conflicting key.
                        await barrier.wait()
                        await producer.append_event(session, evt)
                    return "committed"
                except DuplicateOutboxEventError:
                    return "duplicate"

            outcomes = await asyncio.gather(attempt("tx-1"), attempt("tx-2"))
            assert sorted(outcomes) == ["committed", "duplicate"]

            # Exactly ONE business record and ONE outbox event must remain.
            async with manager.engine.connect() as reader:
                biz_count = (
                    await reader.execute(text(f"SELECT count(*) FROM {biz_table}"))
                ).scalar_one()
                evt_count = (
                    await reader.execute(
                        text("SELECT count(*) FROM outbox_events WHERE idempotency_key = :k"),
                        {"k": shared_idem_key},
                    )
                ).scalar_one()
                assert biz_count == 1
                assert evt_count == 1

            # Multiple NULL idempotency keys remain independently insertable.
            async with session_scope(manager.session_factory) as session, session.begin():
                r1 = await producer.append_event(
                    session,
                    OutboxEventEnvelope(
                        event_type="diagnostic.ping",
                        schema_version="1.0",
                        aggregate_type="conc_record",
                        aggregate_id=uuid4(),
                        payload={"n": 1},
                        idempotency_key=None,
                    ),
                )
                r2 = await producer.append_event(
                    session,
                    OutboxEventEnvelope(
                        event_type="diagnostic.ping",
                        schema_version="1.0",
                        aggregate_type="conc_record",
                        aggregate_id=uuid4(),
                        payload={"n": 2},
                        idempotency_key=None,
                    ),
                )
                assert r1.event_id != r2.event_id
        finally:
            async with manager.engine.begin() as conn:
                await conn.execute(text(f"DROP TABLE IF EXISTS {biz_table}"))
                await conn.execute(
                    text("DELETE FROM outbox_events WHERE aggregate_type = 'conc_record'")
                )
            await manager.dispose()

    _run_async(scenario())


def test_event_immutability_and_delivery_fields_mutability(migrated_db_url: str) -> None:
    producer = OutboxProducer()

    async def scenario() -> None:
        manager = DatabaseManager.from_settings(_make_settings(migrated_db_url))
        try:
            evt = OutboxEventEnvelope(
                event_type="diagnostic.ping",
                schema_version="1.0",
                aggregate_type="immut_test",
                aggregate_id=uuid4(),
                payload={"original": True},
                idempotency_key=f"immut:{uuid4().hex}",
            )
            async with session_scope(manager.session_factory) as session, session.begin():
                await producer.append_event(session, evt)

            # Mutating any immutable identity/content field MUST raise OutboxEventImmutableError.
            with pytest.raises(OutboxEventImmutableError):
                async with session_scope(manager.session_factory) as session, session.begin():
                    row = (
                        await session.execute(select(OutboxEvent).where(OutboxEvent.id == evt.id))
                    ).scalar_one()
                    row.payload = {"tampered": True}
                    await session.flush()

            with pytest.raises(OutboxEventImmutableError):
                async with session_scope(manager.session_factory) as session, session.begin():
                    row = (
                        await session.execute(select(OutboxEvent).where(OutboxEvent.id == evt.id))
                    ).scalar_one()
                    row.event_type = "tampered.event"
                    await session.flush()

            # Mutating delivery-state fields MUST succeed (for future Outbox Dispatcher).
            now = datetime.now(UTC)
            async with session_scope(manager.session_factory) as session, session.begin():
                row = (
                    await session.execute(select(OutboxEvent).where(OutboxEvent.id == evt.id))
                ).scalar_one()
                row.attempt_count = 1
                row.next_attempt_at = now + timedelta(seconds=10)
                row.lease_owner = "dispatcher-test"
                row.lease_expires_at = now + timedelta(seconds=30)
                row.last_error_code = "TRANSIENT_REDIS_ERROR"
                row.last_error_at = now
                row.published_at = now
        finally:
            async with manager.engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM outbox_events WHERE aggregate_type = 'immut_test'")
                )
            await manager.dispose()

    _run_async(scenario())


def test_database_check_constraints_and_error_sanitization(migrated_db_url: str) -> None:
    async def scenario() -> None:
        manager = DatabaseManager.from_settings(_make_settings(migrated_db_url))
        try:
            with pytest.raises(IntegrityError):
                async with manager.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO outbox_events "
                            "(id, event_type, schema_version, aggregate_type, aggregate_id, "
                            "payload, attempt_count) "
                            "VALUES (:id, 'a.b', '1.0', 'agg', :agg_id, '{}'::jsonb, -1)"
                        ),
                        {"id": uuid4(), "agg_id": uuid4()},
                    )

            with pytest.raises(IntegrityError):
                async with manager.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO outbox_events "
                            "(id, event_type, schema_version, aggregate_type, aggregate_id, "
                            "payload) VALUES (:id, 'a.b', '1.0', 'agg', :agg_id, '[1,2,3]'::jsonb)"
                        ),
                        {"id": uuid4(), "agg_id": uuid4()},
                    )

            with pytest.raises(IntegrityError):
                async with manager.engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO outbox_events "
                            "(id, event_type, schema_version, aggregate_type, aggregate_id, "
                            "payload, lease_owner, lease_expires_at) "
                            "VALUES (:id, 'a.b', '1.0', 'agg', :agg_id, "
                            "'{}'::jsonb, 'disp-1', NULL)"
                        ),
                        {"id": uuid4(), "agg_id": uuid4()},
                    )

            producer = OutboxProducer()
            dup_pk_id = uuid4()
            evt_1 = OutboxEventEnvelope(
                id=dup_pk_id,
                event_type="diagnostic.ping",
                schema_version="1.0",
                aggregate_type="bad_db",
                aggregate_id=uuid4(),
                payload={"x": "secret_sql_marker"},
                idempotency_key=None,
            )
            async with session_scope(manager.session_factory) as session, session.begin():
                res = await producer.append_event(session, evt_1)
                assert res.event_id == dup_pk_id

            with pytest.raises(OutboxPersistenceError) as exc_info:
                async with session_scope(manager.session_factory) as session, session.begin():
                    await producer.append_event(session, evt_1)
            assert "secret_sql_marker" not in str(exc_info.value)
            assert "INSERT INTO" not in str(exc_info.value)
        finally:
            async with manager.engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM outbox_events WHERE aggregate_type = 'bad_db'")
                )
            await manager.dispose()

    _run_async(scenario())
