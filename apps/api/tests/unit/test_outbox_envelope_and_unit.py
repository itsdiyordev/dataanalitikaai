"""Unit tests for OutboxEventEnvelope validation, security, and producer invariants."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from autonomous_data_analyst.infrastructure.outbox import (
    IMMUTABLE_OUTBOX_FIELDS,
    MAX_OUTBOX_PAYLOAD_BYTES,
    MAX_OUTBOX_PAYLOAD_DEPTH,
    MUTABLE_OUTBOX_DELIVERY_FIELDS,
    DuplicateOutboxEventError,
    OutboxEventEnvelope,
    OutboxProducer,
)


def _valid_kwargs(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "event_type": "dataset.ingest_requested",
        "schema_version": "1.0",
        "aggregate_type": "dataset",
        "aggregate_id": uuid4(),
        "payload": {"dataset_id": str(uuid4()), "version": 1},
        "correlation_id": "req_01jabcdef",
        "idempotency_key": "ingest:dataset:v1",
    }
    data.update(overrides)
    return data


def test_envelope_valid_frozen_and_normalized_utc() -> None:
    offset_tz = timezone(timedelta(hours=5))
    ts = datetime(2027, 1, 1, 18, 0, 0, tzinfo=offset_tz)
    env = OutboxEventEnvelope(**_valid_kwargs(created_at=ts))
    assert env.created_at.tzinfo == UTC
    assert env.created_at.hour == 13
    assert '"version":1' in env.serialized_payload_json()

    with pytest.raises(ValidationError):
        env.event_type = "other.event"  # type: ignore[misc]

    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(unexpected_field="x"))


@pytest.mark.parametrize(
    "bad_event_type",
    ["", "single", "UPPER.case", "bad..dots", "has space.event", ".leading", "trailing."],
)
def test_envelope_rejects_invalid_event_type(bad_event_type: str) -> None:
    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(event_type=bad_event_type))


@pytest.mark.parametrize("bad_version", ["", "1", "v1.0", "1.0.0.0", "1.a"])
def test_envelope_rejects_invalid_schema_version(bad_version: str) -> None:
    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(schema_version=bad_version))


def test_envelope_rejects_naive_timestamp_and_bad_keys() -> None:
    with pytest.raises(ValidationError, match="timezone-aware"):
        OutboxEventEnvelope(**_valid_kwargs(created_at=datetime(2027, 1, 1, 12, 0)))

    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(idempotency_key="   "))

    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(idempotency_key="bad\x00key"))

    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(correlation_id="bad space id"))


@pytest.mark.parametrize(
    "bad_payload",
    [
        {"obj": object()},
        {"dt": datetime.now(UTC)},
        {"s": {1, 2, 3}},
        {"nan": float("nan")},
        {"inf": float("inf")},
        {"big": "x" * (MAX_OUTBOX_PAYLOAD_BYTES + 1)},
    ],
)
def test_envelope_rejects_non_json_and_oversized_payload(bad_payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        OutboxEventEnvelope(**_valid_kwargs(payload=bad_payload))


def test_envelope_rejects_excessive_nesting_depth() -> None:
    nested: dict[str, Any] = {"leaf": 1}
    for _ in range(MAX_OUTBOX_PAYLOAD_DEPTH + 1):
        nested = {"nested": nested}
    with pytest.raises(ValidationError, match="nesting depth"):
        OutboxEventEnvelope(**_valid_kwargs(payload=nested))


def test_producer_never_commits_or_logs_payload(caplog: pytest.LogCaptureFixture) -> None:
    secret_marker = "TOP_SECRET_PAYLOAD_VALUE_999"
    event = OutboxEventEnvelope(**_valid_kwargs(payload={"secret": secret_marker}))
    producer = OutboxProducer()

    fake_row = MagicMock()
    fake_row.id = event.id
    fake_row.event_type = event.event_type
    fake_row.schema_version = event.schema_version
    fake_row.aggregate_type = event.aggregate_type
    fake_row.aggregate_id = event.aggregate_id
    fake_row.created_at = event.created_at
    fake_row.idempotency_key = event.idempotency_key

    fake_result = MagicMock()
    fake_result.one_or_none.return_value = fake_row

    fake_session = MagicMock()
    fake_session.execute = AsyncMock(return_value=fake_result)
    fake_session.commit = AsyncMock()
    fake_session.rollback = AsyncMock()

    async def scenario() -> None:
        with caplog.at_level(logging.INFO, logger="autonomous_data_analyst.outbox.producer"):
            res = await producer.append_event(fake_session, event)
        assert res.event_id == event.id
        fake_session.commit.assert_not_awaited()
        fake_session.rollback.assert_not_awaited()
        assert secret_marker not in caplog.text

        # Duplicate conflict (RETURNING -> None) MUST raise DuplicateOutboxEventError
        # without calling commit/rollback or logging payload.
        dup_result = MagicMock()
        dup_result.one_or_none.return_value = None
        fake_session.execute = AsyncMock(return_value=dup_result)
        with pytest.raises(DuplicateOutboxEventError) as exc_info:
            await producer.append_event(fake_session, event)
        assert secret_marker not in str(exc_info.value)
        fake_session.commit.assert_not_awaited()
        fake_session.rollback.assert_not_awaited()

    asyncio.run(scenario())


def test_outbox_immutable_and_mutable_field_sets_are_disjoint() -> None:
    assert set(IMMUTABLE_OUTBOX_FIELDS).isdisjoint(set(MUTABLE_OUTBOX_DELIVERY_FIELDS))
    assert len(IMMUTABLE_OUTBOX_FIELDS) == 9
    assert len(MUTABLE_OUTBOX_DELIVERY_FIELDS) == 7
