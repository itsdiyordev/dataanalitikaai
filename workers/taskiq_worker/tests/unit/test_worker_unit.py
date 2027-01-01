"""Unit tests for the independent Taskiq worker configuration and diagnostic task."""

import asyncio
import json
import sys

import pytest
from pydantic import ValidationError
from taskiq_redis import RedisAsyncResultBackend, RedisStreamBroker

from taskiq_worker.broker import ReliableRedisStreamBroker, create_broker
from taskiq_worker.settings import WorkerSettings, redact_redis_url
from taskiq_worker.tasks.diagnostics import (
    platform_ping,
    platform_transport_probe,
    validate_correlation_id,
)


def test_worker_settings_validation_and_redaction() -> None:
    settings = WorkerSettings(
        _env_file=None,
        WORKER_ENV="test",
        REDIS_URL="redis://:worker_secret@127.0.0.1:6379/0",
        REDIS_XREAD_BLOCK_MS=4000,
        REDIS_SOCKET_TIMEOUT_SECONDS=2.0,
    )
    assert settings.redis_consumer_group_start_id == "0"
    assert settings.redis_pending_idle_timeout_ms == 300_000
    assert settings.redis_recovery_lock_timeout_seconds == 30.0
    assert settings.redis_unacked_batch_size == 100
    assert settings.redis_recovery_interval_seconds == 2.0
    assert settings.effective_socket_timeout_seconds >= 6.0
    assert "worker_secret" not in repr(settings.redis_url)
    assert redact_redis_url("redis://:worker_secret@127.0.0.1:6379/0") == (
        "redis://***:***@127.0.0.1:6379/0"
    )

    for bad_url in ["", "http://127.0.0.1:6379/0", "redis:///0", "not-a-url"]:
        with pytest.raises(ValidationError):
            WorkerSettings(_env_file=None, REDIS_URL=bad_url)

    with pytest.raises(ValidationError, match="REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS"):
        WorkerSettings(
            _env_file=None,
            REDIS_URL="redis://127.0.0.1:6379/0",
            REDIS_SOCKET_TIMEOUT_SECONDS=10.0,
            REDIS_RECOVERY_LOCK_TIMEOUT_SECONDS=5.0,
        )


def test_create_broker_builds_redis_stream_broker() -> None:
    settings = WorkerSettings(
        _env_file=None,
        REDIS_URL="redis://127.0.0.1:6379/0",
        REDIS_QUEUE_NAME="ada:unit:stream",
        REDIS_CONSUMER_GROUP="ada_unit_group",
        REDIS_RESULT_BACKEND_ENABLED=True,
        REDIS_RESULT_EX_TIME_SECONDS=45,
    )
    broker = create_broker(settings)
    assert isinstance(broker, ReliableRedisStreamBroker)
    assert isinstance(broker, RedisStreamBroker)
    assert broker.consumer_id == "0"
    assert broker.idle_timeout == 300_000
    assert broker.unacknowledged_lock_timeout == 30.0
    assert broker.unacknowledged_batch_size == 100
    assert broker.recovery_interval_seconds == 2.0
    assert broker.queue_name == "ada:unit:stream"
    assert broker.consumer_group_name == "ada_unit_group"
    assert isinstance(broker.result_backend, RedisAsyncResultBackend)

    no_result_broker = create_broker(
        WorkerSettings(
            _env_file=None,
            REDIS_URL="redis://127.0.0.1:6379/0",
            REDIS_RESULT_BACKEND_ENABLED=False,
        )
    )
    assert isinstance(no_result_broker, RedisStreamBroker)
    assert not isinstance(no_result_broker.result_backend, RedisAsyncResultBackend)


def test_diagnostic_task_behavior_idempotency_and_serialization() -> None:
    assert validate_correlation_id("smoke-001_abc:1.0") == "smoke-001_abc:1.0"
    for bad in ["", "   ", "bad space", "bad/slash", "x" * 65]:
        with pytest.raises(ValueError):
            validate_correlation_id(bad)

    async def scenario() -> None:
        first = await platform_ping("corr-123")
        second = await platform_ping("corr-123")
        assert (
            first
            == second
            == {
                "status": "pong",
                "correlation_id": "corr-123",
                "worker": "taskiq_worker",
            }
        )
        assert json.loads(json.dumps(first)) == first

    asyncio.run(scenario())


def test_worker_is_isolated_from_fastapi_and_api_package() -> None:
    assert "fastapi" not in sys.modules
    assert "autonomous_data_analyst" not in sys.modules
    assert "sqlalchemy" not in sys.modules


def test_transport_probe_validates_canonical_envelope_v1() -> None:
    from uuid import uuid4

    outbox_id = str(uuid4())
    agg_id = str(uuid4())
    valid_envelope = {
        "outbox_event_id": outbox_id,
        "event_type": "diagnostic.transport_probe",
        "schema_version": "1.0",
        "aggregate_type": "diagnostic_probe",
        "aggregate_id": agg_id,
        "created_at": "2027-01-01T14:00:00Z",
        "correlation_id": "req_probe_1",
        "payload": {"probe": True},
    }

    async def scenario() -> None:
        resp = await platform_transport_probe(valid_envelope)
        assert resp == {
            "status": "received",
            "outbox_event_id": outbox_id,
            "event_type": "diagnostic.transport_probe",
            "schema_version": "1.0",
            "worker": "taskiq_worker",
        }
        with pytest.raises(ValidationError):
            await platform_transport_probe({**valid_envelope, "extra_field": 123})
        with pytest.raises(ValidationError):
            await platform_transport_probe({**valid_envelope, "created_at": "2027-01-01T14:00:00"})

    asyncio.run(scenario())
