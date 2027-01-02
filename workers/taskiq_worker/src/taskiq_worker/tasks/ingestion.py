"""Taskiq task handler for ``datasets.ingest_version`` (manual XACK protocol)."""

from __future__ import annotations

import logging
from typing import Any

from pydantic import ValidationError
from taskiq import Context, TaskiqDepends

from taskiq_worker.broker import broker
from taskiq_worker.ingestion.client import InternalIngestionClient
from taskiq_worker.ingestion.contracts import parse_ingestion_envelope
from taskiq_worker.ingestion.runner import DatasetIngestionRunner
from taskiq_worker.ingestion.temp_store import WorkerTempStore
from taskiq_worker.settings import get_worker_settings

logger = logging.getLogger("taskiq_worker.tasks.ingestion")


def build_ingestion_runner() -> DatasetIngestionRunner:
    """Build runner from validated ``WorkerSettings`` (zero DB/Storage/cap-secret access)."""
    settings = get_worker_settings()
    if not settings.ingestion_enabled:
        raise RuntimeError("Taskiq ingestion is disabled (INGESTION_ENABLED=false).")
    assert settings.ingestion_api_base_url is not None
    assert settings.ingestion_hmac_active_key_id is not None
    assert settings.ingestion_hmac_active_key is not None
    client = InternalIngestionClient(
        base_url=settings.ingestion_api_base_url,
        active_key_id=settings.ingestion_hmac_active_key_id,
        active_key=settings.ingestion_hmac_active_key.get_secret_value(),
        http_timeout_seconds=settings.ingestion_http_timeout_seconds,
    )
    temp_store = WorkerTempStore(
        base_dir=settings.ingestion_temp_dir,
        max_total_bytes=settings.ingestion_max_temp_bytes,
    )
    return DatasetIngestionRunner(
        client=client,
        temp_store=temp_store,
        worker_id=settings.ingestion_worker_id,
        processing_timeout_seconds=settings.ingestion_processing_timeout_seconds,
        heartbeat_interval_seconds=settings.ingestion_heartbeat_interval_seconds,
    )


async def _safe_ack(context: Context | None) -> None:
    if context is None:
        return
    if getattr(context, "ack", None) is None:
        return
    try:
        await context.ack()
    except RuntimeError:
        # Message is non-ackable (e.g. unit invocation without broker).
        return


@broker.task(task_name="datasets.ingest_version")
async def datasets_ingest_version(
    envelope: dict[str, Any],
    context: Context = TaskiqDepends(),  # noqa: B008
) -> dict[str, str | None]:
    """Execute asynchronous CSV/Parquet ingestion with strict manual XACK semantics.

    Returns ONLY a minimal sanitized metadata summary to the Redis Result Backend.
    """
    try:
        parsed = parse_ingestion_envelope(envelope)
    except ValidationError:
        # Poison / malformed message: ACK so it cannot block the consumer group forever.
        logger.warning(
            "Invalid ingestion transport envelope; acknowledging poison message",
            extra={"event": "ingestion_poison_message_acked"},
        )
        await _safe_ack(context)
        return {
            "status": "poison_acked",
            "outbox_event_id": None,
            "dataset_version_id": None,
            "attempt_id": None,
            "error_code": "INVALID_ENVELOPE",
            "worker": "taskiq_worker",
        }

    settings = get_worker_settings()
    if not settings.ingestion_enabled:
        # Leave in PEL if worker received ingestion task while misconfigured/disabled.
        logger.warning(
            "Received datasets.ingest_version while INGESTION_ENABLED=false; leaving in PEL",
            extra={"event": "ingestion_disabled_nack"},
        )
        return {
            "status": "ingestion_disabled",
            "outbox_event_id": str(parsed.outbox_event_id),
            "dataset_version_id": str(parsed.payload.dataset_version_id),
            "attempt_id": None,
            "error_code": "INGESTION_DISABLED",
            "worker": "taskiq_worker",
        }

    runner = build_ingestion_runner()
    outcome = await runner.run(parsed)
    if outcome.should_ack:
        await _safe_ack(context)
    logger.info(
        "Completed datasets.ingest_version invocation",
        extra={
            "event": "ingestion_task_finished",
            "outbox_event_id": outcome.outbox_event_id,
            "dataset_version_id": outcome.dataset_version_id,
            "attempt_id": outcome.attempt_id,
            "outcome": outcome.status,
            "error_code": outcome.error_code,
            "acked": outcome.should_ack,
        },
    )
    return outcome.to_summary()
