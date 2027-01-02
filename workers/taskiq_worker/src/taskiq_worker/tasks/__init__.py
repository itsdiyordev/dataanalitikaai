"""Task registration package (diagnostic tasks + dataset ingestion TASK 2.4)."""

from taskiq_worker.tasks.diagnostics import platform_ping, platform_transport_probe
from taskiq_worker.tasks.ingestion import datasets_ingest_version

__all__ = ["datasets_ingest_version", "platform_ping", "platform_transport_probe"]
