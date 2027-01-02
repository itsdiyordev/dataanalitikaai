"""Explicit static allowlist routing Outbox event types to Taskiq task names.

SECURITY: Never pass raw ``outbox_events.event_type`` strings directly as
Taskiq task names and never perform dynamic Python imports from event data.
"""

from outbox_dispatcher.errors import UnsupportedEventTypeError

# Map of (event_type, schema_version) -> registered Taskiq task name.
# Future business-event tasks will explicitly extend this allowlist.
EVENT_TYPE_ROUTES: dict[tuple[str, str], str] = {
    ("diagnostic.transport_probe", "1.0"): "platform.transport_probe",
    ("dataset.ingestion.requested", "1.0"): "datasets.ingest_version",
}

# Tasks requiring explicit manual acknowledgement inside the worker so transient
# 503/replay-protection outages leave entries in the Redis Stream PEL.
MANUAL_ACK_TASKS: frozenset[str] = frozenset({"datasets.ingest_version"})


def resolve_task_name(event_type: str, schema_version: str) -> str:
    """Return the allowlisted Taskiq task name for ``(event_type, schema_version)``."""
    task_name = EVENT_TYPE_ROUTES.get((event_type, schema_version))
    if task_name is None:
        raise UnsupportedEventTypeError()
    return task_name
