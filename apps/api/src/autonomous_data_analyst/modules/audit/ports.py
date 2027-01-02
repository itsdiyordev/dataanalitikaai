"""Narrow port decoupling domain modules from concrete audit repositories."""

from datetime import datetime
from typing import Any, Protocol

from autonomous_data_analyst.modules.audit.schemas import AuditEventInput


class AuditRecorder(Protocol):
    """Transaction-participating audit event writer.

    Implementations MUST participate in the caller-owned AsyncSession and MUST
    NOT commit or roll back the session independently.
    """

    async def record_event(
        self,
        session: Any,
        event: AuditEventInput,
        *,
        now: datetime | None = None,
    ) -> Any:
        """Append one hash-chained audit event using ``session``."""
        ...
