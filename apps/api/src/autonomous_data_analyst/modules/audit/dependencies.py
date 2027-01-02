"""FastAPI dependency returning the application-scoped AuditService."""

from fastapi import Request

from autonomous_data_analyst.modules.audit.errors import AuditWriteError
from autonomous_data_analyst.modules.audit.service import AuditService


def get_audit_service(request: Request) -> AuditService:
    """Return the configured AuditService from application state."""
    service: object = getattr(request.app.state, "audit_service", None)
    if not isinstance(service, AuditService):
        raise AuditWriteError("Audit service is not initialized.")
    return service
