"""Domain errors for the Base Audit Trail Foundation (FR-083, SEC-019)."""


class AuditError(Exception):
    """Base error for audit subsystem failures."""

    status_code: int = 500
    code: str = "AUDIT_ERROR"
    message: str = "Audit operation failed."
    retryable: bool = False

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or self.message)
        if message is not None:
            self.message = message


class AuditValidationError(AuditError):
    """Raised when an audit event violates schema or privacy constraints."""

    status_code = 500
    code = "AUDIT_VALIDATION_FAILED"
    message = "Audit event payload failed validation."
    retryable = False


class AuditWriteError(AuditError):
    """Raised when persisting a required audit event fails.

    Never embeds database messages, SQL statements, or caller secrets.
    """

    status_code = 500
    code = "AUDIT_WRITE_FAILED"
    message = "Unable to record required audit event."
    retryable = True
