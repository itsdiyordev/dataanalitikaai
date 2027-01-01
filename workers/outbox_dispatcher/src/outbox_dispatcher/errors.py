"""Safe domain-level exceptions for the Outbox Dispatcher claim/lease engine."""


class DispatcherError(Exception):
    """Base exception without raw SQL, credentials, or event payload leakage."""

    error_code: str = "OUTBOX_DISPATCHER_ERROR"

    def __init__(self, message: str | None = None, *, error_code: str | None = None) -> None:
        if error_code is not None:
            self.error_code = error_code
        super().__init__(message or "Outbox dispatcher operation failed.")


class LostLeaseError(DispatcherError):
    """Raised when a stale lease token attempts to mutate an event owned elsewhere."""

    error_code = "OUTBOX_LEASE_LOST"

    def __init__(
        self,
        message: str = "Outbox event lease is no longer held by the supplied token.",
    ) -> None:
        super().__init__(message)


class InvalidErrorCodeError(DispatcherError):
    """Raised when a retry update supplies an unsanitized/unknown error code."""

    error_code = "OUTBOX_INVALID_ERROR_CODE"

    def __init__(self, message: str = "Supplied outbox error code is not in allowlist.") -> None:
        super().__init__(message)


class DispatcherPersistenceError(DispatcherError):
    """Raised on database errors without exposing SQL text or secrets."""

    error_code = "OUTBOX_DISPATCHER_DB_ERROR"

    def __init__(self, message: str = "Outbox dispatcher database operation failed.") -> None:
        super().__init__(message)


class UnsupportedEventTypeError(DispatcherError):
    """Raised when an outbox event type/version has no allowlisted route."""

    error_code = "UNSUPPORTED_EVENT_TYPE"

    def __init__(
        self,
        message: str = "Outbox event type or schema version is not supported.",
    ) -> None:
        super().__init__(message)
