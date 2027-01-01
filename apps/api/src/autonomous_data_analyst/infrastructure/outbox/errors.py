"""Safe domain-level exceptions for the Transactional Outbox infrastructure."""


class OutboxError(Exception):
    """Base exception for outbox validation and persistence failures.

    Error messages MUST NOT leak raw SQL statements, credentials, or event payloads.
    """

    error_code: str = "OUTBOX_ERROR"

    def __init__(self, message: str | None = None, *, error_code: str | None = None) -> None:
        if error_code is not None:
            self.error_code = error_code
        super().__init__(message or "Outbox operation failed.")


class DuplicateOutboxEventError(OutboxError):
    """Raised when an event with an existing idempotency key is rejected."""

    error_code = "OUTBOX_DUPLICATE_EVENT"

    def __init__(
        self,
        message: str = "An outbox event with the supplied idempotency key already exists.",
    ) -> None:
        super().__init__(message)


class OutboxPersistenceError(OutboxError):
    """Raised when persisting an outbox event fails safely without exposing SQL details."""

    error_code = "OUTBOX_PERSISTENCE_FAILED"

    def __init__(self, message: str = "Failed to persist outbox event.") -> None:
        super().__init__(message)


class OutboxEventImmutableError(OutboxError):
    """Raised when code attempts to mutate immutable identity/content fields of an event."""

    error_code = "OUTBOX_EVENT_IMMUTABLE"

    def __init__(
        self,
        message: str = "Immutable outbox event identity or payload fields cannot be modified.",
    ) -> None:
        super().__init__(message)
