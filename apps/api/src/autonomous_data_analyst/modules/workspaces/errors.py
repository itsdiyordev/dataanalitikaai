"""Stable domain errors for Personal Workspaces & Authorization Context (MOD-29, TASK 1.9)."""


class WorkspaceError(Exception):
    """Base domain error mapped to the standardized API ErrorEnvelope."""

    status_code: int = 403
    code: str = "WORKSPACE_ACCESS_DENIED"
    retryable: bool = False
    default_message: str = "Workspace access is not permitted."

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or self.default_message)
        self.message = message or self.default_message


class WorkspaceAccessDeniedError(WorkspaceError):
    """Returned when a user has no valid active personal workspace or membership.

    Deliberately generic so unauthorized callers cannot probe workspace existence.
    """

    status_code = 403
    code = "WORKSPACE_ACCESS_DENIED"
    retryable = False
    default_message = "Workspace access is not permitted."


class WorkspacePermissionDeniedError(WorkspaceError):
    """Returned when an active member lacks the required role for an operation."""

    status_code = 403
    code = "WORKSPACE_PERMISSION_DENIED"
    retryable = False
    default_message = "Insufficient workspace permissions."


class WorkspaceProvisioningError(WorkspaceError):
    """Raised when atomic personal-workspace provisioning fails during registration."""

    status_code = 500
    code = "WORKSPACE_PROVISIONING_FAILED"
    retryable = True
    default_message = "Workspace provisioning failed."
