"""Typed WorkspaceContext and minimal owner-role enforcement helpers (TASK 1.9)."""

from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from autonomous_data_analyst.modules.workspaces.errors import WorkspacePermissionDeniedError


class WorkspaceRole(StrEnum):
    """Implemented workspace membership roles for TASK 1.9.

    Only ``owner`` is supported in the personal-workspace MVP foundation.
    Future multi-user organization roles (FR-087) belong to Phase 4.
    """

    OWNER = "owner"


@dataclass(frozen=True, slots=True)
class WorkspaceContext:
    """Request-scoped authorization context resolved strictly from PostgreSQL membership.

    Distinct from authentication-only ``AuthenticatedUser``. Never constructed from
    JWT claims, cookies, or caller-supplied headers.
    """

    user_id: UUID
    workspace_id: UUID
    membership_id: UUID
    role: WorkspaceRole
    workspace_type: str
    workspace_name: str


def require_workspace_role(
    context: WorkspaceContext,
    required_role: WorkspaceRole,
) -> WorkspaceContext:
    """Fail closed unless ``context.role`` satisfies ``required_role``.

    Extensible authorization gate for downstream workspace-scoped services.
    """
    if context.role is not required_role:
        raise WorkspacePermissionDeniedError()
    return context
