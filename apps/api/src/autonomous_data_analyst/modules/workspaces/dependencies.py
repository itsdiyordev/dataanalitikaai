"""FastAPI dependencies resolving WorkspaceContext strictly from DB membership (TASK 1.9)."""

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.infrastructure.database.dependencies import get_db_session
from autonomous_data_analyst.modules.audit.errors import AuditWriteError
from autonomous_data_analyst.modules.identity.dependencies import get_current_user
from autonomous_data_analyst.modules.identity.ports import AuthenticatedUser
from autonomous_data_analyst.modules.workspaces.context import (
    WorkspaceContext,
    WorkspaceRole,
    require_workspace_role,
)
from autonomous_data_analyst.modules.workspaces.repository import WorkspaceRepository
from autonomous_data_analyst.modules.workspaces.service import WorkspaceService


def get_workspace_service(request: Request) -> WorkspaceService:
    """Return a WorkspaceService backed by WorkspaceRepository and AuditRecorder."""
    recorder: object = getattr(request.app.state, "audit_service", None)
    if recorder is None or not callable(getattr(recorder, "record_event", None)):
        raise AuditWriteError("Audit service is not configured.")
    return WorkspaceService(WorkspaceRepository(), recorder)  # type: ignore[arg-type]


async def get_current_workspace_context(
    current_user: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    workspace_service: WorkspaceService = Depends(get_workspace_service),  # noqa: B008
) -> WorkspaceContext:
    """Resolve verified ``WorkspaceContext`` for the authenticated user's personal workspace.

    Authentication (``get_current_user``) and authorization (membership resolution)
    remain strictly separated. Never reads JWT workspace claims or ``X-Workspace-ID``.
    """
    context, _ = await workspace_service.resolve_personal_context(
        session,
        user_id=current_user.id,
    )
    return context


def require_workspace_owner(
    context: WorkspaceContext = Depends(get_current_workspace_context),  # noqa: B008
) -> WorkspaceContext:
    """Reusable FastAPI dependency enforcing ``WorkspaceRole.OWNER``."""
    return require_workspace_role(context, WorkspaceRole.OWNER)
