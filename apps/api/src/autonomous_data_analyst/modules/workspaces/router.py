"""Minimal Workspace router exposing GET /api/v1/workspaces/current (TASK 1.9)."""

from fastapi import APIRouter, Depends, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.bootstrap.logging import get_trace_id
from autonomous_data_analyst.infrastructure.database.dependencies import get_db_session
from autonomous_data_analyst.modules.identity.dependencies import get_current_user
from autonomous_data_analyst.modules.identity.ports import AuthenticatedUser
from autonomous_data_analyst.modules.workspaces.dependencies import get_workspace_service
from autonomous_data_analyst.modules.workspaces.schemas import (
    WorkspaceEnvelope,
    WorkspaceMeta,
    WorkspaceResponse,
)
from autonomous_data_analyst.modules.workspaces.service import WorkspaceService

router = APIRouter(prefix="/workspaces", tags=["workspaces"])


def _meta(request: Request) -> WorkspaceMeta:
    trace_id = getattr(request.state, "trace_id", None) or get_trace_id()
    return WorkspaceMeta(trace_id=trace_id, api_version="v1")


@router.get(
    "/current",
    response_model=WorkspaceEnvelope,
    status_code=status.HTTP_200_OK,
)
async def get_current_workspace(
    request: Request,
    current_user: AuthenticatedUser = Depends(get_current_user),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
    workspace_service: WorkspaceService = Depends(get_workspace_service),  # noqa: B008
) -> WorkspaceEnvelope:
    """Return the authenticated user's verified personal workspace and role.

    Accepts NO caller-supplied workspace ID and trusts NO JWT workspace claims.
    """
    context, workspace = await workspace_service.resolve_personal_context(
        session,
        user_id=current_user.id,
    )
    return WorkspaceEnvelope(
        data=WorkspaceResponse(
            id=workspace.id,
            name=workspace.name,
            workspace_type=workspace.workspace_type,
            status=workspace.status,
            role=context.role.value,
            membership_id=context.membership_id,
            created_at=workspace.created_at,
        ),
        meta=_meta(request),
    )
