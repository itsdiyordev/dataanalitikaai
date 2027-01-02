"""Unit tests for WorkspaceContext, WorkspaceRole, and default naming (TASK 1.9)."""

from uuid import uuid4

import pytest

from autonomous_data_analyst.modules.workspaces.context import (
    WorkspaceContext,
    WorkspaceRole,
    require_workspace_role,
)
from autonomous_data_analyst.modules.workspaces.errors import WorkspacePermissionDeniedError
from autonomous_data_analyst.modules.workspaces.service import default_personal_workspace_name


def test_workspace_role_and_context_enforcement() -> None:
    ctx = WorkspaceContext(
        user_id=uuid4(),
        workspace_id=uuid4(),
        membership_id=uuid4(),
        role=WorkspaceRole.OWNER,
        workspace_type="personal",
        workspace_name="Personal Workspace",
    )
    assert require_workspace_role(ctx, WorkspaceRole.OWNER) is ctx
    assert ctx.role.value == "owner"

    with pytest.raises(ValueError):
        WorkspaceRole("admin")
    with pytest.raises(ValueError):
        WorkspaceRole("viewer")


def test_require_workspace_role_fails_closed_on_mismatch() -> None:
    ctx = WorkspaceContext(
        user_id=uuid4(),
        workspace_id=uuid4(),
        membership_id=uuid4(),
        role="member",  # type: ignore[arg-type]
        workspace_type="personal",
        workspace_name="Personal Workspace",
    )
    with pytest.raises(WorkspacePermissionDeniedError):
        require_workspace_role(ctx, WorkspaceRole.OWNER)


def test_default_personal_workspace_name_localized() -> None:
    assert default_personal_workspace_name("en") == "Personal Workspace"
    assert default_personal_workspace_name("ru") == "Персональное пространство"
    assert default_personal_workspace_name("fr") == "Personal Workspace"
