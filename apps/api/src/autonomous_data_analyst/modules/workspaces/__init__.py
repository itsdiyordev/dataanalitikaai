"""Personal Workspace, Membership & Authorization Context module (FR-086, MOD-29).

Keep package root side-effect-free with respect to identity, database, and FastAPI
dependencies so importing ``modules.workspaces.models`` from ``model_registry``
never triggers circular imports. Import routers and dependencies from their
respective submodules.
"""

from autonomous_data_analyst.modules.workspaces.context import (
    WorkspaceContext,
    WorkspaceRole,
    require_workspace_role,
)

__all__ = [
    "WorkspaceContext",
    "WorkspaceRole",
    "require_workspace_role",
]
