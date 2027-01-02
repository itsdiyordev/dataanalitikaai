"""Async PostgreSQL repository for Personal Workspaces and Memberships (MOD-29).

Transaction rule: repository methods NEVER commit or roll back caller-owned sessions.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.modules.workspaces.models import Workspace, WorkspaceMembership


class WorkspaceRepository:
    """Data-access layer scoped strictly by ``user_id`` and ``workspace_id``."""

    async def create_personal_workspace(
        self,
        session: AsyncSession,
        *,
        owner_user_id: UUID,
        name: str,
        now: datetime,
    ) -> Workspace:
        workspace = Workspace(
            name=name,
            workspace_type="personal",
            owner_user_id=owner_user_id,
            status="active",
            created_at=now,
            updated_at=now,
        )
        session.add(workspace)
        await session.flush()
        return workspace

    async def create_membership(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
        role: str,
        now: datetime,
    ) -> WorkspaceMembership:
        membership = WorkspaceMembership(
            workspace_id=workspace_id,
            user_id=user_id,
            role=role,
            status="active",
            created_at=now,
            updated_at=now,
        )
        session.add(membership)
        await session.flush()
        return membership

    async def list_personal_workspaces_for_owner(
        self,
        session: AsyncSession,
        owner_user_id: UUID,
    ) -> list[Workspace]:
        """Return all personal workspaces owned by ``owner_user_id`` (expect 1)."""
        result = await session.execute(
            select(Workspace).where(
                Workspace.owner_user_id == owner_user_id,
                Workspace.workspace_type == "personal",
            )
        )
        return list(result.scalars().all())

    async def get_membership(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
    ) -> WorkspaceMembership | None:
        result = await session.execute(
            select(WorkspaceMembership).where(
                WorkspaceMembership.workspace_id == workspace_id,
                WorkspaceMembership.user_id == user_id,
            )
        )
        return result.scalar_one_or_none()

    async def get_workspace_for_member(
        self,
        session: AsyncSession,
        *,
        workspace_id: UUID,
        user_id: UUID,
    ) -> tuple[Workspace, WorkspaceMembership] | None:
        """Fetch a workspace ONLY when backed by an active membership for ``user_id``."""
        result = await session.execute(
            select(Workspace, WorkspaceMembership)
            .join(WorkspaceMembership, WorkspaceMembership.workspace_id == Workspace.id)
            .where(
                Workspace.id == workspace_id,
                WorkspaceMembership.user_id == user_id,
                WorkspaceMembership.status == "active",
                Workspace.status == "active",
            )
        )
        row = result.one_or_none()
        if row is None:
            return None
        return row[0], row[1]
