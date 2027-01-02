"""Workspace provisioning and fail-closed WorkspaceContext resolution (FR-086, MOD-29)."""

import logging
from datetime import datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from autonomous_data_analyst.modules.audit.ports import AuditRecorder
from autonomous_data_analyst.modules.audit.schemas import (
    AuditAction,
    AuditEventInput,
    AuditStatus,
)
from autonomous_data_analyst.modules.workspaces.context import WorkspaceContext, WorkspaceRole
from autonomous_data_analyst.modules.workspaces.errors import WorkspaceAccessDeniedError
from autonomous_data_analyst.modules.workspaces.models import Workspace
from autonomous_data_analyst.modules.workspaces.repository import WorkspaceRepository

logger = logging.getLogger("autonomous_data_analyst.workspaces")

_DEFAULT_WORKSPACE_NAMES: dict[str, str] = {
    "en": "Personal Workspace",
    "ru": "Персональное пространство",
}


def default_personal_workspace_name(locale: str) -> str:
    """Return localized default display name for a newly provisioned personal workspace."""
    return _DEFAULT_WORKSPACE_NAMES.get(locale, _DEFAULT_WORKSPACE_NAMES["en"])


class WorkspaceProvisioningService:
    """Implements ``PersonalWorkspaceProvisioner`` inside registration's transaction.

    NEVER commits or rolls back the caller-owned ``AsyncSession``.
    """

    def __init__(self, repository: WorkspaceRepository) -> None:
        self._repository = repository

    async def provision_personal_workspace(
        self,
        session: AsyncSession,
        *,
        user_id: UUID,
        locale: str,
        now: datetime,
    ) -> None:
        """Create one active personal workspace and its matching active ``owner`` membership."""
        name = default_personal_workspace_name(locale)
        workspace = await self._repository.create_personal_workspace(
            session,
            owner_user_id=user_id,
            name=name,
            now=now,
        )
        membership = await self._repository.create_membership(
            session,
            workspace_id=workspace.id,
            user_id=user_id,
            role=WorkspaceRole.OWNER.value,
            now=now,
        )
        logger.info(
            "Staged personal workspace provisioning",
            extra={
                "event": "workspace_personal_staged",
                "user_id": str(user_id),
                "workspace_id": str(workspace.id),
                "membership_id": str(membership.id),
                "role": WorkspaceRole.OWNER.value,
            },
        )


class WorkspaceService:
    """Resolves verified, fail-closed ``WorkspaceContext`` strictly from PostgreSQL."""

    def __init__(
        self,
        repository: WorkspaceRepository,
        audit_recorder: AuditRecorder,
    ) -> None:
        self._repository = repository
        self._audit = audit_recorder

    async def _record_access_denied(
        self,
        session: AsyncSession,
        *,
        user_id: UUID,
        workspace_id: UUID | None,
        resource_id: str | None,
        reason: str,
    ) -> None:
        """Persist a blocked workspace-access audit record before raising 403."""
        await self._audit.record_event(
            session,
            AuditEventInput(
                action_type=AuditAction.WORKSPACE_ACCESS_DENIED.value,
                resource_type="workspace",
                resource_id=resource_id,
                status=AuditStatus.BLOCKED,
                actor_user_id=user_id,
                workspace_id=workspace_id,
                metadata={"reason": reason},
            ),
        )
        await session.commit()

    async def resolve_personal_context(
        self,
        session: AsyncSession,
        *,
        user_id: UUID,
    ) -> tuple[WorkspaceContext, Workspace]:
        """Resolve the single active personal workspace and owner membership for ``user_id``.

        Never auto-creates missing workspaces during normal request authorization.
        Fails closed with generic ``WorkspaceAccessDeniedError`` on any invariant violation.
        """
        workspaces = await self._repository.list_personal_workspaces_for_owner(session, user_id)
        if len(workspaces) == 0:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=None,
                resource_id=None,
                reason="workspace_missing",
            )
            logger.warning(
                "Personal workspace missing for authenticated user",
                extra={"event": "workspace_context_missing", "user_id": str(user_id)},
            )
            raise WorkspaceAccessDeniedError()
        if len(workspaces) > 1:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=None,
                resource_id=None,
                reason="workspace_ambiguous",
            )
            logger.error(
                "Ambiguous personal workspace state detected",
                extra={
                    "event": "workspace_context_ambiguous",
                    "user_id": str(user_id),
                    "count": len(workspaces),
                },
            )
            raise WorkspaceAccessDeniedError()

        workspace = workspaces[0]
        if workspace.status != "active" or workspace.owner_user_id != user_id:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=workspace.id,
                resource_id=str(workspace.id),
                reason="workspace_inactive_or_mismatch",
            )
            logger.warning(
                "Personal workspace inactive or ownership mismatch",
                extra={
                    "event": "workspace_context_invalid",
                    "user_id": str(user_id),
                    "workspace_id": str(workspace.id),
                },
            )
            raise WorkspaceAccessDeniedError()

        membership = await self._repository.get_membership(
            session,
            workspace_id=workspace.id,
            user_id=user_id,
        )
        if membership is None or membership.status != "active":
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=workspace.id,
                resource_id=str(workspace.id),
                reason="membership_missing_or_inactive",
            )
            logger.warning(
                "Active workspace membership missing",
                extra={
                    "event": "workspace_membership_missing_or_inactive",
                    "user_id": str(user_id),
                    "workspace_id": str(workspace.id),
                },
            )
            raise WorkspaceAccessDeniedError()

        try:
            role = WorkspaceRole(membership.role)
        except ValueError:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=workspace.id,
                resource_id=str(workspace.id),
                reason="role_invalid",
            )
            logger.error(
                "Unsupported workspace membership role encountered",
                extra={
                    "event": "workspace_role_invalid",
                    "user_id": str(user_id),
                    "workspace_id": str(workspace.id),
                },
            )
            raise WorkspaceAccessDeniedError() from None

        if role is not WorkspaceRole.OWNER:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=workspace.id,
                resource_id=str(workspace.id),
                reason="role_mismatch",
            )
            logger.warning(
                "Personal workspace membership role mismatch",
                extra={
                    "event": "workspace_role_mismatch",
                    "user_id": str(user_id),
                    "workspace_id": str(workspace.id),
                },
            )
            raise WorkspaceAccessDeniedError()

        context = WorkspaceContext(
            user_id=user_id,
            workspace_id=workspace.id,
            membership_id=membership.id,
            role=role,
            workspace_type=workspace.workspace_type,
            workspace_name=workspace.name,
        )
        return context, workspace

    async def authorize_workspace_access(
        self,
        session: AsyncSession,
        *,
        user_id: UUID,
        workspace_id: UUID,
    ) -> WorkspaceContext:
        """Reusable membership-backed guard for future workspace-scoped endpoints.

        Returns a verified ``WorkspaceContext`` ONLY if ``user_id`` holds an active
        membership in an active ``workspace_id`` (never authorizes by UUID alone).
        """
        pair = await self._repository.get_workspace_for_member(
            session,
            workspace_id=workspace_id,
            user_id=user_id,
        )
        if pair is None:
            # Record in global scope (workspace_id=None) so callers cannot create
            # unbounded per-UUID chain scopes by probing random workspace IDs.
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=None,
                resource_id=str(workspace_id),
                reason="access_denied",
            )
            logger.warning(
                "Unauthorized workspace access attempt blocked",
                extra={"event": "workspace_access_denied", "user_id": str(user_id)},
            )
            raise WorkspaceAccessDeniedError()
        workspace, membership = pair
        if workspace.workspace_type == "personal" and workspace.owner_user_id != user_id:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=workspace.id,
                resource_id=str(workspace.id),
                reason="ownership_mismatch",
            )
            logger.warning(
                "Personal workspace ownership mismatch blocked",
                extra={
                    "event": "workspace_ownership_mismatch",
                    "user_id": str(user_id),
                    "workspace_id": str(workspace.id),
                },
            )
            raise WorkspaceAccessDeniedError()
        try:
            role = WorkspaceRole(membership.role)
        except ValueError:
            await self._record_access_denied(
                session,
                user_id=user_id,
                workspace_id=workspace.id,
                resource_id=str(workspace.id),
                reason="role_invalid",
            )
            raise WorkspaceAccessDeniedError() from None

        return WorkspaceContext(
            user_id=user_id,
            workspace_id=workspace.id,
            membership_id=membership.id,
            role=role,
            workspace_type=workspace.workspace_type,
            workspace_name=workspace.name,
        )
