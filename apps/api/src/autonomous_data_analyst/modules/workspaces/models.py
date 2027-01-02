"""PostgreSQL ORM models for Personal Workspaces and Memberships (FR-086, MOD-29).

Deliberate ownership invariant:
- ``workspaces.owner_user_id`` identifies the sole personal owner and is unique across
  ``workspace_type = 'personal'`` via partial unique index ``uq_workspaces_personal_owner``.
- ``workspace_memberships`` holds the authoritative request-time authorization membership.
- During provisioning both records are created atomically in one transaction, and every
  ``WorkspaceContext`` resolution verifies ``workspace.owner_user_id == membership.user_id``.
- Application-level scoping is enforced here; PostgreSQL RLS (``OD-014``) remains OPEN.
"""

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from autonomous_data_analyst.infrastructure.database.base import Base, CreatedAtUTC, UpdatedAtUTC


class Workspace(Base):
    """Isolated personal workspace entity (Phase 1 MVP supports ``personal`` only)."""

    __tablename__ = "workspaces"
    __table_args__ = (
        CheckConstraint("length(btrim(name)) > 0", name="name_non_empty"),
        CheckConstraint("workspace_type = 'personal'", name="type_personal_only"),
        CheckConstraint("status IN ('active', 'disabled')", name="status_allowlist"),
        UniqueConstraint("id", "owner_user_id", name="uq_workspaces_id_owner"),
        Index(
            "uq_workspaces_personal_owner",
            "owner_user_id",
            unique=True,
            postgresql_where=text("workspace_type = 'personal'"),
        ),
        Index("ix_workspaces_owner_status", "owner_user_id", "status"),
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    workspace_type: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default=text("'personal'")
    )
    owner_user_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default=text("'active'"))
    created_at: Mapped[CreatedAtUTC]
    updated_at: Mapped[UpdatedAtUTC]


class WorkspaceMembership(Base):
    """Explicit database-backed membership tying a user and role to a workspace.

    Composite FK ``fk_workspace_memberships_workspace_owner`` enforces at the
    PostgreSQL level that ``(workspace_id, user_id)`` matches
    ``workspaces(id, owner_user_id)`` in the current personal-workspace model.
    """

    __tablename__ = "workspace_memberships"
    __table_args__ = (
        ForeignKeyConstraint(
            ["workspace_id", "user_id"],
            ["workspaces.id", "workspaces.owner_user_id"],
            name="fk_workspace_memberships_workspace_owner",
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "workspace_id",
            "user_id",
            name="uq_workspace_memberships_workspace_user",
        ),
        CheckConstraint("role = 'owner'", name="role_owner_only"),
        CheckConstraint("status IN ('active', 'inactive')", name="status_allowlist"),
        Index(
            "uq_workspace_memberships_active_owner",
            "workspace_id",
            unique=True,
            postgresql_where=text("role = 'owner' AND status = 'active'"),
        ),
        Index("ix_workspace_memberships_user_status", "user_id", "status"),
    )

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    workspace_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    user_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    role: Mapped[str] = mapped_column(String(32), nullable=False, server_default=text("'owner'"))
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default=text("'active'"))
    created_at: Mapped[CreatedAtUTC]
    updated_at: Mapped[UpdatedAtUTC]


__all__ = ["Workspace", "WorkspaceMembership", "datetime"]
