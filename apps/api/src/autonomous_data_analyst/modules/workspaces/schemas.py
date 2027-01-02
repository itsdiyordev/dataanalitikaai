"""Strict Pydantic v2 response schemas for Workspace API (TASK 1.9)."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel


class WorkspaceMeta(BaseModel):
    """Standard metadata envelope matching docs/22_API_AND_INTERNAL_CONTRACTS.md."""

    trace_id: str | None
    api_version: str = "v1"


class WorkspaceResponse(BaseModel):
    """Safe public metadata for the authenticated user's active personal workspace."""

    id: UUID
    name: str
    workspace_type: str
    status: str
    role: str
    membership_id: UUID
    created_at: datetime


class WorkspaceEnvelope(BaseModel):
    """Envelope wrapping ``GET /api/v1/workspaces/current``."""

    data: WorkspaceResponse
    meta: WorkspaceMeta
