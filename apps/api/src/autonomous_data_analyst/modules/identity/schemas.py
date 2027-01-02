"""Strict Pydantic v2 request and response schemas for Authentication API (TASK 1.8)."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class ApiMeta(BaseModel):
    """Standard metadata envelope matching docs/22_API_AND_INTERNAL_CONTRACTS.md."""

    trace_id: str | None
    api_version: str = "v1"


class RegisterRequest(BaseModel):
    """Registration payload (extra fields forbidden to prevent mass assignment)."""

    model_config = ConfigDict(extra="forbid")

    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=1024)
    locale: str = Field(default="en", pattern="^(en|ru)$")


class LoginRequest(BaseModel):
    """Email/password login payload."""

    model_config = ConfigDict(extra="forbid")

    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=1024)


class PublicUserResponse(BaseModel):
    """Safe public representation of a user account (never includes password hashes)."""

    id: UUID
    email: str
    locale: str
    auth_provider: str
    is_active: bool
    email_verified: bool = False
    created_at: datetime


class AuthTokenResponse(BaseModel):
    """Access token returned in response body; refresh token travels ONLY via HttpOnly cookie."""

    access_token: str
    token_type: str = "Bearer"
    expires_in: int
    user: PublicUserResponse


class LogoutResponse(BaseModel):
    """Idempotent logout acknowledgment."""

    revoked: bool


class RegisterEnvelope(BaseModel):
    data: PublicUserResponse
    meta: ApiMeta


class AuthTokenEnvelope(BaseModel):
    data: AuthTokenResponse
    meta: ApiMeta


class MeEnvelope(BaseModel):
    data: PublicUserResponse
    meta: ApiMeta


class LogoutEnvelope(BaseModel):
    data: LogoutResponse
    meta: ApiMeta
