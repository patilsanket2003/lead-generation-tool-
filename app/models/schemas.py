"""Pydantic schemas for LLM outputs, webhooks, and API payloads."""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator


class AnalysisResult(BaseModel):
    """Structured output returned by config/prompts/analyse_post.md."""

    is_vendor_requirement: bool
    role: Optional[str] = None
    seniority: Optional[Literal["junior", "mid", "senior", "lead"]] = None
    skills: list[str] = Field(default_factory=list)
    industry: Optional[str] = None
    lead_score: int = Field(..., ge=1, le=10)
    reason: str

    @field_validator("seniority", mode="before")
    @classmethod
    def _normalize_seniority(cls, value: Any) -> Optional[str]:
        if value is None or value == "" or str(value).lower() == "null":
            return None
        normalized = str(value).strip().lower()
        if normalized in {"junior", "mid", "senior", "lead"}:
            return normalized
        return None

    @field_validator("skills", mode="before")
    @classmethod
    def _normalize_skills(cls, value: Any) -> list[str]:
        if value is None:
            return []
        if isinstance(value, list):
            return [str(item).strip() for item in value if str(item).strip()]
        return [str(value).strip()]


class ClientMatch(BaseModel):
    """Structured output returned by config/prompts/match_client.md."""

    client_id: Optional[int] = None
    confidence: float = Field(..., ge=0.0, le=1.0)
    why: str


class ApifyWebhookPayload(BaseModel):
    """Payload received from Apify webhook notifications."""

    eventType: Optional[str] = None
    eventData: dict[str, Any] = Field(default_factory=dict)
    resource: dict[str, Any] = Field(default_factory=dict)
    new_results: Optional[int] = None


class TelegramUpdatePayload(BaseModel):
    """Minimal validated structure for Telegram bot webhook updates."""

    update_id: int
    message: Optional[dict[str, Any]] = None
    callback_query: Optional[dict[str, Any]] = None


class HealthResponse(BaseModel):
    """Response model for GET /health."""

    status: str
    database: str
    redis: str


class TriggerResponse(BaseModel):
    """Response model for manual trigger and webhook endpoints."""

    status: str
    task_id: Optional[str] = None
    detail: Optional[str] = None


class ClientPlacementCreate(BaseModel):
    """Request model for adding a real past client placement."""

    industry: str = Field(..., min_length=1, max_length=200)
    role_placed: str = Field(..., min_length=1, max_length=200)
    client_name: str = Field(..., min_length=1, max_length=200)
    key_skills: list[str] = Field(default_factory=list)
    anonymised: bool = False


class SearchesUpdateRequest(BaseModel):
    """Request model for updating config/searches.yaml."""

    queries: list[str] = Field(default_factory=list)


class GatesUpdateRequest(BaseModel):
    """Request model for toggling scraping and outreach feature gates."""

    enable_linkedin_scraping: Optional[bool] = None
    enable_linkedin_actions: Optional[bool] = None
    enable_linkedin_connect: Optional[bool] = None


class LinkedInConnectRequest(BaseModel):
    """Request model for saving LinkedIn session cookies (li_at or full JSON)."""

    identity_name: Optional[str] = None
    li_at: Optional[str] = None
    cookies_json: Optional[str] = None


class LinkedInPasswordLoginRequest(BaseModel):
    """Request model for signing into LinkedIn with email and password (never persisted)."""

    identity_name: Optional[str] = None
    email: str = Field(..., min_length=3)
    password: str = Field(..., min_length=1)


class LinkedInVerifyCodeRequest(BaseModel):
    """Request model for submitting a LinkedIn 2FA / email verification PIN."""

    code: str = Field(..., min_length=3, max_length=20)


class OutreachExecuteRequest(BaseModel):
    """Optional comment/DM overrides when triggering outreach for a single post."""

    comment_override: Optional[str] = None
    dm_override: Optional[str] = None


class DraftUpdateRequest(BaseModel):
    """Save user-edited comment and/or DM drafts for a post."""

    drafted_comment: Optional[str] = None
    drafted_dm: Optional[str] = None


class LeadFinderRequest(BaseModel):
    """Filter inputs for pipelinelabs/lead-scraper-apollo-zoominfo-lusha-ppe."""

    titles: list[str] = Field(default_factory=list)
    industries: list[str] = Field(default_factory=list)
    countries: list[str] = Field(default_factory=list)
    company_names: list[str] = Field(default_factory=list)
    has_email: bool = True
    total_results: int = Field(default=10, ge=1, le=50)

