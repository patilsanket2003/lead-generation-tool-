"""Pydantic schemas for LLM outputs, webhooks, and API payloads."""

from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator


class ScoreBreakdown(BaseModel):
    """Exact 0-100 point scoring rubric breakdown."""

    explicit_external_requirement: int = Field(default=0, ge=0, le=35)
    service_catalogue_match: int = Field(default=0, ge=0, le=20)
    decision_maker_intent: int = Field(default=0, ge=0, le=15)
    urgency_and_specificity: int = Field(default=0, ge=0, le=10)
    post_freshness: int = Field(default=0, ge=0, le=10)
    contact_or_response: int = Field(default=0, ge=0, le=10)

    def total(self) -> int:
        return (
            self.explicit_external_requirement
            + self.service_catalogue_match
            + self.decision_maker_intent
            + self.urgency_and_specificity
            + self.post_freshness
            + self.contact_or_response
        )


class AnalysisResult(BaseModel):
    """Structured output returned by config/prompts/analyse_post.md (0-100 B2B buyer intelligence)."""

    buyer_intent: Literal[
        "BUYER",
        "SELLER",
        "JOB_SEEKER",
        "INTERNAL_HIRING",
        "EDUCATIONAL_OR_NOISE",
        "UNCERTAIN",
    ] = "UNCERTAIN"
    is_external_buyer: bool = False
    is_vendor_requirement: bool = False
    service_category: Literal[
        "recruitment_staffing",
        "vendor_empanelment",
        "rpo_workforce",
        "payroll_eor_peo",
        "compliance_bgv",
        "hr_consulting_ops",
        "training_development",
        "ambiguous",
        "noise",
    ] = "noise"
    required_service: Optional[str] = None
    requirement_description: Optional[str] = None
    author_designation: Optional[str] = None
    company_name: Optional[str] = None
    company_industry: Optional[str] = None
    company_location: Optional[str] = None
    requirement_location: Optional[str] = None
    hiring_volume: Optional[str] = None
    urgency: Literal["immediate", "active", "exploratory", "not_specified"] = "not_specified"
    role: Optional[str] = None
    seniority: Optional[Literal["junior", "mid", "senior", "lead"]] = None
    skills: list[str] = Field(default_factory=list)
    industry: Optional[str] = None
    evidence_quote: Optional[str] = None
    contact_info: Optional[str] = None
    lead_score: int = Field(default=0, ge=0, le=100)
    priority: Literal["HOT", "WARM", "REVIEW", "REJECT"] = "REJECT"
    reason: str = ""
    score_breakdown: ScoreBreakdown = Field(default_factory=ScoreBreakdown)
    matched_keywords: list[str] = Field(default_factory=list)
    extracted_emails: list[str] = Field(default_factory=list)

    @field_validator("buyer_intent", mode="before")
    @classmethod
    def _normalize_buyer_intent(cls, value: Any) -> str:
        clean = str(value or "").strip().upper()
        allowed = {
            "BUYER",
            "SELLER",
            "JOB_SEEKER",
            "INTERNAL_HIRING",
            "EDUCATIONAL_OR_NOISE",
            "UNCERTAIN",
        }
        return clean if clean in allowed else "UNCERTAIN"

    @field_validator("service_category", mode="before")
    @classmethod
    def _normalize_service_category(cls, value: Any) -> str:
        clean = str(value or "").strip().lower()
        aliases = {
            "staffing_vendor": "recruitment_staffing",
            "corporate_training": "training_development",
            "hr_consulting_payroll": "payroll_eor_peo",
            "direct_urgent_hiring": "ambiguous",
        }
        clean = aliases.get(clean, clean)
        allowed = {
            "recruitment_staffing",
            "vendor_empanelment",
            "rpo_workforce",
            "payroll_eor_peo",
            "compliance_bgv",
            "hr_consulting_ops",
            "training_development",
            "ambiguous",
            "noise",
        }
        return clean if clean in allowed else "noise"

    @field_validator("urgency", mode="before")
    @classmethod
    def _normalize_urgency(cls, value: Any) -> str:
        clean = str(value or "").strip().lower()
        if clean in {"immediate", "active", "exploratory", "not_specified"}:
            return clean
        return "not_specified"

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
    """Request model for toggling scraping, outreach, posting, and image gates."""

    enable_linkedin_scraping: Optional[bool] = None
    enable_linkedin_actions: Optional[bool] = None
    enable_linkedin_connect: Optional[bool] = None
    enable_linkedin_posting: Optional[bool] = None
    enable_post_images: Optional[bool] = None
    enable_image_provider: Optional[bool] = None


class LinkedInConnectRequest(BaseModel):
    """Request model for saving LinkedIn session cookies (li_at or full JSON)."""

    identity_name: Optional[str] = None
    li_at: Optional[str] = None
    cookies_json: Optional[str] = None
    is_scraper: bool = False


class LinkedInPasswordLoginRequest(BaseModel):
    """Request model for signing into LinkedIn with email and password (never persisted)."""

    identity_name: Optional[str] = None
    email: str = Field(..., min_length=3)
    password: str = Field(..., min_length=1)
    is_scraper: bool = False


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


class PostPlanRequest(BaseModel):
    """Brief submitted via Post Studio prompt box or Telegram command."""

    prompt: str = Field(..., min_length=5, max_length=3000)
    pillar: Literal["job_opening", "client_win", "hiring_insight", "custom"] = "job_opening"
    goal: Literal["comments", "reposts", "likes", "saves"] = "comments"
    target_chars: int = Field(default=950, ge=250, le=2800)
    source_channel: Literal["web", "telegram", "whatsapp"] = "web"
    with_image: Optional[bool] = None


class ChatGPTCookiesConnectRequest(BaseModel):
    """Request model for importing dedicated ChatGPT browser session cookies."""

    cookies_json: str = Field(..., min_length=2)


class ChatGPTPasswordLoginRequest(BaseModel):
    """Request model for signing into ChatGPT with email and password (never persisted)."""

    email: str = Field(..., min_length=3)
    password: str = Field(..., min_length=1)


class ChatGPTVerifyCodeRequest(BaseModel):
    """Request model for submitting an OpenAI email verification code."""

    code: str = Field(..., min_length=3, max_length=20)


class ImageProviderSwitchRequest(BaseModel):
    """Request model for switching active image provider or enabling/disabling it."""

    provider_name: Optional[Literal["chatgpt_browser", "gemini", "procedural"]] = None
    enabled: Optional[bool] = None


class PostDraftUpdateRequest(BaseModel):
    """Update draft text or chosen hook before approval."""

    draft_text: str = Field(..., min_length=10, max_length=3000)
    chosen_hook: Optional[str] = None
    chosen_formula: Optional[str] = None


class PostApproveRequest(BaseModel):
    """Human approval confirmation before publishing to LinkedIn."""

    approved_text: Optional[str] = None
    publish_now: bool = True


class VoiceMemorySaveRequest(BaseModel):
    """Save Voice Profile or Story Bank markdown inside Harness Memory."""

    voice_profile: Optional[str] = None
    story_bank: Optional[str] = None


class RubricRuleDecisionRequest(BaseModel):
    """Approve or reject a proposed Harness Memory rubric rule (e.g. P-001)."""

    proposal_id: str = Field(..., min_length=2, max_length=20)
    approve: bool = True


class WhatsAppIncomingPayload(BaseModel):
    """Incoming command payload forwarded from internal Baileys WhatsApp container."""

    sender_phone: str = ""
    remote_jid: str = ""
    text: str = ""
    from_me: bool = False


class WhatsAppPairingRequest(BaseModel):
    """Request an 8-digit WhatsApp pairing code for linking."""

    phone: str = Field(..., min_length=8, max_length=20)


class WhatsAppWhitelistRequest(BaseModel):
    """Comma-separated allowed admin phone numbers for WhatsApp Bot commands."""

    phones: str = ""


class WhatsAppTestSendRequest(BaseModel):
    """Send a quick test message from the WhatsApp Bot."""

    phone: str = Field(..., min_length=8, max_length=20)
    message: str = Field(..., min_length=1, max_length=2000)


class FreeLabRunRequest(BaseModel):
    """Run an isolated StealthBrowser test scrape in the Free Lab tab (zero Apify/DB usage)."""

    action: Literal["posts", "people", "profile"]
    query: str = ""
    sort_by: Literal["date_posted", "relevance"] = "date_posted"
    max_results: int = Field(default=5, ge=1, le=15)
    expand_more: bool = True
    profile_url: str = ""


class FreeLabScoreRequest(BaseModel):
    """Run Zodiac HR & Training rubric scoring + free email waterfall on a post snippet."""

    post_text: str = Field(..., min_length=10)
    author_name: str = ""
    author_headline: str = ""
    post_age: str = ""
    company: str = ""
    external_links: list[str] = Field(default_factory=list)


class ScraperConfigUpdateRequest(BaseModel):
    """Update Scraper Guardrail / OCI settings stored in Redis."""

    provider: Optional[Literal["apify", "stealth", "hybrid"]] = None
    scraper_identities: Optional[str] = None
    strict_isolation: Optional[bool] = None
    require_proxy: Optional[bool] = None
    scraper_proxy_url: Optional[str] = None
    active_start_hour_ist: Optional[int] = Field(default=None, ge=0, le=23)
    active_end_hour_ist: Optional[int] = Field(default=None, ge=1, le=24)
    max_searches_per_hour: Optional[int] = Field(default=None, ge=1, le=20)
    max_searches_per_day: Optional[int] = Field(default=None, ge=1, le=50)
    max_profiles_per_day: Optional[int] = Field(default=None, ge=1, le=60)
    min_cooldown_sec: Optional[int] = Field(default=None, ge=30, le=1800)


class LeadFollowUpUpdateRequest(BaseModel):
    """Update follow-up status and optional notes on a discovered lead."""

    follow_up_status: Literal["new", "reviewing", "approved", "contacted", "replied", "closed", "rejected"]
    follow_up_notes: Optional[str] = None


class HRCatalogueUpdateRequest(BaseModel):
    """Update configurable HR services catalogue or keyword/negative filters."""

    services_catalogue: Optional[list[str]] = None
    keyword_intelligence: Optional[dict[str, list[str]]] = None
    negative_filters: Optional[dict[str, list[str]]] = None


class UserCreateRequest(BaseModel):
    """Create a Team Lead (TL) or Admin user account."""

    email: str = Field(..., min_length=3, max_length=200)
    full_name: str = Field(..., min_length=1, max_length=120)
    password: str = Field(..., min_length=4, max_length=200)
    role: Literal["admin", "tl"] = "tl"


class UserUpdateRequest(BaseModel):
    """Update TL display name, password reset, or active status."""

    full_name: Optional[str] = None
    password: Optional[str] = None
    is_active: Optional[bool] = None


class MailConfigUpdateRequest(BaseModel):
    """Configure dedicated IMAP inbox polling and auto-publish policy for JD emails."""

    enabled: Optional[bool] = None
    imap_host: Optional[str] = None
    imap_port: Optional[int] = Field(default=None, ge=1, le=65535)
    imap_user: Optional[str] = None
    imap_password: Optional[str] = None
    imap_folder: Optional[str] = None
    use_ssl: Optional[bool] = None
    auto_publish: Optional[bool] = None
    auto_image: Optional[bool] = None
    allow_text_fallback: Optional[bool] = None
    poll_interval_sec: Optional[int] = Field(default=None, ge=30, le=3600)


class MailIngestTestRequest(BaseModel):
    """Submit a sample JD or non-JD email payload through the real ingestion & dedupe pipeline."""

    sender_name: str = ""
    sender_email: str = Field(..., min_length=3, max_length=200)
    subject: str = Field(..., min_length=1, max_length=300)
    body: str = Field(..., min_length=10, max_length=20000)
    message_id: Optional[str] = None



