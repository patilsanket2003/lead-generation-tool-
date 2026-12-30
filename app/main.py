"""FastAPI entrypoint for the BD Agent dashboard UI, management APIs, health checks, and webhooks."""

from __future__ import annotations

import asyncio
import base64
import csv
import hashlib
import hmac
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

import httpx
import redis.asyncio as aioredis
import yaml
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response
from sqlalchemy import text

from app.models import (
    clear_connected_linkedin_profile,
    ensure_post_studio_schema,
    get_active_identity_name,
    get_async_engine,
    get_async_session,
    get_connected_linkedin_profile,
    is_feature_enabled,
    set_active_identity_name,
    set_connected_linkedin_profile,
    set_feature_flag,
    write_audit_log_async,
)
from app.models.schemas import (
    ApifyWebhookPayload,
    ChatGPTCookiesConnectRequest,
    ChatGPTPasswordLoginRequest,
    ChatGPTVerifyCodeRequest,
    ClientPlacementCreate,
    DraftUpdateRequest,
    FreeLabRunRequest,
    FreeLabScoreRequest,
    GatesUpdateRequest,
    HRCatalogueUpdateRequest,
    HealthResponse,
    ImageProviderSwitchRequest,
    LeadFinderRequest,
    LeadFollowUpUpdateRequest,
    LinkedInConnectRequest,
    LinkedInPasswordLoginRequest,
    LinkedInVerifyCodeRequest,
    MailConfigUpdateRequest,
    MailIngestTestRequest,
    OutreachExecuteRequest,
    PostApproveRequest,
    PostDraftUpdateRequest,
    PostPlanRequest,
    RubricRuleDecisionRequest,
    ScraperConfigUpdateRequest,
    SearchesUpdateRequest,
    TelegramUpdatePayload,
    TriggerResponse,
    UserCreateRequest,
    UserUpdateRequest,
    VoiceMemorySaveRequest,
    WhatsAppIncomingPayload,
    WhatsAppPairingRequest,
    WhatsAppTestSendRequest,
    WhatsAppWhitelistRequest,
)
from app.services.data_export import (
    CONTACTS_COLUMNS,
    CONTACTS_PDF_COLUMNS,
    LEADS_COLUMNS,
    LEADS_PDF_COLUMNS,
    export_csv_bytes,
    export_csv_zip_bytes,
    export_json_bytes,
    export_pdf_bytes,
    export_xlsx_bytes,
    fetch_contacts_dataset,
    fetch_leads_dataset,
)
from app.services.image_providers import (
    get_active_image_provider,
    get_image_rate_status,
    is_image_provider_enabled,
    set_active_image_provider,
)
from app.models.users import (
    authenticate_user,
    create_user,
    get_user_by_id,
    list_users,
    seed_default_admin_sync,
    update_user,
)
from app.services.mail_ingest import (
    get_mail_config,
    ingest_single_email_payload,
    poll_jd_mailbox_once,
    save_mail_config,
    test_imap_connection,
)
from app.tasks.mail_watcher import poll_jd_inbox
from app.services.keyword_intelligence import (
    generate_smart_search_queries,
    load_hr_catalogue,
    save_hr_catalogue,
)
from app.services.lead_scoring import enrich_company_email_waterfall, score_post_preview
from app.services.linkedin_login_session import run_interactive_login_ws
from app.services.scraper_guard import (
    add_scraper_identity,
    clear_scraper_lock,
    get_scraper_health_snapshot,
    pick_healthy_scraper_identity,
    save_scraper_config,
)
from app.services.post_studio import (
    approve_and_dispatch_post,
    approve_post_draft,
    decide_rubric_proposal,
    get_image_jobs_summary,
    get_memory_snapshot,
    get_post_draft,
    list_post_drafts,
    plan_and_humanize_post,
    regenerate_draft_image,
    save_voice_and_story,
    select_post_hook,
    update_post_draft,
)
from app.services.stealth_browser import BlockDetected, SESSIONS_COOKIE_DIR, StealthBrowser
from app.services.telegram_bot import handle_telegram_update, telegram_polling_loop
from app.services.telegram_client import send_text_alert
from app.services.whatsapp_bot import (
    get_allowed_whatsapp_phones,
    handle_whatsapp_incoming,
    normalize_wa_phone,
    send_whatsapp_reply,
    set_allowed_whatsapp_phones,
    wa_proxy_get,
    wa_proxy_post,
    whatsapp_webhook_secret,
)
from app.tasks.actor import execute_outreach
from app.tasks.analyser import analyse_post
from app.tasks.enrichment import enrich_prospect, find_b2b_leads
from app.tasks.free_lab import (
    clear_free_lab_state,
    load_free_lab_state,
    run_free_lab_task,
    save_free_lab_state,
)
from app.tasks.publisher import publish_linkedin_post
from app.tasks.watcher import SEARCHES_PATH, load_search_queries, watch_for_posts

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = PROJECT_ROOT / ".env"
CSV_PATH = PROJECT_ROOT / "db" / "seed_clients.csv"
RATE_LIMITS_PATH = PROJECT_ROOT / "config" / "rate_limits.yaml"
LOGO_PATH = Path(__file__).resolve().parent / "static" / "zodiac-logo.webp"


@asynccontextmanager
async def _lifespan(_: FastAPI):
    ensure_post_studio_schema()
    seed_default_admin_sync()
    tg_task = None
    if os.getenv("DISABLE_TELEGRAM_POLLING", "false").strip().lower() != "true":
        tg_task = asyncio.create_task(telegram_polling_loop())
    try:
        yield
    finally:
        tg_task.cancel()
        try:
            await tg_task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="BD Agent API",
    version="0.3.0",
    description="LinkedIn staffing BD orchestration, HR Post Studio, and live Command Center UI.",
    lifespan=_lifespan,
)

_PUBLIC_PATHS = {
    "/health",
    "/live",
    "/login",
    "/api/auth/login",
    "/api/auth/logout",
    "/static/zodiac-logo.webp",
    "/webhook/apify",
    "/webhook/telegram",
    "/webhook/whatsapp",
}
_SESSION_COOKIE_NAME = "bd_session"
_SESSION_TTL_SEC = 7 * 24 * 3600


def _session_signing_key(expected_pw: str) -> bytes:
    secret = os.getenv("SESSION_SECRET", "").strip() or expected_pw
    return hashlib.sha256(f"zodiac-bd-session-v1:{secret}".encode("utf-8")).digest()


def _create_session_token(username: str, expected_pw: str) -> str:
    exp = int(time.time()) + _SESSION_TTL_SEC
    payload = f"{username}|{exp}".encode("utf-8")
    payload_b64 = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    sig = hmac.new(_session_signing_key(expected_pw), payload_b64.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{payload_b64}.{sig}"


def _verify_session_token(token: str, expected_user: str, expected_pw: str) -> bool:
    if not token or "." not in token:
        return False
    payload_b64, sig = token.rsplit(".", 1)
    expected_sig = hmac.new(
        _session_signing_key(expected_pw), payload_b64.encode("ascii"), hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(sig, expected_sig):
        return False
    try:
        padded = payload_b64 + "=" * (-len(payload_b64) % 4)
        decoded = base64.urlsafe_b64decode(padded).decode("utf-8")
        user, exp_str = decoded.rsplit("|", 1)
        return hmac.compare_digest(user, expected_user) and int(exp_str) > int(time.time())
    except Exception:
        return False


def _is_request_authenticated(request: Request) -> bool:
    expected_pw = os.getenv("DASHBOARD_PASSWORD", "").strip()
    if not expected_pw:
        return True
    expected_user = os.getenv("DASHBOARD_USERNAME", "admin").strip() or "admin"

    cookie_token = request.cookies.get(_SESSION_COOKIE_NAME, "").strip()
    if cookie_token and _verify_session_token(cookie_token, expected_user, expected_pw):
        return True

    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Basic "):
        try:
            decoded = base64.b64decode(auth_header[6:].strip()).decode("utf-8")
            user, _, pw = decoded.partition(":")
            if hmac.compare_digest(user, expected_user) and hmac.compare_digest(pw, expected_pw):
                return True
        except Exception:
            pass
    return False


def _rbac_signing_key() -> bytes:
    secret = os.getenv("SESSION_SECRET", "").strip() or os.getenv("DASHBOARD_PASSWORD", "").strip() or "zodiac-bd-rbac-default-secret"
    return hashlib.sha256(f"zodiac-rbac-v2:{secret}".encode("utf-8")).digest()


def _create_user_session_token(user: dict[str, Any]) -> str:
    exp = int(time.time()) + _SESSION_TTL_SEC
    payload = json.dumps(
        {
            "uid": int(user.get("id") or 0),
            "email": str(user.get("email") or ""),
            "role": str(user.get("role") or "admin"),
            "exp": exp,
        },
        separators=(",", ":"),
    ).encode("utf-8")
    payload_b64 = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    sig = hmac.new(_rbac_signing_key(), payload_b64.encode("ascii"), hashlib.sha256).hexdigest()
    return f"u2.{payload_b64}.{sig}"


def _decode_user_session_token(token: str) -> Optional[dict[str, Any]]:
    if not token or not token.startswith("u2."):
        return None
    try:
        _, payload_b64, sig = token.split(".", 2)
        expected_sig = hmac.new(_rbac_signing_key(), payload_b64.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected_sig):
            return None
        padded = payload_b64 + "=" * (-len(payload_b64) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        if int(data.get("exp") or 0) < int(time.time()):
            return None
        return data
    except Exception:
        return None


def _build_default_admin_user() -> dict[str, Any]:
    email = os.getenv("DASHBOARD_USERNAME", "sanketmacs28@gmail.com").strip() or "sanketmacs28@gmail.com"
    return {
        "id": 1,
        "email": email,
        "full_name": os.getenv("DEFAULT_ADMIN_NAME", "Sanket Patil").strip() or "Sanket Patil",
        "role": "admin",
        "linkedin_identity_name": get_active_identity_name(),
        "is_active": True,
    }


async def _resolve_request_user(request: Request) -> Optional[dict[str, Any]]:
    expected_pw = os.getenv("DASHBOARD_PASSWORD", "").strip()
    expected_user = os.getenv("DASHBOARD_USERNAME", "admin").strip() or "admin"

    cookie_val = request.cookies.get(_SESSION_COOKIE_NAME, "")
    decoded = _decode_user_session_token(cookie_val)
    if decoded:
        uid = int(decoded.get("uid") or 0)
        if uid > 0:
            db_user = await get_user_by_id(uid)
            if db_user and db_user.get("is_active"):
                return db_user
            return None
        return _build_default_admin_user()

    if expected_pw and _verify_session_token(cookie_val, expected_user, expected_pw):
        db_admin = await get_user_by_id(1)
        return db_admin if (db_admin and db_admin.get("is_active")) else _build_default_admin_user()

    auth_header = request.headers.get("authorization", "")
    if auth_header.lower().startswith("basic "):
        try:
            raw = base64.b64decode(auth_header.split(" ", 1)[1].strip()).decode("utf-8")
            u, p = raw.split(":", 1)
            db_user = await authenticate_user(u, p)
            if db_user:
                return db_user
            if expected_pw and hmac.compare_digest(u, expected_user) and hmac.compare_digest(p, expected_pw):
                db_admin = await get_user_by_id(1)
                return db_admin if (db_admin and db_admin.get("is_active")) else _build_default_admin_user()
        except Exception:
            pass
    return None


def _current_user(request: Request) -> dict[str, Any]:
    u = getattr(request.state, "user", None)
    if isinstance(u, dict):
        return u
    return _build_default_admin_user()


def _require_admin(request: Request) -> dict[str, Any]:
    user = _current_user(request)
    if str(user.get("role") or "") != "admin":
        raise HTTPException(status_code=403, detail="Admin access required.")
    return user


def _effective_linkedin_identity(user: dict[str, Any], requested: Optional[str] = None, *, is_scraper: bool = False) -> str:
    if str(user.get("role") or "") != "admin":
        if is_scraper:
            raise HTTPException(status_code=403, detail="Only Admins can connect scraper accounts.")
        return str(user.get("linkedin_identity_name") or f"tl-{user.get('id') or 0}")
    cand = (requested or get_active_identity_name()).strip() or "bd-bot-1"
    return cand


@app.middleware("http")
async def _dashboard_basic_auth(request: Request, call_next: Any) -> Response:
    """Protect the dashboard and management APIs with multi-user RBAC & session cookies."""
    if request.url.path in _PUBLIC_PATHS:
        return await call_next(request)

    user = await _resolve_request_user(request)
    expected_pw = os.getenv("DASHBOARD_PASSWORD", "").strip()
    if user:
        request.state.user = user
        return await call_next(request)

    if not expected_pw:
        db_admin = await get_user_by_id(1)
        request.state.user = db_admin if (db_admin and db_admin.get("is_active")) else _build_default_admin_user()
        return await call_next(request)

    accept = request.headers.get("accept", "")
    if request.method == "GET" and not request.url.path.startswith("/api/") and "text/html" in accept:
        return RedirectResponse(url="/login", status_code=302)

    return JSONResponse(
        status_code=401,
        content={"detail": "Authentication required"},
    )

_pending_login: dict[str, Any] = {"browser": None, "identity": None, "is_scraper": False}


def _upsert_env_key(key: str, value: str) -> None:
    """Safely update or append KEY=VALUE in .env if present."""
    if not ENV_PATH.exists():
        return
    lines = ENV_PATH.read_text(encoding="utf-8").splitlines()
    updated = False
    new_lines: list[str] = []
    for line in lines:
        if line.startswith(f"{key}="):
            new_lines.append(f"{key}={value}")
            updated = True
        else:
            new_lines.append(line)
    if not updated:
        new_lines.append(f"{key}={value}")
    ENV_PATH.write_text("\n".join(new_lines) + "\n", encoding="utf-8")


def _normalize_cookies(raw_cookies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Normalize Cookie-Editor / browser-exported cookies into Playwright add_cookies format."""
    same_site_map = {
        "strict": "Strict",
        "lax": "Lax",
        "none": "None",
        "no_restriction": "None",
        "unspecified": "Lax",
    }
    normalized: list[dict[str, Any]] = []
    for item in raw_cookies:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        value = str(item.get("value") or "")
        domain = str(item.get("domain") or ".linkedin.com").strip()
        if not name or not value:
            continue
        cookie: dict[str, Any] = {
            "name": name,
            "value": value,
            "domain": domain,
            "path": str(item.get("path") or "/"),
            "httpOnly": bool(item.get("httpOnly", False)),
            "secure": bool(item.get("secure", True)),
        }
        raw_ss = str(item.get("sameSite") or "Lax").strip().lower()
        cookie["sameSite"] = same_site_map.get(raw_ss, "Lax")
        exp = item.get("expires") or item.get("expirationDate")
        if isinstance(exp, (int, float)) and exp > 0:
            cookie["expires"] = int(exp)
        normalized.append(cookie)
    return normalized


def _resolve_post_url(source_post_id: str) -> str:
    sid = (source_post_id or "").strip()
    if sid.startswith("http://") or sid.startswith("https://"):
        return sid
    if sid.startswith("urn:li:"):
        return f"https://www.linkedin.com/feed/update/{sid}/"
    return sid


def _sync_clients_csv(rows: list[dict[str, Any]]) -> None:
    """Keep db/seed_clients.csv aligned with clients_experience rows."""
    CSV_PATH.parent.mkdir(parents=True, exist_ok=True)
    with CSV_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["industry", "role_placed", "client_name", "key_skills", "anonymised"])
        for row in rows:
            skills = "|".join(row.get("key_skills") or [])
            writer.writerow(
                [
                    row.get("industry", ""),
                    row.get("role_placed", ""),
                    row.get("client_name", ""),
                    skills,
                    "true" if row.get("anonymised") else "false",
                ]
            )


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request) -> Response:
    """Serve the Zodiac transparent-glass login page."""
    if os.getenv("DASHBOARD_PASSWORD", "").strip() and (await _resolve_request_user(request)) is not None:
        return RedirectResponse(url="/", status_code=302)
    return HTMLResponse(
        content=LOGIN_HTML,
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "Pragma": "no-cache"},
    )


@app.post("/api/auth/login")
async def api_auth_login(request: Request) -> JSONResponse:
    """Validate Admin or Team Lead credentials and set an HttpOnly signed RBAC session cookie."""
    expected_pw = os.getenv("DASHBOARD_PASSWORD", "").strip()
    expected_user = os.getenv("DASHBOARD_USERNAME", "admin").strip() or "admin"
    try:
        body = await request.json()
    except Exception:
        body = {}
    username = str(body.get("username") or body.get("email") or "").strip()
    password = str(body.get("password") or "")

    user: Optional[dict[str, Any]] = None
    if username and password:
        user = await authenticate_user(username, password)
        if not user and expected_pw and hmac.compare_digest(username, expected_user) and hmac.compare_digest(password, expected_pw):
            db_admin = await get_user_by_id(1)
            user = db_admin if (db_admin and db_admin.get("is_active")) else _build_default_admin_user()

    if not user:
        if not expected_pw and not username and not password:
            return JSONResponse({"status": "ok"})
        raise HTTPException(status_code=401, detail="Invalid email or password.")

    token = _create_user_session_token(user)
    is_https = request.url.scheme == "https" or request.headers.get("x-forwarded-proto") == "https"
    resp = JSONResponse(
        {
            "status": "ok",
            "user": {
                "id": user["id"],
                "email": user["email"],
                "full_name": user["full_name"],
                "role": user["role"],
                "linkedin_identity_name": user.get("linkedin_identity_name") or "",
            },
        }
    )
    resp.set_cookie(
        key=_SESSION_COOKIE_NAME,
        value=token,
        max_age=_SESSION_TTL_SEC,
        httponly=True,
        samesite="lax",
        secure=is_https,
        path="/",
    )
    return resp


@app.get("/api/auth/me")
async def api_auth_me(request: Request) -> dict[str, Any]:
    """Return the authenticated user's profile and active UI edition."""
    user = _current_user(request)
    return {
        "user": {
            "id": user["id"],
            "email": user["email"],
            "full_name": user["full_name"],
            "role": user["role"],
            "linkedin_identity_name": user.get("linkedin_identity_name") or get_active_identity_name(),
        },
        "app_edition": os.getenv("APP_EDITION", "full").strip().lower() or "full",
    }


@app.post("/api/auth/logout")
async def api_auth_logout() -> JSONResponse:
    """Clear the dashboard session cookie."""
    resp = JSONResponse({"status": "logged_out"})
    resp.delete_cookie(key=_SESSION_COOKIE_NAME, path="/")
    return resp


@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    """Serve the self-contained BD Agent Command Center UI."""
    return HTMLResponse(
        content=DASHBOARD_HTML,
        headers={"Cache-Control": "no-store, no-cache, must-revalidate", "Pragma": "no-cache"},
    )


@app.get("/static/zodiac-logo.webp")
async def zodiac_logo() -> FileResponse:
    """Serve the Zodiac HR Consultants logo for header and background watermark."""
    if not LOGO_PATH.exists():
        raise HTTPException(status_code=404, detail="Logo not found.")
    return FileResponse(LOGO_PATH, media_type="image/webp")


@app.get("/live")
async def live() -> dict[str, str]:
    """Container liveness probe for cloud platforms."""
    return {"status": "alive"}


@app.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    """Verify PostgreSQL and Redis connectivity."""
    db_status = "disconnected"
    redis_status = "disconnected"

    try:
        engine = get_async_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        db_status = "connected"
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Healthcheck DB error: {exc}")

    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        client = aioredis.from_url(redis_url, socket_connect_timeout=3)
        try:
            if await client.ping():
                redis_status = "connected"
        except Exception as exc:
            await write_audit_log_async("ERROR", "api", f"Healthcheck Redis error: {exc}")
        finally:
            await client.aclose()

    if db_status != "connected" or redis_status != "connected":
        raise HTTPException(
            status_code=503,
            detail={"status": "degraded", "database": db_status, "redis": redis_status},
        )

    return HealthResponse(status="ok", database=db_status, redis=redis_status)


@app.get("/api/state")
async def get_state(request: Request) -> dict[str, Any]:
    """Return live system status, configuration state, and RBAC-scoped database rows for the UI."""
    user = _current_user(request)
    is_admin = str(user.get("role") or "") == "admin"
    central_identity = get_active_identity_name()
    identity_name = (
        central_identity
        if is_admin
        else (str(user.get("linkedin_identity_name") or f"tl-{user.get('id') or 0}"))
    )
    db_connected = False
    redis_connected = False

    try:
        engine = get_async_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        db_connected = True
    except Exception:
        pass

    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        client = aioredis.from_url(redis_url, socket_connect_timeout=2)
        try:
            redis_connected = bool(await client.ping())
        except Exception:
            redis_connected = False
        finally:
            await client.aclose()

    cookie_file = SESSIONS_COOKIE_DIR / f"{identity_name}.cookies.json"
    cookie_count = 0
    has_li_at = False
    if cookie_file.exists():
        try:
            loaded = json.loads(cookie_file.read_text(encoding="utf-8"))
            items = loaded.get("cookies", []) if isinstance(loaded, dict) else loaded
            if isinstance(items, list):
                cookie_count = len(items)
                has_li_at = any(isinstance(c, dict) and c.get("name") == "li_at" and c.get("value") for c in items)
        except Exception:
            pass

    queries: list[str] = []
    try:
        queries = load_search_queries()
    except Exception:
        queries = []

    daily_caps = {"comment": 10, "connect": 10, "dm": 10, "post": 2}
    if RATE_LIMITS_PATH.exists():
        rl_data = yaml.safe_load(RATE_LIMITS_PATH.read_text(encoding="utf-8")) or {}
        daily_caps = rl_data.get("daily_caps", daily_caps)

    counts: dict[str, int] = {}
    clients: list[dict[str, Any]] = []
    leads: list[dict[str, Any]] = []
    prospects: list[dict[str, Any]] = []
    actions: list[dict[str, Any]] = []
    replies: list[dict[str, Any]] = []
    account_health: list[dict[str, Any]] = []
    audit_log: list[dict[str, Any]] = []
    post_drafts: list[dict[str, Any]] = []

    if db_connected:
        async with get_async_session() as session:
            for tbl in (
                "clients_experience",
                "posts",
                "analyses",
                "prospects",
                "actions",
                "replies",
                "account_health",
                "audit_log",
                "post_drafts",
            ):
                try:
                    res = await session.execute(text(f"SELECT COUNT(*) FROM {tbl}"))
                    counts[tbl] = int(res.scalar_one())
                except Exception:
                    counts[tbl] = 0

            clients_res = await session.execute(
                text(
                    "SELECT id, industry, role_placed, client_name, key_skills, anonymised, created_at "
                    "FROM clients_experience ORDER BY id DESC"
                )
            )
            clients = [
                {
                    **dict(r),
                    "key_skills": list(r["key_skills"] or []),
                    "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                }
                for r in clients_res.mappings().all()
            ]

            leads_res = await session.execute(
                text(
                    "SELECT p.id, p.source_post_id, p.canonical_post_url, p.author_name, p.author_url, p.author_headline, "
                    "p.company, p.post_text, p.detected_at, p.post_published_at, p.is_duplicate, p.status, "
                    "p.follow_up_status, p.follow_up_notes, "
                    "a.role, a.skills, a.industry, a.lead_score, a.priority, a.service_category, a.required_service, "
                    "a.location AS req_location, a.urgency, a.hiring_volume, a.buyer_intent, a.evidence_quote, "
                    "a.contact_info, a.score_breakdown, a.matched_keywords, a.llm_raw, "
                    "c.client_name AS matched_client_name, c.anonymised AS matched_client_anonymised "
                    "FROM posts p "
                    "LEFT JOIN LATERAL ("
                    "  SELECT * FROM analyses a2 WHERE a2.post_id = p.id ORDER BY a2.id DESC LIMIT 1"
                    ") a ON TRUE "
                    "LEFT JOIN clients_experience c ON c.id = a.matched_client_id "
                    "ORDER BY p.id DESC LIMIT 150"
                )
            )
            for r in leads_res.mappings().all():
                llm_raw = r["llm_raw"] or {}
                analysis_obj = llm_raw.get("analysis") or {}
                match_obj = llm_raw.get("match") or {}
                raw_score = r["lead_score"]
                prio = r.get("priority") or analysis_obj.get("priority")
                # Normalize legacy 1-10 scores to 0-100 if priority wasn't populated yet
                if raw_score is not None and not prio and int(raw_score) <= 10:
                    display_score = int(raw_score) * 10
                else:
                    display_score = int(raw_score) if raw_score is not None else 0
                if not prio:
                    if r["status"] in {"qualified", "actioned"} and display_score >= 90:
                        prio = "HOT"
                    elif r["status"] in {"qualified", "actioned"}:
                        prio = "WARM"
                    elif r["status"] == "review":
                        prio = "REVIEW"
                    else:
                        prio = "REJECT"
                leads.append(
                    {
                        "id": r["id"],
                        "source_post_id": r["source_post_id"],
                        "post_url": _resolve_post_url(r.get("canonical_post_url") or r["source_post_id"]),
                        "author_name": r["author_name"],
                        "author_url": r["author_url"],
                        "author_headline": r["author_headline"],
                        "company": r["company"] or analysis_obj.get("company_name"),
                        "post_text": r["post_text"],
                        "detected_at": r["detected_at"].isoformat() if r["detected_at"] else None,
                        "post_published_at": (
                            r["post_published_at"].isoformat()
                            if r.get("post_published_at")
                            else (r["detected_at"].isoformat() if r["detected_at"] else None)
                        ),
                        "is_duplicate": bool(r.get("is_duplicate")),
                        "status": r["status"],
                        "follow_up_status": r.get("follow_up_status") or "new",
                        "follow_up_notes": r.get("follow_up_notes") or "",
                        "priority": prio,
                        "service_category": r.get("service_category") or analysis_obj.get("service_category") or "noise",
                        "required_service": r.get("required_service") or analysis_obj.get("required_service") or r["role"],
                        "requirement_description": analysis_obj.get("requirement_description"),
                        "location": r.get("req_location") or analysis_obj.get("requirement_location") or analysis_obj.get("company_location"),
                        "urgency": r.get("urgency") or analysis_obj.get("urgency") or "not_specified",
                        "hiring_volume": r.get("hiring_volume") or analysis_obj.get("hiring_volume"),
                        "buyer_intent": r.get("buyer_intent") or analysis_obj.get("buyer_intent") or "UNCERTAIN",
                        "evidence_quote": r.get("evidence_quote") or analysis_obj.get("evidence_quote"),
                        "contact_info": r.get("contact_info") or analysis_obj.get("contact_info"),
                        "matched_keywords": list(r.get("matched_keywords") or analysis_obj.get("matched_keywords") or []),
                        "score_breakdown": r.get("score_breakdown") or analysis_obj.get("score_breakdown") or {},
                        "role": r["role"],
                        "skills": list(r["skills"] or []),
                        "industry": r["industry"],
                        "lead_score": display_score,
                        "reason": analysis_obj.get("reason"),
                        "match_why": match_obj.get("why"),
                        "match_confidence": match_obj.get("confidence"),
                        "matched_client_name": (
                            "a similar client"
                            if r["matched_client_anonymised"]
                            else r["matched_client_name"]
                        ),
                        "drafted_comment": llm_raw.get("drafted_comment"),
                        "drafted_dm": llm_raw.get("drafted_dm"),
                    }
                )

            structured_contacts = await fetch_contacts_dataset(session, limit=250)
            structured_leads = await fetch_leads_dataset(session, limit=250)

            prospects = [
                {
                    "id": c["id"],
                    "record_type": c["record_type"],
                    "linkedin_profile_url": c["linkedin_profile_url"],
                    "company_linkedin": c["company_linkedin"],
                    "name": c["name"],
                    "headline": c["position"],
                    "company": c["company"],
                    "followers": c["followers"],
                    "company_headcount": c["headcount"],
                    "company_industry": c["industry"],
                    "enrichment_source": c["source"],
                    "email": c["email"],
                    "email_status": c["email_status"],
                    "phone": c["phone"],
                    "location": c["location"],
                    "company_website": c["company_website"],
                    "updated_at": c["updated_at"],
                }
                for c in structured_contacts[:50]
            ]

            actions_res = await session.execute(
                text(
                    "SELECT a.id, a.post_id, a.action_type, a.status, a.error, a.created_at, p.author_name "
                    "FROM actions a LEFT JOIN posts p ON p.id = a.post_id "
                    "ORDER BY a.id DESC LIMIT 50"
                )
            )
            actions = [
                {
                    **dict(r),
                    "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                }
                for r in actions_res.mappings().all()
            ]

            replies_res = await session.execute(
                text(
                    "SELECT r.id, r.post_id, r.reply_text, r.replied_at, r.notified, p.author_name "
                    "FROM replies r LEFT JOIN posts p ON p.id = r.post_id "
                    "ORDER BY r.id DESC LIMIT 50"
                )
            )
            replies = [
                {
                    **dict(r),
                    "replied_at": r["replied_at"].isoformat() if r["replied_at"] else None,
                }
                for r in replies_res.mappings().all()
            ]

            health_res = await session.execute(
                text(
                    "SELECT id, identity_name, date, comments_sent, connects_sent, dms_sent, "
                    "COALESCE(posts_sent, 0) AS posts_sent, restricted_at, warmup_day "
                    "FROM account_health ORDER BY date DESC, id DESC LIMIT 14"
                )
            )
            account_health = [
                {
                    **dict(r),
                    "date": r["date"].isoformat() if r["date"] else None,
                    "restricted_at": r["restricted_at"].isoformat() if r["restricted_at"] else None,
                }
                for r in health_res.mappings().all()
            ]

            audit_res = await session.execute(
                text(
                    "SELECT id, level, service, message, meta, created_at "
                    "FROM audit_log ORDER BY id DESC LIMIT 50"
                )
            )
            audit_log = [
                {
                    **dict(r),
                    "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                }
                for r in audit_res.mappings().all()
            ]
        try:
            post_drafts = await list_post_drafts(limit=40, user_id=None if is_admin else int(user["id"]))
        except Exception:
            post_drafts = []

    if not is_admin:
        clients = []
        leads = []
        prospects = []
        structured_contacts = []
        structured_leads = []
        actions = []
        replies = []
        account_health = []
        audit_log = []
        counts = {"clients": 0, "posts": 0, "prospects": 0, "actions": 0, "replies": 0}

    try:
        post_memory = get_memory_snapshot()
    except Exception:
        post_memory = {"active_rules": [], "pending_proposals": [], "gold_posts": [], "voice_profile": "", "story_bank": ""}

    image_jobs_summary = await get_image_jobs_summary()

    by_category: dict[str, int] = {}
    by_location: dict[str, int] = {}
    by_industry: dict[str, int] = {}
    by_date: dict[str, int] = {}
    hot_leads = 0
    warm_leads = 0
    review_leads = 0
    rejected_posts = 0
    duplicates_removed = 0
    qualified_leads = 0

    for item in leads:
        if item.get("is_duplicate") or item.get("status") == "duplicate":
            duplicates_removed += 1
            continue
        pr = str(item.get("priority") or "REJECT")
        st = str(item.get("status") or "")
        if st in {"qualified", "actioned"} or pr in {"HOT", "WARM"}:
            qualified_leads += 1
            if pr == "HOT":
                hot_leads += 1
            else:
                warm_leads += 1
            cat = str(item.get("service_category") or "other")
            loc = str(item.get("location") or "Not specified")
            ind = str(item.get("industry") or "Not specified")
            day = str((item.get("post_published_at") or item.get("detected_at") or "")[:10] or "Unknown")
            by_category[cat] = by_category.get(cat, 0) + 1
            by_location[loc] = by_location.get(loc, 0) + 1
            by_industry[ind] = by_industry.get(ind, 0) + 1
            by_date[day] = by_date.get(day, 0) + 1
        elif st == "review" or pr == "REVIEW":
            review_leads += 1
        else:
            rejected_posts += 1

    lead_metrics = {
        "total_discovered": counts.get("posts", len(leads)),
        "qualified_leads": qualified_leads,
        "hot_leads": hot_leads,
        "warm_leads": warm_leads,
        "review_leads": review_leads,
        "rejected_posts": rejected_posts,
        "duplicates_removed": duplicates_removed,
        "by_category": by_category,
        "by_location": by_location,
        "by_industry": by_industry,
        "by_date": by_date,
    }

    edition = os.getenv("APP_EDITION", "full").strip().lower() or "full"
    return {
        "user": {
            "id": user["id"],
            "email": user["email"],
            "full_name": user["full_name"],
            "role": user["role"],
            "linkedin_identity_name": identity_name,
        },
        "app_edition": edition,
        "central_identity_name": central_identity,
        "health": {
            "database": "connected" if db_connected else "disconnected",
            "redis": "connected" if redis_connected else "disconnected",
        },
        "flags": {
            "enable_linkedin_scraping": is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", False),
            "enable_linkedin_actions": is_feature_enabled("ENABLE_LINKEDIN_ACTIONS", False),
            "enable_linkedin_connect": is_feature_enabled("ENABLE_LINKEDIN_CONNECT", False),
            "enable_linkedin_posting": is_feature_enabled("ENABLE_LINKEDIN_POSTING", False),
            "enable_post_images": is_feature_enabled("ENABLE_POST_IMAGES", False),
            "enable_image_provider": is_image_provider_enabled(),
            "image_provider": get_active_image_provider(),
            "identity_name": identity_name,
            "proxy_configured": bool(os.getenv("PROXY_URL", "").strip()),
            "apify_configured": bool(os.getenv("APIFY_TOKEN", "").strip()),
            "apify_profile_actor": os.getenv("APIFY_PROFILE_ACTOR", "dev_fusion/Linkedin-Profile-Scraper"),
            "llm_configured": bool(os.getenv("OPENAI_API_KEY", "").strip()),
            "llm_model": os.getenv("LLM_MODEL", "openrouter/free"),
            "telegram_configured": bool(
                os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
                and os.getenv("TELEGRAM_CHAT_ID", "").strip()
            ),
            "whatsapp_whitelist": get_allowed_whatsapp_phones(),
            "cookie_connected": cookie_count > 0 and has_li_at,
            "cookie_count": cookie_count,
            "has_li_at": has_li_at,
            "linkedin_profile": get_connected_linkedin_profile(identity_name),
        },
        "counts": counts,
        "lead_metrics": lead_metrics,
        "searches": queries,
        "rate_limits": daily_caps,
        "clients": clients,
        "leads": leads,
        "prospects": prospects,
        "structured_contacts": structured_contacts,
        "structured_leads": structured_leads,
        "data_columns": {
            "contacts": [{"key": k, "label": lbl} for k, lbl in CONTACTS_COLUMNS],
            "leads": [{"key": k, "label": lbl} for k, lbl in LEADS_COLUMNS],
        },
        "actions": actions,
        "replies": replies,
        "account_health": account_health,
        "audit_log": audit_log,
        "post_drafts": post_drafts,
        "post_memory": post_memory,
        "image_status": {
            "rate": get_image_rate_status(),
            "jobs": image_jobs_summary,
        },
    }


@app.post("/api/clients")
async def add_client(request: Request, payload: ClientPlacementCreate) -> dict[str, Any]:
    """Insert a real past client placement into clients_experience and sync seed_clients.csv."""
    _require_admin(request)
    skills = [s.strip() for s in payload.key_skills if s.strip()]
    try:
        async with get_async_session() as session:
            row = await session.execute(
                text(
                    "INSERT INTO clients_experience "
                    "(industry, role_placed, client_name, key_skills, anonymised) "
                    "VALUES (:industry, :role_placed, :client_name, :key_skills, :anonymised) "
                    "RETURNING id"
                ),
                {
                    "industry": payload.industry.strip(),
                    "role_placed": payload.role_placed.strip(),
                    "client_name": payload.client_name.strip(),
                    "key_skills": skills,
                    "anonymised": payload.anonymised,
                },
            )
            new_id = int(row.scalar_one())

            all_rows_res = await session.execute(
                text(
                    "SELECT industry, role_placed, client_name, key_skills, anonymised "
                    "FROM clients_experience ORDER BY id ASC"
                )
            )
            _sync_clients_csv([dict(r) for r in all_rows_res.mappings().all()])

        await write_audit_log_async(
            "INFO",
            "api",
            f"Added client placement id={new_id} ({payload.role_placed})",
            {"client_id": new_id},
        )
        return {"status": "ok", "id": new_id}
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Failed to add client: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.delete("/api/clients/{client_id}")
async def delete_client(request: Request, client_id: int) -> dict[str, Any]:
    """Delete a client placement row and sync seed_clients.csv."""
    _require_admin(request)
    try:
        async with get_async_session() as session:
            await session.execute(
                text("DELETE FROM clients_experience WHERE id = :id"),
                {"id": client_id},
            )
            all_rows_res = await session.execute(
                text(
                    "SELECT industry, role_placed, client_name, key_skills, anonymised "
                    "FROM clients_experience ORDER BY id ASC"
                )
            )
            _sync_clients_csv([dict(r) for r in all_rows_res.mappings().all()])
        return {"status": "deleted", "id": client_id}
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Failed to delete client {client_id}: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/clients/import-csv")
async def import_clients_from_csv() -> dict[str, Any]:
    """Import rows from db/seed_clients.csv into clients_experience."""
    if not CSV_PATH.exists():
        await write_audit_log_async("ERROR", "api", "MISSING_FILE_seed_clients_csv")
        raise HTTPException(status_code=404, detail="MISSING_FILE_seed_clients_csv")

    imported = 0
    try:
        rows_to_insert: list[dict[str, Any]] = []
        with CSV_PATH.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                industry = (row.get("industry") or "").strip()
                role_placed = (row.get("role_placed") or "").strip()
                client_name = (row.get("client_name") or "").strip()
                if not (industry and role_placed and client_name):
                    continue
                raw_skills = (row.get("key_skills") or "").strip()
                delim = "|" if "|" in raw_skills else ","
                skills = [s.strip() for s in raw_skills.split(delim) if s.strip()] if raw_skills else []
                anon = str(row.get("anonymised") or "").strip().lower() in {"1", "true", "yes", "y"}
                rows_to_insert.append(
                    {
                        "industry": industry,
                        "role_placed": role_placed,
                        "client_name": client_name,
                        "key_skills": skills,
                        "anonymised": anon,
                    }
                )

        if rows_to_insert:
            async with get_async_session() as session:
                for item in rows_to_insert:
                    await session.execute(
                        text(
                            "INSERT INTO clients_experience "
                            "(industry, role_placed, client_name, key_skills, anonymised) "
                            "VALUES (:industry, :role_placed, :client_name, :key_skills, :anonymised)"
                        ),
                        item,
                    )
                    imported += 1

        await write_audit_log_async("INFO", "api", f"CSV import completed ({imported} rows).")
        return {"status": "ok", "imported": imported}
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"CSV import failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.put("/api/searches")
async def update_searches(request: Request, payload: SearchesUpdateRequest) -> dict[str, Any]:
    """Update search queries in Redis and config/searches.yaml."""
    _require_admin(request)
    cleaned = [q.strip() for q in payload.queries if q.strip()]
    if not cleaned:
        raise HTTPException(status_code=400, detail="At least one search query is required.")
    try:
        redis_url = os.getenv("REDIS_URL", "").strip()
        if redis_url:
            client = aioredis.from_url(redis_url, socket_connect_timeout=2)
            try:
                await client.set("bd_agent:searches", json.dumps(cleaned))
            finally:
                await client.aclose()
        SEARCHES_PATH.write_text(
            yaml.safe_dump({"queries": cleaned}, sort_keys=False),
            encoding="utf-8",
        )
        await write_audit_log_async("INFO", "api", f"Updated {len(cleaned)} search queries.")
        return {"status": "ok", "queries": cleaned}
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Failed to update searches.yaml: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/settings/gates")
async def update_gates(request: Request, payload: GatesUpdateRequest) -> dict[str, Any]:
    """Toggle scraping, outreach, and connection request gates via Redis + .env."""
    _require_admin(request)
    try:
        if payload.enable_linkedin_scraping is not None:
            set_feature_flag("ENABLE_LINKEDIN_SCRAPING", payload.enable_linkedin_scraping)
            _upsert_env_key(
                "ENABLE_LINKEDIN_SCRAPING",
                "true" if payload.enable_linkedin_scraping else "false",
            )
        if payload.enable_linkedin_actions is not None:
            set_feature_flag("ENABLE_LINKEDIN_ACTIONS", payload.enable_linkedin_actions)
            _upsert_env_key(
                "ENABLE_LINKEDIN_ACTIONS",
                "true" if payload.enable_linkedin_actions else "false",
            )
        if payload.enable_linkedin_connect is not None:
            set_feature_flag("ENABLE_LINKEDIN_CONNECT", payload.enable_linkedin_connect)
            _upsert_env_key(
                "ENABLE_LINKEDIN_CONNECT",
                "true" if payload.enable_linkedin_connect else "false",
            )
        if payload.enable_linkedin_posting is not None:
            set_feature_flag("ENABLE_LINKEDIN_POSTING", payload.enable_linkedin_posting)
            _upsert_env_key(
                "ENABLE_LINKEDIN_POSTING",
                "true" if payload.enable_linkedin_posting else "false",
            )
        if payload.enable_post_images is not None:
            set_feature_flag("ENABLE_POST_IMAGES", payload.enable_post_images)
            _upsert_env_key(
                "ENABLE_POST_IMAGES",
                "true" if payload.enable_post_images else "false",
            )
        if payload.enable_image_provider is not None:
            set_feature_flag("ENABLE_IMAGE_PROVIDER", payload.enable_image_provider)
            _upsert_env_key(
                "ENABLE_IMAGE_PROVIDER",
                "true" if payload.enable_image_provider else "false",
            )

        scraping = is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", False)
        actions = is_feature_enabled("ENABLE_LINKEDIN_ACTIONS", False)
        connect = is_feature_enabled("ENABLE_LINKEDIN_CONNECT", False)
        posting = is_feature_enabled("ENABLE_LINKEDIN_POSTING", False)
        post_images = is_feature_enabled("ENABLE_POST_IMAGES", False)
        image_provider_on = is_image_provider_enabled()
        await write_audit_log_async(
            "INFO",
            "api",
            f"Updated feature gates: scraping={scraping}, actions={actions}, connect={connect}, posting={posting}, post_images={post_images}",
        )
        return {
            "status": "ok",
            "enable_linkedin_scraping": scraping,
            "enable_linkedin_actions": actions,
            "enable_linkedin_connect": connect,
            "enable_linkedin_posting": posting,
            "enable_post_images": post_images,
            "enable_image_provider": image_provider_on,
        }
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Gate update failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/linkedin/connect")
async def connect_linkedin_session(request: Request, payload: LinkedInConnectRequest) -> dict[str, Any]:
    """Save LinkedIn session cookies (.sessions/<identity>.cookies.json) from li_at or JSON export."""
    user = _current_user(request)
    identity_name = _effective_linkedin_identity(user, payload.identity_name, is_scraper=payload.is_scraper)
    if not all(c.isalnum() or c in {"-", "_"} for c in identity_name):
        raise HTTPException(status_code=400, detail="Identity name may only contain letters, digits, '-' and '_'.")

    cookies: list[dict[str, Any]] = []
    if payload.cookies_json and payload.cookies_json.strip():
        try:
            parsed = json.loads(payload.cookies_json)
            raw_list = parsed.get("cookies", []) if isinstance(parsed, dict) else parsed
            if not isinstance(raw_list, list):
                raise ValueError("Expected a JSON array of cookies or {'cookies': [...]}.")
            cookies = _normalize_cookies(raw_list)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid cookies JSON: {exc}") from exc
    elif payload.li_at and payload.li_at.strip():
        li_at_val = payload.li_at.strip()
        cookies = [
            {
                "name": "li_at",
                "value": li_at_val,
                "domain": ".linkedin.com",
                "path": "/",
                "httpOnly": True,
                "secure": True,
                "sameSite": "None",
            }
        ]
    else:
        raise HTTPException(status_code=400, detail="Provide either li_at or cookies_json.")

    if not cookies:
        raise HTTPException(status_code=400, detail="No valid cookies found in input.")

    try:
        SESSIONS_COOKIE_DIR.mkdir(parents=True, exist_ok=True)
        cookie_path = SESSIONS_COOKIE_DIR / f"{identity_name}.cookies.json"
        cookie_path.write_text(json.dumps(cookies, indent=2), encoding="utf-8")

        if payload.is_scraper:
            add_scraper_identity(identity_name)
        elif not identity_name.startswith("tl-"):
            set_active_identity_name(identity_name)
            clear_connected_linkedin_profile(identity_name)
            _upsert_env_key("STEALTH_IDENTITY_NAME", identity_name)
        else:
            clear_connected_linkedin_profile(identity_name)

        await write_audit_log_async(
            "INFO",
            "api",
            f"Saved {len(cookies)} LinkedIn cookie(s) for identity '{identity_name}'.",
            {"identity_name": identity_name, "cookie_count": len(cookies)},
        )
        return {
            "status": "saved",
            "identity_name": identity_name,
            "cookie_count": len(cookies),
            "has_li_at": any(c.get("name") == "li_at" for c in cookies),
        }
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Failed saving LinkedIn cookies: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.websocket("/ws/linkedin/login")
async def websocket_linkedin_login(
    websocket: WebSocket,
    identity_name: str = Query(default=""),
    is_scraper: bool = Query(default=False),
) -> None:
    """Open an interactive LinkedIn browser login modal for any authenticated user."""
    await websocket.accept()
    user = await _resolve_request_user(websocket)  # type: ignore[arg-type]
    if user is None:
        await websocket.send_json({"type": "error", "message": "Please sign in to the dashboard first."})
        await websocket.close(code=4401)
        return

    resolved_identity = _effective_linkedin_identity(user, identity_name or None, is_scraper=is_scraper)
    if not all(c.isalnum() or c in {"-", "_"} for c in resolved_identity):
        await websocket.send_json({"type": "error", "message": "Invalid identity name."})
        await websocket.close(code=1008)
        return

    async def _on_saved(saved_identity: str, cookies: list[dict[str, Any]]) -> None:
        cookie_count = len(cookies)
        if is_scraper:
            add_scraper_identity(saved_identity)
        elif not saved_identity.startswith("tl-"):
            set_active_identity_name(saved_identity)
            clear_connected_linkedin_profile(saved_identity)
            _upsert_env_key("STEALTH_IDENTITY_NAME", saved_identity)
        else:
            clear_connected_linkedin_profile(saved_identity)
        await write_audit_log_async(
            "INFO",
            "api",
            f"Interactive browser login saved {cookie_count} LinkedIn cookie(s) for '{saved_identity}'.",
            {"identity_name": saved_identity, "cookie_count": cookie_count},
        )

    await run_interactive_login_ws(
        websocket,
        identity_name=resolved_identity,
        sessions_dir=SESSIONS_COOKIE_DIR,
        platform="linkedin",
        on_saved=_on_saved,
    )


@app.websocket("/ws/chatgpt/login")
async def websocket_chatgpt_login(websocket: WebSocket) -> None:
    """Open an interactive ChatGPT browser login modal for any authenticated user."""
    await websocket.accept()
    user = await _resolve_request_user(websocket)  # type: ignore[arg-type]
    if user is None:
        await websocket.send_json({"type": "error", "message": "Please sign in to the dashboard first."})
        await websocket.close(code=4401)
        return

    resolved_identity = _effective_linkedin_identity(user, None, is_scraper=False)

    async def _on_saved(saved_identity: str, cookies: list[dict[str, Any]]) -> None:
        try:
            async with httpx.AsyncClient(timeout=45.0) as client:
                await client.post(
                    f"{_chatgpt_worker_url()}/session/cookies",
                    json={"cookies_json": json.dumps(cookies)},
                )
        except Exception as exc:
            await write_audit_log_async(
                "WARNING",
                "api",
                f"Saved ChatGPT cookies for '{saved_identity}' but worker sync failed: {exc}",
            )
            return
        await write_audit_log_async(
            "INFO",
            "api",
            f"Interactive browser login synced {len(cookies)} ChatGPT cookie(s) for '{saved_identity}'.",
            {"identity_name": saved_identity, "cookie_count": len(cookies)},
        )

    await run_interactive_login_ws(
        websocket,
        identity_name=resolved_identity,
        sessions_dir=SESSIONS_COOKIE_DIR,
        platform="chatgpt",
        on_saved=_on_saved,
    )


async def _close_pending_login() -> None:
    sb = _pending_login.get("browser")
    _pending_login["browser"] = None
    _pending_login["identity"] = None
    _pending_login["is_scraper"] = False
    if sb is not None:
        try:
            await sb.close_session()
        except Exception:
            pass


async def _extract_feed_profile(page: Any) -> dict[str, str]:
    """Read logged-in LinkedIn profile name, headline, and /in/ URL from feed DOM."""
    try:
        info = await page.evaluate(
            """() => {
                const links = Array.from(document.querySelectorAll("a[href*='/in/']"));
                const cardLink = links.find(a => {
                    const txt = (a.innerText || "").trim();
                    const href = a.getAttribute("href") || "";
                    return href.includes("/in/") && txt.length >= 2 && txt.length <= 160;
                });
                let name = "";
                let headline = "";
                let profile_url = "";
                if (cardLink) {
                    const href = cardLink.getAttribute("href") || "";
                    profile_url = href.startsWith("http") ? href.split("?")[0] : ("https://www.linkedin.com" + href.split("?")[0]);
                    const lines = (cardLink.innerText || "").split("\\n").map(s => s.trim()).filter(Boolean);
                    if (lines.length > 0) name = lines[0];
                    if (lines.length > 1) headline = lines[1];
                }
                if (!name) {
                    const m = (document.body?.innerText || "").match(/Newsletters\\s+Events|Achieve your career goals|Reactivate Premium/);
                    const hName = document.querySelector(".feed-identity-module__actor-meta a, [data-view-name='identity-module'] a");
                    if (hName) name = (hName.innerText || "").split("\\n")[0].trim();
                }
                return { name, headline, profile_url };
            }"""
        )
        if isinstance(info, dict):
            return {
                "name": str(info.get("name") or "").strip(),
                "headline": str(info.get("headline") or "").strip(),
                "profile_url": str(info.get("profile_url") or "").strip(),
            }
    except Exception:
        pass
    return {"name": "", "headline": "", "profile_url": ""}


async def _finalize_login_cookies(
    sb: StealthBrowser,
    identity_name: str,
    is_scraper: bool = False,
) -> dict[str, Any]:
    SESSIONS_COOKIE_DIR.mkdir(parents=True, exist_ok=True)
    cookie_path = SESSIONS_COOKIE_DIR / f"{identity_name}.cookies.json"
    await sb.browser.save_cookies_to_file(str(cookie_path))
    if is_scraper:
        add_scraper_identity(identity_name)
        clear_scraper_lock(identity_name)
    elif not identity_name.startswith("tl-"):
        set_active_identity_name(identity_name)
        _upsert_env_key("STEALTH_IDENTITY_NAME", identity_name)
    profile: dict[str, str] = {}
    try:
        if "/feed" not in (sb.browser.page.url or "").lower():
            await sb.browser.page.goto("https://www.linkedin.com/feed/", wait_until="domcontentloaded", timeout=20000)
        await asyncio.sleep(1.5)
        profile = await _extract_feed_profile(sb.browser.page)
        if profile.get("name") and not is_scraper:
            set_connected_linkedin_profile(
                identity_name,
                name=profile["name"],
                headline=profile.get("headline", ""),
                profile_url=profile.get("profile_url", ""),
            )
    except Exception:
        pass
    await write_audit_log_async(
        "INFO",
        "linkedin_login",
        f"Interactive API sign-in succeeded for '{identity_name}'"
        + (" [burner scraper]" if is_scraper else "")
        + (f" ({profile.get('name')})" if profile.get("name") else "")
        + ".",
    )
    await _close_pending_login()
    return {
        "status": "connected",
        "identity_name": identity_name,
        "is_scraper": is_scraper,
        "profile": profile,
        "detail": (
            f"Signed into {'scraper account' if is_scraper else 'LinkedIn'} as {profile['name']} ({identity_name})!"
            if profile.get("name")
            else f"Signed in and saved session under {identity_name}!"
        ),
    }


@app.post("/api/linkedin/disconnect")
async def disconnect_linkedin_session(request: Request) -> dict[str, Any]:
    """Remove saved LinkedIn cookies for the active user's LinkedIn identity."""
    await _close_pending_login()
    user = _current_user(request)
    identity_name = _effective_linkedin_identity(user)
    cookie_path = SESSIONS_COOKIE_DIR / f"{identity_name}.cookies.json"
    removed = False
    if cookie_path.exists():
        cookie_path.unlink()
        removed = True
    clear_connected_linkedin_profile(identity_name)
    await write_audit_log_async(
        "INFO",
        "linkedin_login",
        f"Disconnected LinkedIn session for identity '{identity_name}' (removed={removed}).",
    )
    return {
        "status": "disconnected",
        "identity_name": identity_name,
        "removed": removed,
    }


@app.post("/api/linkedin/login")
async def linkedin_password_login(request: Request, payload: LinkedInPasswordLoginRequest) -> dict[str, Any]:
    """Sign into LinkedIn via StealthBrowser using email/password (credentials never saved)."""
    user = _current_user(request)
    identity_name = _effective_linkedin_identity(user, payload.identity_name, is_scraper=payload.is_scraper)
    await _close_pending_login()

    sb = StealthBrowser()
    try:
        await sb.launch_session(session_name=identity_name, load_saved_cookies=False)
        page = sb.browser.page
        await sb.browser.browser.clear_cookies()
        await page.goto("https://www.linkedin.com/login", wait_until="domcontentloaded", timeout=30000)

        # Already logged in via existing cookies
        if "/feed" in (page.url or "").lower():
            return await _finalize_login_cookies(sb, identity_name, is_scraper=payload.is_scraper)

        email_loc = page.locator("input#username, input[name='session_key'], input[type='email']").locator("visible=true").first
        pass_loc = page.locator("input#password, input[name='session_password'], input[type='password']").locator("visible=true").first
        submit_loc = page.get_by_role("button", name="Sign in", exact=True).locator("visible=true").first
        if await submit_loc.count() == 0:
            submit_loc = page.locator("button[type='submit']").locator("visible=true").first

        await email_loc.wait_for(state="visible", timeout=15000)
        await email_loc.click()
        await email_loc.press_sequentially(payload.email.strip(), delay=20)
        await pass_loc.click()
        await pass_loc.press_sequentially(payload.password, delay=20)
        await asyncio.sleep(0.3)
        await submit_loc.click()

        for _ in range(30):
            await asyncio.sleep(0.5)
            try:
                cur = (page.url or "").lower()
                cookies = await sb.browser.browser.cookies()
                has_li_at = any(
                    c.get("name") == "li_at" and bool(c.get("value"))
                    for c in cookies
                )
                if "/feed" in cur or "/mynetwork" in cur or (
                    has_li_at and "/login" not in cur and "/checkpoint" not in cur and "/challenge" not in cur
                ):
                    return await _finalize_login_cookies(sb, identity_name, is_scraper=payload.is_scraper)

                pin_loc = page.locator(
                    "input[placeholder='------'], input[autocomplete='one-time-code'], "
                    "input[name='pin'], input#input__email_verification_pin, input#input__phone_verification_pin"
                ).locator("visible=true")
                if await pin_loc.count() > 0:
                    body_snippet = await page.evaluate(
                        "() => (document.body?.innerText || '').split('\\n').slice(0, 4).join(' ').trim()"
                    )
                    _pending_login["browser"] = sb
                    _pending_login["identity"] = identity_name
                    _pending_login["is_scraper"] = payload.is_scraper
                    return {
                        "status": "needs_code",
                        "identity_name": identity_name,
                        "detail": body_snippet or "LinkedIn sent a 6-digit verification code to your email or phone. Enter it below.",
                    }

                err_loc = page.locator("#error-for-password, #error-for-username").locator("visible=true").first
                if await err_loc.count() > 0:
                    err_txt = (await err_loc.inner_text()).strip()
                    if err_txt and "sign in" not in err_txt.lower():
                        await sb.close_session()
                        await write_audit_log_async("WARNING", "linkedin_login", f"Form error on login: {err_txt}")
                        raise HTTPException(status_code=400, detail=err_txt)
            except HTTPException:
                raise
            except Exception:
                # Page is mid-navigation; wait for next poll cycle
                continue

        cur = (page.url or "").lower()
        body_snippet = ""
        try:
            body_snippet = (
                await page.evaluate(
                    "() => (document.body?.innerText || '').split('\\n').filter(Boolean).slice(0, 4).join(' ').trim()"
                )
            )[:220]
        except Exception:
            pass
        has_captcha = False
        try:
            has_captcha = (
                await page.locator(
                    "iframe[src*='captcha'], iframe[src*='arkose'], iframe[src*='funcaptcha'], #captcha-internal"
                ).count()
                > 0
            )
        except Exception:
            pass

        if ("checkpoint" in cur or "challenge" in cur) and not has_captcha:
            _pending_login["browser"] = sb
            _pending_login["identity"] = identity_name
            _pending_login["is_scraper"] = payload.is_scraper
            await write_audit_log_async("INFO", "linkedin_login", f"Waiting for LinkedIn approval at {cur}: {body_snippet}")
            return {
                "status": "needs_approval",
                "identity_name": identity_name,
                "detail": body_snippet or "Approve the sign-in request in your LinkedIn mobile app, then click Check Approval below.",
            }

        await sb.close_session()
        await write_audit_log_async("WARNING", "linkedin_login", f"Challenge/timeout url={cur} captcha={has_captcha} text={body_snippet}")
        if "checkpoint" in cur or "challenge" in cur or has_captcha:
            return {
                "status": "challenge",
                "detail": "LinkedIn showed a security puzzle from this server IP. Use 'Use cookie instead' or configure PROXY_URL with a residential proxy.",
            }
        raise HTTPException(
            status_code=400,
            detail=f"Could not complete login ({body_snippet or 'check email/password or try cookie login'}).",
        )
    except HTTPException:
        raise
    except Exception as exc:
        await sb.close_session()
        await write_audit_log_async("ERROR", "linkedin_login", f"Password login failed: {exc}")
        raise HTTPException(status_code=500, detail=f"Login error: {exc}") from exc


@app.post("/api/linkedin/login-check")
async def linkedin_check_approval() -> dict[str, Any]:
    """Check whether an in-progress LinkedIn mobile-app push approval completed."""
    sb: Optional[StealthBrowser] = _pending_login.get("browser")
    identity_name = str(_pending_login.get("identity") or "bd-bot-1")
    is_scraper = bool(_pending_login.get("is_scraper"))
    if sb is None or sb.browser is None or sb.browser.page is None:
        raise HTTPException(status_code=400, detail="No pending LinkedIn approval session. Click Sign In again.")

    page = sb.browser.page
    try:
        for _ in range(12):
            cur = (page.url or "").lower()
            cookies = await sb.browser.browser.cookies()
            has_li_at = any(c.get("name") == "li_at" and bool(c.get("value")) for c in cookies)
            if "/feed" in cur or "/mynetwork" in cur or (
                has_li_at and "/login" not in cur and "/checkpoint" not in cur and "/challenge" not in cur
            ):
                return await _finalize_login_cookies(sb, identity_name, is_scraper=is_scraper)
            await asyncio.sleep(0.5)
        return {
            "status": "pending",
            "detail": "Still waiting for approval in your LinkedIn mobile app — tap Yes on your phone, then click Check Approval again.",
        }
    except Exception as exc:
        await _close_pending_login()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/linkedin/login-code")
async def linkedin_submit_code(payload: LinkedInVerifyCodeRequest) -> dict[str, Any]:
    """Submit a LinkedIn 2FA / email verification code to complete sign-in."""
    sb: Optional[StealthBrowser] = _pending_login.get("browser")
    identity_name = str(_pending_login.get("identity") or "bd-bot-1")
    is_scraper = bool(_pending_login.get("is_scraper"))
    if sb is None or sb.browser is None or sb.browser.page is None:
        raise HTTPException(status_code=400, detail="No login waiting for a code. Click Sign In again.")

    page = sb.browser.page
    try:
        remember_cb = page.locator("input[aria-label*='Remember' i]").locator("visible=true").first
        if await remember_cb.count() > 0:
            try:
                if not await remember_cb.is_checked():
                    await remember_cb.check()
            except Exception:
                pass

        pin_loc = page.locator(
            "input[placeholder='------'], input[autocomplete='one-time-code'], "
            "input[name='pin'], input#input__email_verification_pin, input#input__phone_verification_pin, "
            "input[type='text'], input[type='tel'], input[type='number']"
        ).locator("visible=true").first
        await pin_loc.wait_for(state="visible", timeout=10000)
        await pin_loc.click()
        await pin_loc.press_sequentially(payload.code.strip(), delay=40)
        await asyncio.sleep(0.6)

        submit_btn = await page.query_selector(
            "button#email-pin-submit-button, button#two-step-submit-button, button[type='submit'], "
            "button:text-is('Submit'), button:text-is('Verify'), button:text-is('Continue')"
        )
        if submit_btn is not None:
            await submit_btn.click()
        else:
            try:
                await pin_loc.press("Enter")
            except Exception:
                pass

        for _ in range(30):
            await asyncio.sleep(0.5)
            try:
                cur = (page.url or "").lower()
                cookies = await sb.browser.browser.cookies()
                has_li_at = any(
                    c.get("name") == "li_at" and bool(c.get("value"))
                    for c in cookies
                )
                if "/feed" in cur or "/mynetwork" in cur or (
                    has_li_at and "/login" not in cur and "/checkpoint" not in cur and "/challenge" not in cur
                ):
                    return await _finalize_login_cookies(sb, identity_name, is_scraper=is_scraper)
            except Exception:
                continue

        await _close_pending_login()
        raise HTTPException(status_code=400, detail="Verification code did not sign in. Please try again.")
    except HTTPException:
        raise
    except Exception as exc:
        await _close_pending_login()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/linkedin/verify")
async def verify_linkedin_session(request: Request) -> dict[str, Any]:
    """Verify the saved LinkedIn session live by navigating to linkedin.com/feed/ in StealthBrowser."""
    user = _current_user(request)
    identity_name = _effective_linkedin_identity(user)
    cookie_path = SESSIONS_COOKIE_DIR / f"{identity_name}.cookies.json"
    if not cookie_path.exists():
        return {
            "connected": False,
            "identity_name": identity_name,
            "detail": "No saved session cookies found yet. Paste your li_at cookie or run interactive login.",
        }

    try:
        async with StealthBrowser() as sb:
            await sb.launch_session(session_name=identity_name)
            await sb.navigate_to("https://www.linkedin.com/feed/")
            landed_url = str(getattr(sb.browser.page, "url", "") or "")
            title = str(await sb.browser.page.title())
            authenticated = "/feed" in landed_url.lower() and "login" not in landed_url.lower()
            profile: dict[str, str] = {}
            if authenticated:
                await asyncio.sleep(1.2)
                profile = await _extract_feed_profile(sb.browser.page)
                if profile.get("name"):
                    set_connected_linkedin_profile(
                        identity_name,
                        name=profile["name"],
                        headline=profile.get("headline", ""),
                        profile_url=profile.get("profile_url", ""),
                    )
            await write_audit_log_async(
                "INFO" if authenticated else "WARNING",
                "linkedin_verify",
                f"Session verify for '{identity_name}': authenticated={authenticated} url={landed_url}",
            )
            return {
                "connected": authenticated,
                "identity_name": identity_name,
                "profile": profile,
                "landed_url": landed_url,
                "title": title,
                "detail": (
                    f"Authenticated on LinkedIn as {profile['name']}."
                    if authenticated and profile.get("name")
                    else (
                        "Authenticated on LinkedIn feed."
                        if authenticated
                        else "Redirected away from feed (cookie expired or login required)."
                    )
                ),
            }
    except BlockDetected as exc:
        return {
            "connected": False,
            "identity_name": identity_name,
            "detail": f"Block or security challenge detected: {exc}",
        }
    except Exception as exc:
        await write_audit_log_async("WARNING", "linkedin_verify", f"Verify failed: {exc}")
        return {
            "connected": False,
            "identity_name": identity_name,
            "detail": "LinkedIn session expired or could not load feed. Click 'Connect / Switch Account' to sign in again.",
        }


@app.post("/api/linkedin/reset-breaker")
async def reset_circuit_breaker(request: Request) -> dict[str, Any]:
    """Clear restricted_at on account_health after human verification."""
    user = _current_user(request)
    identity_name = _effective_linkedin_identity(user)
    try:
        async with get_async_session() as session:
            await session.execute(
                text(
                    "UPDATE account_health SET restricted_at = NULL "
                    "WHERE identity_name = :identity_name AND restricted_at IS NOT NULL"
                ),
                {"identity_name": identity_name},
            )
        await write_audit_log_async(
            "WARNING",
            "api",
            f"Circuit breaker manually reset for identity '{identity_name}'.",
        )
        return {"status": "ok", "identity_name": identity_name}
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Breaker reset failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/test-telegram")
async def test_telegram() -> dict[str, Any]:
    """Send a test message to Telegram to confirm alerts are active."""
    try:
        res = await send_text_alert("BD Agent Command Center: Telegram test alert delivered.")
        return {"status": "sent", "ok": bool(res.get("ok"))}
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Telegram test failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/leads/find-b2b", response_model=TriggerResponse)
async def trigger_b2b_lead_finder(request: Request, payload: LeadFinderRequest) -> TriggerResponse:
    """Enqueue pipelinelabs/lead-scraper-apollo-zoominfo-lusha-ppe contact search."""
    _require_admin(request)
    try:
        if not is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", False):
            set_feature_flag("ENABLE_LINKEDIN_SCRAPING", True)
            _upsert_env_key("ENABLE_LINKEDIN_SCRAPING", "true")
        res = find_b2b_leads.delay(
            titles=payload.titles,
            industries=payload.industries,
            countries=payload.countries,
            company_names=payload.company_names,
            has_email=payload.has_email,
            total_results=payload.total_results,
        )
        return TriggerResponse(status="enqueued", task_id=str(res.id))
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"B2B lead finder failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/posts/{post_id}/analyse", response_model=TriggerResponse)
async def trigger_post_analyse(post_id: int) -> TriggerResponse:
    """Enqueue analyse_post for a specific post."""
    try:
        res = analyse_post.delay(post_id)
        return TriggerResponse(status="enqueued", task_id=str(res.id))
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Manual analyse failed for {post_id}: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/posts/{post_id}/enrich", response_model=TriggerResponse)
async def trigger_post_enrich(post_id: int) -> TriggerResponse:
    """Enqueue enrich_prospect for a post's author_url."""
    try:
        async with get_async_session() as session:
            row = (
                await session.execute(
                    text("SELECT author_url FROM posts WHERE id = :id"),
                    {"id": post_id},
                )
            ).first()
        if row is None or not row[0]:
            raise HTTPException(status_code=404, detail="Post or author_url not found.")
        res = enrich_prospect.delay(str(row[0]), post_id)
        return TriggerResponse(status="enqueued", task_id=str(res.id))
    except HTTPException:
        raise
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Manual enrich failed for {post_id}: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


async def _save_post_drafts(
    post_id: int,
    drafted_comment: Optional[str] = None,
    drafted_dm: Optional[str] = None,
) -> dict[str, Any]:
    """Persist edited comment/DM drafts into the post's latest analyses.llm_raw row."""
    async with get_async_session() as session:
        post_exists = (
            await session.execute(text("SELECT id FROM posts WHERE id = :post_id"), {"post_id": post_id})
        ).first()
        if post_exists is None:
            raise HTTPException(status_code=404, detail="Post not found.")

        analysis_row = (
            await session.execute(
                text(
                    "SELECT id, llm_raw FROM analyses "
                    "WHERE post_id = :post_id ORDER BY id DESC LIMIT 1"
                ),
                {"post_id": post_id},
            )
        ).mappings().first()

        llm_raw = dict(analysis_row["llm_raw"] or {}) if analysis_row else {}
        if drafted_comment is not None:
            llm_raw["drafted_comment"] = drafted_comment.strip()
        if drafted_dm is not None:
            llm_raw["drafted_dm"] = drafted_dm.strip()[:400]

        if analysis_row:
            await session.execute(
                text("UPDATE analyses SET llm_raw = CAST(:llm_raw AS jsonb) WHERE id = :id"),
                {"id": analysis_row["id"], "llm_raw": json.dumps(llm_raw)},
            )
        else:
            await session.execute(
                text(
                    "INSERT INTO analyses (post_id, lead_score, llm_raw) "
                    "VALUES (:post_id, 0, CAST(:llm_raw AS jsonb))"
                ),
                {"post_id": post_id, "llm_raw": json.dumps(llm_raw)},
            )
    return {
        "post_id": post_id,
        "drafted_comment": llm_raw.get("drafted_comment") or "",
        "drafted_dm": llm_raw.get("drafted_dm") or "",
    }


@app.put("/api/posts/{post_id}/drafts")
async def save_post_drafts(post_id: int, payload: DraftUpdateRequest) -> dict[str, Any]:
    """Save user edits to the suggested LinkedIn comment and DM for a post."""
    saved = await _save_post_drafts(
        post_id,
        drafted_comment=payload.drafted_comment,
        drafted_dm=payload.drafted_dm,
    )
    await write_audit_log_async("INFO", "api", f"Saved edited comment/DM draft for post #{post_id}.")
    return {"status": "ok", **saved}


@app.post("/api/posts/{post_id}/outreach", response_model=TriggerResponse)
async def trigger_post_outreach(
    post_id: int,
    payload: Optional[OutreachExecuteRequest] = None,
) -> TriggerResponse:
    """Enqueue execute_outreach for a specific post (respects ENABLE_LINKEDIN_ACTIONS)."""
    if not is_feature_enabled("ENABLE_LINKEDIN_ACTIONS", False):
        raise HTTPException(
            status_code=400,
            detail="Sending is OFF (Safe Mode). Turn Sending ON first.",
        )
    identity_name = get_active_identity_name()
    cookie_path = SESSIONS_COOKIE_DIR / f"{identity_name}.cookies.json"
    if not cookie_path.exists():
        raise HTTPException(
            status_code=400,
            detail="LinkedIn is not connected. Open Setup -> Your LinkedIn Account -> Connect / Switch Account to sign in first.",
        )
    try:
        comment_override = payload.comment_override if payload else None
        dm_override = payload.dm_override if payload else None
        if comment_override is not None or dm_override is not None:
            await _save_post_drafts(post_id, drafted_comment=comment_override, drafted_dm=dm_override)
        res = execute_outreach.delay(post_id, comment_override=comment_override, dm_override=dm_override)
        return TriggerResponse(status="enqueued", task_id=str(res.id))
    except HTTPException:
        raise
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Manual outreach failed for {post_id}: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/webhook/apify", response_model=TriggerResponse)
async def webhook_apify(payload: ApifyWebhookPayload) -> TriggerResponse:
    """Receive Apify run-completion webhooks and enqueue watch_for_posts on new results."""
    try:
        has_new_results = (payload.new_results or 0) > 0 or payload.eventType in {
            "ACTOR.RUN.SUCCEEDED",
            "ACTOR.RUN.TIMED_OUT",
        }
        if has_new_results:
            async_result = watch_for_posts.delay()
            return TriggerResponse(
                status="enqueued",
                task_id=str(async_result.id),
                detail="watch_for_posts enqueued from Apify webhook",
            )
        return TriggerResponse(status="ignored", detail="No new results indicated")
    except Exception as exc:
        await write_audit_log_async(
            "ERROR",
            "api",
            f"Apify webhook error: {exc}",
            meta={"payload": payload.model_dump()},
        )
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def _ensure_draft_access(user: dict[str, Any], draft: Optional[dict[str, Any]], draft_id: int) -> dict[str, Any]:
    if not draft:
        raise HTTPException(status_code=404, detail=f"Post draft #{draft_id} not found")
    if str(user.get("role") or "") != "admin" and draft.get("created_by_user_id") != user.get("id"):
        raise HTTPException(status_code=403, detail="You can only view or manage your own job posts.")
    return draft


@app.post("/api/social-posts/plan")
async def api_plan_social_post(request: Request, payload: PostPlanRequest) -> dict[str, Any]:
    """Generate hooks + HR LinkedIn draft, run Humanizer V3 & QA gate, and store for approval."""
    user = _current_user(request)
    try:
        draft = await plan_and_humanize_post(
            prompt=payload.prompt,
            pillar=payload.pillar,
            goal=payload.goal,
            target_chars=payload.target_chars,
            source_channel=payload.source_channel,
            with_image=payload.with_image,
            created_by_user_id=int(user["id"]),
            auto_publish=False,
            allow_text_fallback=True,
        )
        return {"status": "ok", "draft": draft}
    except Exception as exc:
        await write_audit_log_async("ERROR", "post_studio", f"Post plan failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/social-posts/{draft_id}/select-hook")
async def api_select_social_hook(request: Request, draft_id: int, hook_index: int = Query(..., ge=0)) -> dict[str, Any]:
    """Switch the opening hook on a draft and log choice into Harness Memory."""
    user = _current_user(request)
    _ensure_draft_access(user, await get_post_draft(draft_id), draft_id)
    try:
        draft = await select_post_hook(draft_id, hook_index)
        return {"status": "ok", "draft": draft}
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.put("/api/social-posts/{draft_id}")
async def api_update_social_post(request: Request, draft_id: int, payload: PostDraftUpdateRequest) -> dict[str, Any]:
    """Save edited post caption and re-run QA checks."""
    user = _current_user(request)
    _ensure_draft_access(user, await get_post_draft(draft_id), draft_id)
    try:
        draft = await update_post_draft(draft_id, payload.draft_text)
        return {"status": "ok", "draft": draft}
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/social-posts/{draft_id}/image")
async def api_get_social_post_image(request: Request, draft_id: int) -> FileResponse:
    """Serve the composed candidate poster PNG/JPG for a Post Studio draft."""
    user = _current_user(request)
    draft = _ensure_draft_access(user, await get_post_draft(draft_id), draft_id)
    if not draft.get("image_path"):
        raise HTTPException(status_code=404, detail="Poster image not found for this draft")
    img_path = Path(str(draft["image_path"]))
    if not img_path.exists() or not img_path.is_file():
        raise HTTPException(status_code=404, detail="Poster image file missing on disk")
    media_type = "image/jpeg" if img_path.suffix.lower() in {".jpg", ".jpeg"} else "image/png"
    return FileResponse(path=str(img_path), media_type=media_type)


@app.post("/api/social-posts/{draft_id}/regen-image")
async def api_regen_social_post_image(request: Request, draft_id: int) -> dict[str, Any]:
    """Reject prior poster candidate and enqueue a fresh image generation job."""
    user = _current_user(request)
    _ensure_draft_access(user, await get_post_draft(draft_id), draft_id)
    try:
        draft = await regenerate_draft_image(draft_id)
        return {"status": "queued", "draft": draft}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/social-posts/{draft_id}/approve")
async def api_approve_social_post(
    request: Request,
    draft_id: int,
    payload: Optional[PostApproveRequest] = None,
) -> dict[str, Any]:
    """Approve draft once and fan out LinkedIn publish (TL personal + centralized mirror, zero extra generation)."""
    user = _current_user(request)
    existing = _ensure_draft_access(user, await get_post_draft(draft_id), draft_id)
    if existing.get("with_image"):
        img_st = existing.get("image_status")
        img_path = str(existing.get("image_path") or "").strip()
        if existing.get("status") == "generating_image" or img_st in {"queued", "generating"}:
            raise HTTPException(status_code=409, detail="Poster image is still generating. Please wait for preview.")
        if (img_st != "ready" or not img_path or not Path(img_path).exists()) and not bool(existing.get("allow_text_fallback", True)):
            raise HTTPException(
                status_code=400,
                detail="Poster image failed or is missing. Click Regen Image before approving.",
            )

    override = payload.approved_text if payload else None
    publish_now = payload.publish_now if payload else True
    posting_on = is_feature_enabled("ENABLE_LINKEDIN_POSTING", default=False)
    try:
        draft = await approve_and_dispatch_post(
            draft_id,
            approved_text=override,
            actor_user_id=int(user["id"]),
            publish_now=bool(publish_now and posting_on),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    pubs = draft.get("publications") or []
    return {
        "status": "approved",
        "task_id": str(pubs[0]["id"]) if pubs else None,
        "publications": pubs,
        "posting_enabled": posting_on,
        "draft": draft,
    }


@app.post("/api/social-posts/{draft_id}/cancel")
async def api_cancel_social_post(request: Request, draft_id: int) -> dict[str, str]:
    user = _current_user(request)
    _ensure_draft_access(user, await get_post_draft(draft_id), draft_id)
    async with get_async_session() as session:
        await session.execute(
            text("UPDATE post_drafts SET status = 'cancelled', updated_at = NOW() WHERE id = :id"),
            {"id": draft_id},
        )
    return {"status": "cancelled"}


@app.get("/api/social-posts/memory")
async def api_get_social_memory(request: Request) -> dict[str, Any]:
    _require_admin(request)
    return get_memory_snapshot()


@app.put("/api/social-posts/memory")
async def api_save_social_memory(request: Request, payload: VoiceMemorySaveRequest) -> dict[str, Any]:
    _require_admin(request)
    return save_voice_and_story(voice_profile=payload.voice_profile, story_bank=payload.story_bank)


@app.post("/api/social-posts/memory/rule")
async def api_decide_rubric_rule(request: Request, payload: RubricRuleDecisionRequest) -> dict[str, Any]:
    _require_admin(request)
    try:
        return decide_rubric_proposal(payload.proposal_id, payload.approve)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


# ── Team Lead RBAC, Automated JD Mail Ingestion & Real Analytics ─────────────────


@app.get("/api/users")
async def api_list_users(request: Request) -> dict[str, Any]:
    _require_admin(request)
    users = await list_users()
    for u in users:
        ident = str(u.get("linkedin_identity_name") or "")
        u["cookie_connected"] = bool(ident and (SESSIONS_COOKIE_DIR / f"{ident}.cookies.json").exists())
    return {"users": users}


@app.post("/api/users")
async def api_create_user(request: Request, payload: UserCreateRequest) -> dict[str, Any]:
    _require_admin(request)
    try:
        user = await create_user(
            email=payload.email,
            full_name=payload.full_name,
            password=payload.password,
            role=payload.role,
        )
        await write_audit_log_async("INFO", "rbac", f"Created {user['role']} user '{user['email']}' ({user['linkedin_identity_name']}).")
        return {"status": "created", "user": user}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.patch("/api/users/{user_id}")
async def api_update_user(request: Request, user_id: int, payload: UserUpdateRequest) -> dict[str, Any]:
    _require_admin(request)
    try:
        user = await update_user(
            user_id,
            full_name=payload.full_name,
            password=payload.password,
            is_active=payload.is_active,
        )
        if not user:
            raise HTTPException(status_code=404, detail=f"User #{user_id} not found")
        return {"status": "updated", "user": user}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/mail/config")
async def api_get_mail_config(request: Request) -> dict[str, Any]:
    _require_admin(request)
    return {"config": get_mail_config(mask_secret=True)}


@app.put("/api/mail/config")
async def api_update_mail_config(request: Request, payload: MailConfigUpdateRequest) -> dict[str, Any]:
    _require_admin(request)
    updates = payload.model_dump(exclude_none=True)
    cfg = save_mail_config(updates)
    await write_audit_log_async("INFO", "jd_mail", f"Updated IMAP JD mailbox config (enabled={cfg.get('enabled')}, host={cfg.get('imap_host')}).")
    return {"status": "saved", "config": get_mail_config(mask_secret=True)}


@app.post("/api/mail/test-connection")
async def api_test_mail_connection(request: Request) -> dict[str, Any]:
    _require_admin(request)
    return test_imap_connection()


@app.post("/api/mail/poll-now")
async def api_poll_mail_now(request: Request) -> dict[str, Any]:
    _require_admin(request)
    try:
        task = poll_jd_inbox.delay(force=True)
        return {"status": "queued", "task_id": str(task.id)}
    except Exception:
        res = await poll_jd_mailbox_once(force=True)
        return res


@app.post("/api/mail/ingest-test")
async def api_ingest_mail_test(request: Request, payload: MailIngestTestRequest) -> dict[str, Any]:
    """Simulate/ingest one email directly into the live JD classification, dedupe, and auto-post pipeline."""
    _require_admin(request)
    return await ingest_single_email_payload(
        sender_name=payload.sender_name,
        sender_email=payload.sender_email,
        subject=payload.subject,
        raw_body=payload.body,
        rfc_message_id=payload.message_id,
    )


@app.get("/api/jd-emails")
async def api_list_jd_emails(request: Request, limit: int = Query(50, ge=1, le=200)) -> dict[str, Any]:
    _require_admin(request)
    async with get_async_session() as session:
        res = await session.execute(
            text(
                """
                SELECT e.id, e.rfc_message_id AS message_id, e.sender_name, e.sender_email, e.subject,
                       e.received_at, e.is_jd_email AS is_jd,
                       (e.parsed_jd_json->>'reason') AS classification_reason,
                       (e.dedupe_status = 'duplicate_jd') AS is_duplicate,
                       e.dedupe_status, e.duplicate_of_email_id, e.pipeline_status,
                       e.draft_id AS post_draft_id, e.error AS error_message, e.created_at,
                       d.status AS draft_status, d.published_url AS linkedin_post_url,
                       (d.image_status = 'fallback_text' OR EXISTS (
                           SELECT 1 FROM post_publications pp WHERE pp.draft_id = d.id AND pp.used_text_fallback = TRUE
                       )) AS used_text_fallback
                FROM jd_emails e
                LEFT JOIN post_drafts d ON d.id = e.draft_id
                ORDER BY e.id DESC
                LIMIT :limit
                """
            ),
            {"limit": limit},
        )
        rows = []
        for r in res.mappings().all():
            item = dict(r)
            for k in ("received_at", "created_at"):
                if item.get(k):
                    item[k] = item[k].isoformat()
            rows.append(item)
    return {"emails": rows}


@app.get("/api/analytics/jobs-dashboard")
async def api_jobs_analytics_dashboard(request: Request) -> dict[str, Any]:
    """Live zero-mock analytics for Admin (all mail + TL activity) or Team Lead (own posts only)."""
    user = _current_user(request)
    is_admin = str(user.get("role") or "") == "admin"
    uid = int(user["id"])

    async with get_async_session() as session:
        mail_metrics: dict[str, int] = {
            "total_received": 0,
            "jd_detected": 0,
            "non_jd_ignored": 0,
            "duplicates_skipped": 0,
            "posted_total": 0,
            "posted_with_image": 0,
            "posted_text_fallback": 0,
            "remaining_queue": 0,
            "failed_count": 0,
        }
        recent_emails: list[dict[str, Any]] = []
        tl_summary: list[dict[str, Any]] = []

        if is_admin:
            m_res = await session.execute(
                text(
                    """
                    SELECT
                        COUNT(*) AS total_received,
                        COUNT(*) FILTER (WHERE is_jd_email = TRUE) AS jd_detected,
                        COUNT(*) FILTER (WHERE is_jd_email = FALSE) AS non_jd_ignored,
                        COUNT(*) FILTER (WHERE dedupe_status = 'duplicate_jd') AS duplicates_skipped,
                        COUNT(*) FILTER (WHERE pipeline_status IN ('posted', 'posted_text_fallback')) AS posted_total,
                        COUNT(*) FILTER (WHERE pipeline_status = 'posted') AS posted_with_image,
                        COUNT(*) FILTER (WHERE pipeline_status = 'posted_text_fallback') AS posted_text_fallback,
                        COUNT(*) FILTER (WHERE is_jd_email = TRUE AND dedupe_status = 'unique' AND pipeline_status IN ('ingested', 'draft_queued')) AS remaining_queue,
                        COUNT(*) FILTER (WHERE pipeline_status = 'failed') AS failed_count
                    FROM jd_emails
                    """
                )
            )
            m_row = m_res.mappings().first()
            if m_row:
                mail_metrics = {k: int(v or 0) for k, v in dict(m_row).items()}

            e_res = await session.execute(
                text(
                    """
                    SELECT e.id, e.sender_name, e.sender_email, e.subject,
                           e.received_at, e.is_jd_email AS is_jd,
                           (e.parsed_jd_json->>'reason') AS classification_reason,
                           (e.dedupe_status = 'duplicate_jd') AS is_duplicate,
                           e.dedupe_status, e.duplicate_of_email_id, e.pipeline_status,
                           e.draft_id AS post_draft_id, e.error AS error_message, e.created_at,
                           d.status AS draft_status, d.published_url AS linkedin_post_url, d.published_at,
                           (d.image_status = 'fallback_text' OR EXISTS (
                               SELECT 1 FROM post_publications pp WHERE pp.draft_id = d.id AND pp.used_text_fallback = TRUE
                           )) AS used_text_fallback
                    FROM jd_emails e
                    LEFT JOIN post_drafts d ON d.id = e.draft_id
                    ORDER BY e.id DESC
                    LIMIT 50
                    """
                )
            )
            for r in e_res.mappings().all():
                item = dict(r)
                for k in ("received_at", "created_at", "published_at"):
                    if item.get(k):
                        item[k] = item[k].isoformat()
                recent_emails.append(item)

            tl_res = await session.execute(
                text(
                    """
                    SELECT u.id, u.full_name, u.email, u.role, u.linkedin_identity_name, u.is_active,
                           COUNT(DISTINCT d.id) AS drafts_created,
                           COUNT(DISTINCT p.id) FILTER (WHERE p.status = 'published') AS published_count,
                           COUNT(DISTINCT p.id) FILTER (WHERE p.status = 'failed') AS failed_count,
                           MAX(p.published_at) AS last_posted_at
                    FROM users u
                    LEFT JOIN post_drafts d ON d.created_by_user_id = u.id
                    LEFT JOIN post_publications p ON p.draft_id = d.id
                        AND (p.owner_user_id = u.id OR (u.role = 'admin' AND p.is_central_mirror = TRUE))
                    GROUP BY u.id
                    ORDER BY u.id ASC
                    """
                )
            )
            for r in tl_res.mappings().all():
                item = dict(r)
                item["cookie_connected"] = bool(
                    item.get("linkedin_identity_name")
                    and (SESSIONS_COOKIE_DIR / f"{item['linkedin_identity_name']}.cookies.json").exists()
                )
                if item.get("last_posted_at"):
                    item["last_posted_at"] = item["last_posted_at"].isoformat()
                tl_summary.append(item)

        pub_where = "" if is_admin else "WHERE d.created_by_user_id = :uid"
        pub_params = {} if is_admin else {"uid": uid}
        p_res = await session.execute(
            text(
                f"""
                SELECT
                    COUNT(DISTINCT d.id) AS total_drafts,
                    COUNT(DISTINCT d.id) FILTER (WHERE d.status = 'published') AS drafts_published,
                    COUNT(DISTINCT d.id) FILTER (WHERE d.status IN ('awaiting_approval', 'generating_image', 'approved', 'publishing')) AS drafts_pending,
                    COUNT(DISTINCT d.id) FILTER (WHERE d.status = 'failed') AS drafts_failed,
                    COUNT(DISTINCT d.id) FILTER (WHERE d.status = 'published' AND (d.image_status = 'fallback_text' OR p.used_text_fallback = TRUE)) AS drafts_text_fallback,
                    COUNT(p.id) AS total_dispatches,
                    COUNT(p.id) FILTER (WHERE p.status = 'published') AS dispatches_published,
                    COUNT(p.id) FILTER (WHERE p.status = 'queued') AS dispatches_queued,
                    COUNT(p.id) FILTER (WHERE p.status = 'failed') AS dispatches_failed
                FROM post_drafts d
                LEFT JOIN post_publications p ON p.draft_id = d.id
                {pub_where}
                """
            ),
            pub_params,
        )
        p_row = p_res.mappings().first()
        post_metrics = {k: int(v or 0) for k, v in dict(p_row).items()} if p_row else {}

        tl_where = "" if is_admin else "WHERE d.created_by_user_id = :uid"
        act_res = await session.execute(
            text(
                f"""
                SELECT p.id, p.draft_id AS post_draft_id, p.target_identity AS target_identity_name,
                       p.is_central_mirror, p.status, p.used_text_fallback,
                       p.published_url AS linkedin_post_url, p.error AS error_message,
                       p.published_at, p.queued_at AS created_at,
                       d.pillar, d.source_channel, d.user_prompt, d.image_status, d.created_by_user_id,
                       COALESCE(u.full_name, CASE WHEN d.source_channel IN ('email', 'email_jd') THEN COALESCE(e.sender_name, 'Mail Auto-Post') ELSE 'System' END) AS actor_name,
                       u.role AS actor_role,
                       e.sender_name AS mail_sender_name, e.sender_email AS mail_sender_email, e.subject AS mail_subject
                FROM post_publications p
                JOIN post_drafts d ON d.id = p.draft_id
                LEFT JOIN users u ON u.id = d.created_by_user_id
                LEFT JOIN jd_emails e ON e.id = d.jd_email_id
                {tl_where}
                ORDER BY COALESCE(p.published_at, p.queued_at) DESC, p.id DESC
                LIMIT 60
                """
            ),
            pub_params,
        )
        timeline = []
        for r in act_res.mappings().all():
            item = dict(r)
            for k in ("published_at", "created_at"):
                if item.get(k):
                    item[k] = item[k].isoformat()
            timeline.append(item)

        day_res = await session.execute(
            text(
                f"""
                SELECT to_char(COALESCE(p.published_at, d.created_at) AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD') AS day,
                       COUNT(DISTINCT d.id) AS total_posts,
                       COUNT(DISTINCT d.id) FILTER (WHERE d.status = 'published') AS published_posts,
                       COUNT(DISTINCT d.id) FILTER (WHERE d.status = 'published' AND (d.image_status = 'fallback_text' OR p.used_text_fallback = TRUE)) AS fallback_posts
                FROM post_drafts d
                LEFT JOIN post_publications p ON p.draft_id = d.id
                {tl_where}
                GROUP BY 1
                ORDER BY 1 DESC
                LIMIT 14
                """
            ),
            pub_params,
        )
        daily_posts = [dict(r) for r in day_res.mappings().all()]

    return {
        "role": user.get("role"),
        "app_edition": os.getenv("APP_EDITION", "full").strip().lower() or "full",
        "mail_metrics": mail_metrics if is_admin else None,
        "post_metrics": post_metrics,
        "daily_posts": list(reversed(daily_posts)),
        "tl_summary": tl_summary if is_admin else [],
        "recent_emails": recent_emails if is_admin else [],
        "timeline": timeline,
    }


def _chatgpt_worker_url() -> str:
    return os.getenv("CHATGPT_WORKER_URL", "http://chatgpt_worker:8100").strip().rstrip("/")


@app.get("/api/chatgpt/status")
async def api_chatgpt_status() -> dict[str, Any]:
    """Return ChatGPT worker daemon health, image rate budget, and recent job summary."""
    worker_health: dict[str, Any] = {"ok": False, "browser_alive": False, "session_state": "unreachable"}
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(f"{_chatgpt_worker_url()}/health")
            if resp.status_code < 500:
                worker_health = resp.json()
    except Exception as exc:
        worker_health["last_error"] = str(exc)

    return {
        "worker": worker_health,
        "rate": get_image_rate_status(),
        "jobs": await get_image_jobs_summary(),
    }


@app.post("/api/chatgpt/check")
async def api_chatgpt_check() -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=40.0) as client:
            resp = await client.post(f"{_chatgpt_worker_url()}/session/check")
            resp.raise_for_status()
            return resp.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"ChatGPT worker check failed: {exc}") from exc


@app.post("/api/chatgpt/connect")
async def api_chatgpt_connect(payload: ChatGPTCookiesConnectRequest) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=45.0) as client:
            resp = await client.post(
                f"{_chatgpt_worker_url()}/session/cookies",
                json={"cookies_json": payload.cookies_json},
            )
            data = resp.json() if resp.content else {}
            if resp.status_code >= 400:
                raise HTTPException(status_code=resp.status_code, detail=data.get("detail") or "Cookie import failed")
            return data
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"ChatGPT worker connect failed: {exc}") from exc


@app.post("/api/chatgpt/reset")
async def api_chatgpt_reset() -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(f"{_chatgpt_worker_url()}/session/reset")
            resp.raise_for_status()
            return resp.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"ChatGPT worker reset failed: {exc}") from exc


@app.post("/api/chatgpt/open-browser")
async def api_chatgpt_open_browser() -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=45.0) as client:
            resp = await client.post(f"{_chatgpt_worker_url()}/session/open")
            resp.raise_for_status()
            return resp.json()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Could not open ChatGPT browser window: {exc}") from exc


@app.post("/api/chatgpt/login")
async def api_chatgpt_login(payload: ChatGPTPasswordLoginRequest) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=90.0) as client:
            resp = await client.post(
                f"{_chatgpt_worker_url()}/session/login",
                json={"email": payload.email, "password": payload.password},
            )
            data = resp.json() if resp.content else {}
            if resp.status_code >= 400:
                raise HTTPException(status_code=resp.status_code, detail=data.get("detail") or "ChatGPT sign-in failed")
            return data
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"ChatGPT login failed: {exc}") from exc


@app.post("/api/chatgpt/login-code")
async def api_chatgpt_login_code(payload: ChatGPTVerifyCodeRequest) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.post(
                f"{_chatgpt_worker_url()}/session/login-code",
                json={"code": payload.code},
            )
            data = resp.json() if resp.content else {}
            if resp.status_code >= 400:
                raise HTTPException(status_code=resp.status_code, detail=data.get("detail") or "Verification failed")
            return data
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"ChatGPT code verification failed: {exc}") from exc


@app.post("/api/image-provider")
async def api_switch_image_provider(request: Request, payload: ImageProviderSwitchRequest) -> dict[str, Any]:
    """Switch active image provider or trigger rollback kill-switch without code deployment."""
    _require_admin(request)
    if payload.provider_name is not None:
        set_active_image_provider(payload.provider_name)
        _upsert_env_key("IMAGE_PROVIDER", payload.provider_name)
    if payload.enabled is not None:
        set_feature_flag("ENABLE_IMAGE_PROVIDER", payload.enabled)
        _upsert_env_key("ENABLE_IMAGE_PROVIDER", "true" if payload.enabled else "false")
        if not payload.enabled:
            async with get_async_session() as session:
                await session.execute(
                    text(
                        "UPDATE image_generation_jobs SET status = 'ARCHIVED', "
                        "error = 'Provider disabled via rollback switch', updated_at = NOW() "
                        "WHERE status IN ('QUEUED', 'RUNNING')"
                    )
                )
    return {
        "status": "ok",
        "provider_name": get_active_image_provider(),
        "provider_enabled": is_image_provider_enabled(),
    }


@app.get("/api/whatsapp/status")
async def api_whatsapp_status() -> dict[str, Any]:
    st = await wa_proxy_get("/status")
    st["whitelist"] = get_allowed_whatsapp_phones()
    return st


@app.get("/api/whatsapp/qr")
async def api_whatsapp_qr() -> dict[str, Any]:
    return await wa_proxy_get("/qr")


@app.post("/api/whatsapp/pairing-code")
async def api_whatsapp_pairing_code(payload: WhatsAppPairingRequest) -> dict[str, Any]:
    try:
        return await wa_proxy_post("/pairing-code", {"phone": normalize_wa_phone(payload.phone)})
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/whatsapp/reset")
async def api_whatsapp_reset() -> dict[str, Any]:
    try:
        return await wa_proxy_post("/reset", {})
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.put("/api/whatsapp/whitelist")
async def api_whatsapp_whitelist(payload: WhatsAppWhitelistRequest) -> dict[str, Any]:
    phones = set_allowed_whatsapp_phones(payload.phones)
    _upsert_env_key("ALLOWED_WHATSAPP_PHONES", ",".join(phones))
    await write_audit_log_async("INFO", "whatsapp_bot", f"Updated WhatsApp whitelist ({len(phones)} numbers)")
    return {"status": "ok", "whitelist": phones}


@app.post("/api/whatsapp/test-send")
async def api_whatsapp_test_send(payload: WhatsAppTestSendRequest) -> dict[str, Any]:
    norm = normalize_wa_phone(payload.phone)
    ok = await send_whatsapp_reply(payload.message, phone=norm)
    if not ok:
        raise HTTPException(status_code=502, detail="WhatsApp Bot is not connected yet.")
    return {"status": "sent", "phone": norm}


@app.post("/webhook/whatsapp")
async def webhook_whatsapp(request: Request, payload: WhatsAppIncomingPayload) -> dict[str, Any]:
    """Receive incoming WhatsApp messages forwarded from internal Baileys container."""
    supplied = request.headers.get("X-WhatsApp-Secret", "")
    expected = whatsapp_webhook_secret()
    if not hmac.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="Unauthorized WhatsApp webhook")
    return await handle_whatsapp_incoming(payload.model_dump())


@app.post("/webhook/telegram", response_model=TriggerResponse)
async def webhook_telegram(payload: TelegramUpdatePayload) -> TriggerResponse:
    """Receive Telegram bot webhook updates and route authorized commands."""
    try:
        await handle_telegram_update(payload.model_dump())
        return TriggerResponse(status="received", detail=f"update_id={payload.update_id}")
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Telegram webhook error: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/trigger/watcher", response_model=TriggerResponse)
async def trigger_watcher() -> TriggerResponse:
    """Manually enqueue watch_for_posts."""
    try:
        async_result = watch_for_posts.delay()
        return TriggerResponse(status="enqueued", task_id=str(async_result.id))
    except Exception as exc:
        await write_audit_log_async("ERROR", "api", f"Manual watcher trigger failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/free-lab/state")
async def get_free_lab_state() -> dict[str, Any]:
    """Return current sandboxed StealthBrowser scraping test results from Redis."""
    return load_free_lab_state()


@app.post("/api/free-lab/run")
async def run_free_lab(request: Request, payload: FreeLabRunRequest) -> dict[str, Any]:
    """Enqueue an isolated StealthBrowser scrape test without touching Apify or PostgreSQL."""
    _require_admin(request)
    kind = "profile" if payload.action == "profile" else "search"
    try:
        chosen_identity, _ = pick_healthy_scraper_identity(
            kind=kind,
            respect_schedule=False,
            enforce_quota=False,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    current = load_free_lab_state()
    cur_job = current.get("job") or {}
    if cur_job.get("status") in {"queued", "running"}:
        raise HTTPException(
            status_code=409,
            detail=f"A Free Lab test ({cur_job.get('action') or 'task'}) is already running. Wait for it to finish.",
        )

    params: dict[str, Any] = {}
    if payload.action == "posts":
        if not payload.query.strip():
            raise HTTPException(status_code=400, detail="Enter a post search query (e.g. hiring react developer).")
        params = {
            "query": payload.query.strip(),
            "sort_by": payload.sort_by,
            "max_results": payload.max_results,
            "expand_more": payload.expand_more,
        }
    elif payload.action == "people":
        if not payload.query.strip():
            raise HTTPException(status_code=400, detail="Enter people search keywords (e.g. HR Manager Mumbai).")
        params = {
            "keywords": payload.query.strip(),
            "max_results": min(payload.max_results, 10),
        }
    elif payload.action == "profile":
        if not payload.profile_url.strip() or "/in/" not in payload.profile_url:
            raise HTTPException(status_code=400, detail="Enter a valid LinkedIn /in/... profile URL.")
        params = {"profile_url": payload.profile_url.strip()}

    run_id = uuid.uuid4().hex[:10]
    from datetime import datetime, timezone

    current["job"] = {
        "run_id": run_id,
        "action": payload.action,
        "status": "queued",
        "message": f"Queued free {payload.action} test (takes ~20–60s due to LinkedIn stealth pacing)...",
        "error": "",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "finished_at": "",
    }
    save_free_lab_state(current)
    task = run_free_lab_task.delay(run_id, payload.action, params)
    return {"status": "queued", "run_id": run_id, "task_id": str(task.id)}


@app.post("/api/free-lab/clear")
async def clear_free_lab() -> dict[str, str]:
    """Clear stored sandbox test results from Redis."""
    clear_free_lab_state()
    return {"status": "cleared"}


@app.post("/api/free-lab/score-post")
async def score_free_lab_post(payload: FreeLabScoreRequest) -> dict[str, Any]:
    """Preview B2B buyer-intent score (0-100) + company email waterfall without touching PostgreSQL."""
    scored = await score_post_preview(
        post_text=payload.post_text,
        author_name=payload.author_name,
        author_headline=payload.author_headline,
        post_age=payload.post_age,
        use_llm=True,
    )
    waterfall = await enrich_company_email_waterfall(
        company_name=payload.company,
        author_name=payload.author_name,
        post_text=payload.post_text,
        external_links=payload.external_links,
    )
    return {
        "scoring": scored,
        "email_waterfall": waterfall,
    }


@app.put("/api/leads/{post_id}/follow-up")
async def update_lead_follow_up(post_id: int, payload: LeadFollowUpUpdateRequest) -> dict[str, Any]:
    """Update human follow-up status and notes for a discovered lead."""
    async with get_async_session() as session:
        row = (
            await session.execute(
                text(
                    "UPDATE posts SET follow_up_status = :st, follow_up_notes = :notes, updated_at = NOW() "
                    "WHERE id = :pid RETURNING id, follow_up_status"
                ),
                {"st": payload.follow_up_status, "notes": payload.follow_up_notes, "pid": post_id},
            )
        ).first()
    if row is None:
        raise HTTPException(status_code=404, detail="Lead post not found.")
    return {"status": "ok", "post_id": int(row[0]), "follow_up_status": str(row[1])}


@app.get("/api/leads/smart-queries")
async def get_smart_search_queries(syntax: str = Query("plain", pattern="^(plain|boolean)$")) -> dict[str, Any]:
    """Generate buying-intent queries dynamically enriched from qualified posts."""
    async with get_async_session() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT p.post_text FROM posts p "
                    "JOIN analyses a ON a.post_id = p.id "
                    "WHERE a.priority IN ('HOT', 'WARM') ORDER BY p.id DESC LIMIT 10"
                )
            )
        ).scalars().all()
    queries = generate_smart_search_queries(
        qualified_posts_texts=[str(t) for t in rows],
        include_locations=True,
        max_queries=18,
        syntax=syntax,
    )
    return {"syntax": syntax, "queries": queries}


@app.get("/api/hr-catalogue")
async def api_get_hr_catalogue() -> dict[str, Any]:
    """Return configurable HR service catalogue, keyword libraries, and negative filters."""
    return load_hr_catalogue()


@app.put("/api/hr-catalogue")
async def api_update_hr_catalogue(payload: HRCatalogueUpdateRequest) -> dict[str, Any]:
    """Update HR service catalogue or keyword/negative-filter lists."""
    updates = payload.model_dump(exclude_none=True)
    updated = save_hr_catalogue(updates)
    await write_audit_log_async("INFO", "api", "Updated configurable HR service catalogue / keyword rules.")
    return updated


@app.get("/api/scraper/config")
async def api_get_scraper_config() -> dict[str, Any]:
    """Return scraper provider, identity isolation, proxy guard, and quota telemetry."""
    return get_scraper_health_snapshot()


@app.put("/api/scraper/config")
async def api_update_scraper_config(request: Request, payload: ScraperConfigUpdateRequest) -> dict[str, Any]:
    """Update scraper provider and Oracle Cloud safety guardrails in Redis."""
    _require_admin(request)
    updates = payload.model_dump(exclude_none=True)
    cfg = save_scraper_config(updates)
    if "provider" in updates:
        _upsert_env_key("SCRAPER_PROVIDER", str(cfg["provider"]))
    if "strict_isolation" in updates:
        _upsert_env_key("SCRAPER_STRICT_ISOLATION", "true" if cfg["strict_isolation"] else "false")
    if "require_proxy" in updates:
        _upsert_env_key("REQUIRE_SCRAPER_PROXY", "true" if cfg["require_proxy"] else "false")
    if "scraper_proxy_url" in updates:
        _upsert_env_key("SCRAPER_PROXY_URL", str(cfg["scraper_proxy_url"]))
    if "scraper_identities" in updates:
        _upsert_env_key("SCRAPER_IDENTITIES", ",".join(cfg["scraper_identities"]))
    await write_audit_log_async(
        "INFO",
        "scraper_guard",
        f"Updated scraper provider='{cfg['provider']}', strict_isolation={cfg['strict_isolation']}, require_proxy={cfg['require_proxy']}.",
    )
    return get_scraper_health_snapshot()


@app.post("/api/scraper/unlock/{identity_name}")
async def api_unlock_scraper_identity(identity_name: str) -> dict[str, Any]:
    """Manually clear a 24h circuit-breaker lock or cooldown on a scraper identity."""
    clear_scraper_lock(identity_name.strip())
    await write_audit_log_async("INFO", "scraper_guard", f"Cleared lock/cooldown for scraper '{identity_name}'.")
    return get_scraper_health_snapshot()


@app.get("/api/export")
async def export_structured_data(
    request: Request,
    dataset: str = Query("contacts", pattern="^(contacts|leads|all)$"),
    format: str = Query("csv", pattern="^(csv|xlsx|pdf|json)$"),
    q: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    record_type: Optional[str] = Query(None),
) -> Response:
    """Download real extracted Contacts and/or Leads & Posts data as CSV, Excel, PDF, or JSON."""
    _require_admin(request)
    async with get_async_session() as session:
        contacts_rows = (
            await fetch_contacts_dataset(session, query=q, record_type=record_type, limit=2000)
            if dataset in {"contacts", "all"}
            else []
        )
        leads_rows = (
            await fetch_leads_dataset(
                session, query=q, status_filter=status, record_type=record_type, limit=2000
            )
            if dataset in {"leads", "all"}
            else []
        )

    base_name = (
        "linkedin_contacts"
        if dataset == "contacts"
        else ("linkedin_leads_posts" if dataset == "leads" else "linkedin_all_data")
    )

    if format == "csv":
        if dataset == "contacts":
            data = export_csv_bytes(CONTACTS_COLUMNS, contacts_rows)
            return Response(
                content=data,
                media_type="text/csv; charset=utf-8",
                headers={"Content-Disposition": f'attachment; filename="{base_name}.csv"'},
            )
        if dataset == "leads":
            data = export_csv_bytes(LEADS_COLUMNS, leads_rows)
            return Response(
                content=data,
                media_type="text/csv; charset=utf-8",
                headers={"Content-Disposition": f'attachment; filename="{base_name}.csv"'},
            )
        data = export_csv_zip_bytes(
            [
                ("contacts_data.csv", CONTACTS_COLUMNS, contacts_rows),
                ("leads_posts_data.csv", LEADS_COLUMNS, leads_rows),
            ]
        )
        return Response(
            content=data,
            media_type="application/zip",
            headers={"Content-Disposition": 'attachment; filename="linkedin_all_data_csv.zip"'},
        )

    if format == "xlsx":
        sheets = []
        if dataset in {"contacts", "all"}:
            sheets.append(("Contacts Data", CONTACTS_COLUMNS, contacts_rows))
        if dataset in {"leads", "all"}:
            sheets.append(("Leads & Posts", LEADS_COLUMNS, leads_rows))
        data = export_xlsx_bytes(sheets)
        return Response(
            content=data,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{base_name}.xlsx"'},
        )

    if format == "pdf":
        sections = []
        if dataset in {"contacts", "all"}:
            sections.append(("Contacts Data", CONTACTS_PDF_COLUMNS, contacts_rows))
        if dataset in {"leads", "all"}:
            sections.append(("Leads & Posts Data", LEADS_PDF_COLUMNS, leads_rows))
        data = export_pdf_bytes(sections)
        return Response(
            content=data,
            media_type="application/pdf",
            headers={"Content-Disposition": f'attachment; filename="{base_name}.pdf"'},
        )

    payload: Any = (
        contacts_rows
        if dataset == "contacts"
        else (
            leads_rows
            if dataset == "leads"
            else {"contacts": contacts_rows, "leads": leads_rows}
        )
    )
    return Response(
        content=export_json_bytes(payload),
        media_type="application/json; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{base_name}.json"'},
    )


LOGIN_HTML = r"""<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Sign in — Zodiac</title>
  <link rel="icon" type="image/webp" href="/static/zodiac-logo.webp" />
  <style>
    *, *::before, *::after { box-sizing: border-box; }
    html, body {
      margin: 0;
      padding: 0;
      width: 100%;
      height: 100%;
      background: #000000;
      color: #f4f4f5;
      font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", Roboto, sans-serif;
      overflow: hidden;
      -webkit-font-smoothing: antialiased;
    }
    .stage {
      position: relative;
      width: 100vw;
      min-height: 100dvh;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 20px 16px env(safe-area-inset-bottom, 20px);
      background: #000000;
      overflow: hidden;
    }
    #z-canvas {
      position: fixed;
      inset: 0;
      width: 100%;
      height: 100%;
      z-index: 1;
      pointer-events: none;
      display: block;
    }
    .zodiac-wordmark {
      position: fixed;
      left: 50%;
      top: calc(50% + min(228px, 31dvh));
      transform: translate(-50%, 10px);
      z-index: 5;
      pointer-events: none;
      user-select: none;
      font-size: 12px;
      font-weight: 700;
      letter-spacing: 0.52em;
      padding-left: 0.52em;
      text-transform: uppercase;
      color: rgba(255, 255, 255, 0.94);
      text-shadow: 0 0 22px rgba(200, 249, 82, 0.5);
      opacity: 0;
      transition: opacity 600ms cubic-bezier(0.22, 1, 0.36, 1), transform 600ms cubic-bezier(0.22, 1, 0.36, 1);
    }
    .zodiac-wordmark.visible {
      opacity: 1;
      transform: translate(-50%, 0);
    }
    .login-card {
      position: relative;
      z-index: 10;
      width: 100%;
      max-width: 368px;
      border-radius: 24px;
      padding: 28px 26px 24px;
      background: rgba(8, 8, 10, 0.10);
      backdrop-filter: blur(1px);
      -webkit-backdrop-filter: blur(1px);
      border: 1px solid rgba(255, 255, 255, 0.18);
      box-shadow: 0 24px 64px rgba(0, 0, 0, 0.50), inset 0 1px 0 rgba(255, 255, 255, 0.22);
      animation: panel-enter 600ms cubic-bezier(0.22, 1, 0.36, 1) both;
    }
    @keyframes panel-enter {
      from { opacity: 0; transform: translateY(14px); }
      to { opacity: 1; transform: translateY(0); }
    }
    .login-brand {
      display: inline-flex;
      align-items: center;
      gap: 9px;
      margin-bottom: 18px;
      font-size: 13px;
      font-weight: 600;
      letter-spacing: -0.01em;
      color: rgba(255, 255, 255, 0.9);
    }
    .login-brand img {
      width: 24px;
      height: 24px;
      object-fit: contain;
      border-radius: 6px;
    }
    .login-title {
      margin: 0;
      font-family: Georgia, "Times New Roman", serif;
      font-size: 32px;
      font-weight: 500;
      line-height: 1.15;
      color: #ffffff;
      text-wrap: balance;
    }
    .login-sub {
      margin: 6px 0 22px;
      font-size: 13px;
      color: rgba(228, 228, 231, 0.72);
      text-wrap: pretty;
    }
    .field { margin-bottom: 14px; }
    .field label {
      display: block;
      margin-bottom: 6px;
      font-size: 11.5px;
      font-weight: 600;
      color: rgba(228, 228, 231, 0.84);
      letter-spacing: 0.02em;
    }
    .input-wrap { position: relative; }
    .field input {
      width: 100%;
      border-radius: 12px;
      border: 1px solid rgba(255, 255, 255, 0.16);
      background: rgba(0, 0, 0, 0.42);
      color: #ffffff;
      padding: 11px 13px;
      font-size: 14px;
      font-family: inherit;
      outline: none;
      transition: border-color 0.16s ease, background-color 0.16s ease, box-shadow 0.16s ease;
    }
    .field input.has-toggle { padding-right: 42px; }
    .field input::placeholder { color: rgba(161, 161, 170, 0.55); }
    .field input:focus {
      border-color: rgba(200, 249, 82, 0.65);
      background: rgba(0, 0, 0, 0.62);
      box-shadow: 0 0 0 3px rgba(200, 249, 82, 0.14);
    }
    .pw-toggle {
      position: absolute;
      right: 8px;
      top: 50%;
      transform: translateY(-50%);
      border: 0;
      background: transparent;
      color: rgba(228, 228, 231, 0.7);
      width: 30px;
      height: 30px;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      border-radius: 8px;
      cursor: pointer;
    }
    .pw-toggle:hover { color: #ffffff; background: rgba(255, 255, 255, 0.08); }
    .err-msg {
      min-height: 18px;
      margin: 2px 0 12px;
      font-size: 12.5px;
      color: #f87171;
      opacity: 0;
      transition: opacity 0.16s ease;
    }
    .err-msg.show { opacity: 1; }
    .submit-btn {
      width: 100%;
      border: 0;
      border-radius: 12px;
      padding: 12px 16px;
      font-size: 14px;
      font-weight: 700;
      font-family: inherit;
      cursor: pointer;
      background: #ffffff;
      color: #09090b;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      transition: transform 0.12s ease, opacity 0.14s ease, background-color 0.14s ease;
    }
    .submit-btn:hover { background: #e4e4e7; }
    .submit-btn:active { transform: scale(0.985); }
    .submit-btn:disabled { opacity: 0.65; cursor: not-allowed; }
    .spinner {
      width: 15px;
      height: 15px;
      border: 2px solid rgba(9, 9, 11, 0.25);
      border-top-color: #09090b;
      border-radius: 999px;
      animation: spin 0.7s linear infinite;
    }
    @keyframes spin { to { transform: rotate(360deg); } }
    @media (prefers-reduced-motion: reduce) {
      .login-card, .zodiac-wordmark, .spinner { animation: none !important; transition: none !important; }
    }
  </style>
</head>
<body>
  <main class="stage">
    <canvas id="z-canvas" aria-hidden="true"></canvas>
    <div id="zodiac-wordmark" class="zodiac-wordmark" aria-hidden="true">Zodiac</div>

    <section class="login-card" aria-label="Sign in">
      <div class="login-brand">
        <img src="/static/zodiac-logo.webp" alt="Zodiac" />
        <span>Zodiac Workspace</span>
      </div>

      <h1 class="login-title">Sign in</h1>
      <p class="login-sub">Enter your email and password to continue.</p>

      <form id="login-form" novalidate>
        <div class="field">
          <label for="login-email">Email</label>
          <div class="input-wrap">
            <input id="login-email" name="username" type="email" autocomplete="username" placeholder="name@example.com" required />
          </div>
        </div>

        <div class="field">
          <label for="login-password">Password</label>
          <div class="input-wrap">
            <input id="login-password" class="has-toggle" name="password" type="password" autocomplete="current-password" placeholder="Enter your password" required />
            <button id="pw-toggle" type="button" class="pw-toggle" aria-label="Show password">
              <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
                <path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7-10-7-10-7Z"/>
                <circle cx="12" cy="12" r="3"/>
              </svg>
            </button>
          </div>
        </div>

        <div id="login-err" class="err-msg" role="alert"></div>

        <button id="login-submit" type="submit" class="submit-btn">
          <span id="login-btn-txt">Sign in</span>
        </button>
      </form>
    </section>
  </main>

  <script>
    (function () {
      const canvas = document.getElementById('z-canvas');
      const ctx = canvas.getContext('2d');
      const wordmark = document.getElementById('zodiac-wordmark');
      const form = document.getElementById('login-form');
      const emailEl = document.getElementById('login-email');
      const passEl = document.getElementById('login-password');
      const toggleEl = document.getElementById('pw-toggle');
      const errEl = document.getElementById('login-err');
      const submitBtn = document.getElementById('login-submit');
      const btnTxt = document.getElementById('login-btn-txt');
      const reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

      let focused = false;
      let targetMorph = 0;
      let morph = 0;
      let W = 0, H = 0, DPR = 1;

      function updateTarget() {
        const hasValue = (emailEl.value.trim().length > 0) || (passEl.value.length > 0);
        targetMorph = (focused || hasValue) ? 1 : 0;
        wordmark.classList.toggle('visible', targetMorph === 1);
      }

      [emailEl, passEl].forEach(el => {
        el.addEventListener('focus', () => { focused = true; updateTarget(); });
        el.addEventListener('blur', () => {
          setTimeout(() => {
            focused = (document.activeElement === emailEl || document.activeElement === passEl);
            updateTarget();
          }, 30);
        });
        el.addEventListener('input', () => {
          errEl.textContent = '';
          errEl.classList.remove('show');
          updateTarget();
        });
      });

      toggleEl.addEventListener('click', () => {
        const isPw = passEl.type === 'password';
        passEl.type = isPw ? 'text' : 'password';
        toggleEl.setAttribute('aria-label', isPw ? 'Hide password' : 'Show password');
      });

      function resize() {
        DPR = Math.min(window.devicePixelRatio || 1, 2);
        W = window.innerWidth;
        H = window.innerHeight;
        canvas.width = Math.floor(W * DPR);
        canvas.height = Math.floor(H * DPR);
        ctx.setTransform(DPR, 0, 0, DPR, 0, 0);
      }
      window.addEventListener('resize', resize);
      resize();

      const TOTAL = 30;
      const strands = Array.from({ length: TOTAL }, (_, i) => {
        const seed = Math.sin((i + 1) * 12.9898) * 43758.5453;
        const r = seed - Math.floor(seed);
        return {
          idx: i,
          rand: r,
          speed: 0.35 + r * 0.45,
          phase: i * 0.24 + r * 2.0,
          lime: i % 5 === 1,
          width: 0.65 + (i % 6) * 0.18,
        };
      });

      function lerp(a, b, t) { return a + (b - a) * t; }

      function getFlowCurve(s, t) {
        const i = s.idx;
        const side = (i % 2 === 0) ? 1 : -1;
        const spread = (i - TOTAL * 0.5) / (TOTAL * 0.5);
        const drift = Math.sin(t * s.speed + s.phase) * 44;
        const drift2 = Math.cos(t * s.speed * 0.72 + s.phase) * 48;
        const cx = W * 0.5;
        const cy = H * 0.5;
        const arch = (1 - Math.abs(spread) * 0.4) * H * 0.38 * side;
        if (side > 0) {
          return [
            -W * 0.16, cy + spread * H * 0.62 + drift,
            cx - W * 0.14, cy - arch - drift2,
            cx + W * 0.16, cy + arch + drift,
            W * 1.16, cy - spread * H * 0.58 - drift2,
          ];
        }
        return [
          W * 1.16, cy + spread * H * 0.56 - drift,
          cx + W * 0.14, cy + arch + drift2,
          cx - W * 0.16, cy - arch - drift,
          -W * 0.16, cy - spread * H * 0.60 + drift2,
        ];
      }

      function getZCurve(s, t) {
        const i = s.idx;
        const cx = W * 0.5;
        const cy = H * 0.48;
        const zw = Math.min(430, W * 0.76);
        const zh = Math.min(400, H * 0.56);
        const lx = cx - zw * 0.48;
        const rx = cx + zw * 0.48;
        const ty = cy - zh * 0.44;
        const by = cy + zh * 0.44;
        const wave = Math.sin(t * 1.15 + s.phase) * 4.0;

        if (i < 10) {
          // Top bar of Z
          const f = (i - 4.5) / 4.5;
          const off = f * 13;
          return [
            lx - Math.abs(f) * 8, ty + off,
            lerp(lx, rx, 0.34), ty + off * 0.7 - wave,
            lerp(lx, rx, 0.66), ty + off * 0.7 + wave,
            rx + Math.abs(f) * 6, ty + off * 0.9,
          ];
        }
        if (i < 20) {
          // Sweeping diagonal of Z
          const j = i - 10;
          const f = (j - 4.5) / 4.5;
          const off = f * 15;
          return [
            rx + off * 0.7, ty + off * 0.2,
            cx + zw * 0.18 + off * 1.15 + wave, cy - zh * 0.14,
            cx - zw * 0.18 + off * 1.15 - wave, cy + zh * 0.14,
            lx + off * 0.7, by - off * 0.2,
          ];
        }
        // Bottom bar of Z
        const k = i - 20;
        const f = (k - 4.5) / 4.5;
        const off = f * 13;
        return [
          lx - Math.abs(f) * 6, by + off * 0.9,
          lerp(lx, rx, 0.34), by + off * 0.7 + wave,
          lerp(lx, rx, 0.66), by + off * 0.7 - wave,
          rx + Math.abs(f) * 8, by + off,
        ];
      }

      function frame(now) {
        const t = reduced ? 0 : now * 0.001;
        if (reduced) {
          morph = targetMorph;
        } else {
          morph += (targetMorph - morph) * 0.055;
        }

        ctx.clearRect(0, 0, W, H);
        ctx.lineCap = 'round';

        for (let idx = 0; idx < strands.length; idx++) {
          const s = strands[idx];
          const a = getFlowCurve(s, t);
          const b = getZCurve(s, t);
          const ease = morph * morph * (3 - 2 * morph);

          const x0 = lerp(a[0], b[0], ease);
          const y0 = lerp(a[1], b[1], ease);
          const c1x = lerp(a[2], b[2], ease);
          const c1y = lerp(a[3], b[3], ease);
          const c2x = lerp(a[4], b[4], ease);
          const c2y = lerp(a[5], b[5], ease);
          const x1 = lerp(a[6], b[6], ease);
          const y1 = lerp(a[7], b[7], ease);

          const baseAlpha = lerp(0.11 + s.rand * 0.16, 0.30 + s.rand * 0.42, ease);
          ctx.lineWidth = lerp(s.width, s.width * 1.35, ease);
          ctx.strokeStyle = s.lime
            ? `rgba(200, 249, 82, ${Math.min(0.85, baseAlpha * 1.25).toFixed(3)})`
            : `rgba(244, 244, 245, ${baseAlpha.toFixed(3)})`;

          ctx.beginPath();
          ctx.moveTo(x0, y0);
          ctx.bezierCurveTo(c1x, c1y, c2x, c2y, x1, y1);
          ctx.stroke();
        }

        if (!reduced) requestAnimationFrame(frame);
      }

      if (reduced) {
        frame(0);
      } else {
        requestAnimationFrame(frame);
      }

      form.addEventListener('submit', async (e) => {
        e.preventDefault();
        const username = emailEl.value.trim();
        const password = passEl.value;
        if (!username || !password) {
          errEl.textContent = 'Enter both email and password.';
          errEl.classList.add('show');
          updateTarget();
          return;
        }
        submitBtn.disabled = true;
        btnTxt.innerHTML = '<span class="spinner" aria-hidden="true"></span> Signing in...';
        targetMorph = 1;
        wordmark.classList.add('visible');
        try {
          const res = await fetch('/api/auth/login', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ username, password }),
          });
          const data = await res.json().catch(() => ({}));
          if (!res.ok) throw new Error(data.detail || 'Invalid email or password.');
          window.location.href = '/';
        } catch (err) {
          errEl.textContent = err.message || 'Sign-in failed.';
          errEl.classList.add('show');
          submitBtn.disabled = false;
          btnTxt.textContent = 'Sign in';
        }
      });
    })();
  </script>
</body>
</html>
"""


DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>LinkedIn Lead Assistant</title>
  <link rel="icon" type="image/webp" href="/static/zodiac-logo.webp" />
  <script>
    (function () {
      try {
        var saved = localStorage.getItem('bd_theme');
        var prefersDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
        if (saved === 'dark' || (!saved && prefersDark)) {
          document.documentElement.classList.add('dark');
        }
      } catch (_) {}
    })();
  </script>
  <style>
    :root {
      --bg: #f8fafc;
      --bg-gradient: none;
      --card: #ffffff;
      --soft: #f1f5f9;
      --soft-hover: #e2e8f0;
      --border: #e2e8f0;
      --border-strong: #cbd5e1;
      --glass-border: #e2e8f0;
      --glass-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
      --glass-blur: none;
      --text: #0f172a;
      --text-secondary: #1e293b;
      --muted: #475569;
      --primary: #4d7c0f;
      --primary-hover: #3f6212;
      --primary-soft: rgba(132, 204, 22, 0.14);
      --accent: #c8f952;
      --accent-text: #4d7c0f;
      --accent2: #7c3aed;
      --accent-ink: #162409;
      --pill-query-color: #3f6212;
      --pill-query-border: rgba(101, 163, 13, 0.35);
      --pill-query-btn-bg: rgba(101, 163, 13, 0.12);
      --pill-query-btn-hover: rgba(101, 163, 13, 0.24);
      --ok-bg: #ecfdf5;
      --ok-text: #047857;
      --ok-border: #a7f3d0;
      --warn-bg: #fffbeb;
      --warn-text: #b45309;
      --warn-border: #fde68a;
      --err-bg: #fef2f2;
      --err-text: #b91c1c;
      --err-border: #fecaca;
      --shadow-sm: 0 1px 2px rgba(15, 23, 42, 0.04);
      --shadow-md: 0 4px 12px rgba(15, 23, 42, 0.06);
      --header-bg: #ffffff;
      --header-border: #e2e8f0;
      --header-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
      --brand-mark-bg: #ffffff;
      --nav-bg: #f1f5f9;
      --nav-border: #e2e8f0;
      --nav-hover: #f1f5f9;
      --nav-active-bg: #ffffff;
      --nav-active-shadow: 0 1px 2px rgba(15, 23, 42, 0.06);
      --btn-sec-bg: #ffffff;
      --btn-sec-hover: #f8fafc;
      --chip-bg: #ffffff;
      --chip-hover: #f1f5f9;
      --chip-active-bg: #0f172a;
      --chip-active-color: #ffffff;
      --subbox-bg: #f8fafc;
      --subbox-border: #e2e8f0;
      --input-bg: #ffffff;
      --input-border: #cbd5e1;
      --input-focus-bg: #ffffff;
      --th-bg: #f8fafc;
      --tr-hover: #f8fafc;
      --sheet-wrap-bg: #ffffff;
      --sheet-th-bg: #f8fafc;
      --sheet-num-bg: #f8fafc;
      --sheet-num-hover: #f1f5f9;
      --empty-dash: #cbd5e1;
      --watermark-opacity: 0.14;
      --watermark-filter: none;
    }
    html.dark {
      --bg: #09090b;
      --bg-gradient: none;
      --card: #111114;
      --soft: #18181b;
      --soft-hover: #27272a;
      --border: rgba(255, 255, 255, 0.10);
      --border-strong: rgba(255, 255, 255, 0.18);
      --glass-border: rgba(255, 255, 255, 0.10);
      --glass-shadow: 0 1px 3px rgba(0, 0, 0, 0.40);
      --text: #f4f4f5;
      --text-secondary: #e4e4e7;
      --muted: #a1a1aa;
      --primary: #c8f952;
      --primary-hover: #d7fb7a;
      --primary-soft: rgba(200, 249, 82, 0.12);
      --accent: #c8f952;
      --accent-text: #c8f952;
      --accent2: #c09cf5;
      --accent-ink: #162409;
      --pill-query-color: #d7fb7a;
      --pill-query-border: rgba(200, 249, 82, 0.30);
      --pill-query-btn-bg: rgba(200, 249, 82, 0.16);
      --pill-query-btn-hover: rgba(200, 249, 82, 0.28);
      --ok-bg: rgba(16, 185, 129, 0.14);
      --ok-text: #34d399;
      --ok-border: rgba(16, 185, 129, 0.32);
      --warn-bg: rgba(245, 158, 11, 0.14);
      --warn-text: #fbbf24;
      --warn-border: rgba(245, 158, 11, 0.32);
      --err-bg: rgba(239, 68, 68, 0.14);
      --err-text: #f87171;
      --err-border: rgba(239, 68, 68, 0.32);
      --shadow-sm: 0 1px 2px rgba(0, 0, 0, 0.35);
      --shadow-md: 0 4px 14px rgba(0, 0, 0, 0.50);
      --header-bg: #0c0c0f;
      --header-border: rgba(255, 255, 255, 0.09);
      --header-shadow: 0 1px 2px rgba(0, 0, 0, 0.45);
      --brand-mark-bg: #18181b;
      --nav-bg: #141418;
      --nav-border: rgba(255, 255, 255, 0.09);
      --nav-hover: rgba(255, 255, 255, 0.06);
      --nav-active-bg: #27272a;
      --nav-active-shadow: 0 1px 2px rgba(0, 0, 0, 0.4);
      --btn-sec-bg: #18181b;
      --btn-sec-hover: #27272a;
      --chip-bg: #141418;
      --chip-hover: #27272a;
      --chip-active-bg: #f4f4f5;
      --chip-active-color: #09090b;
      --subbox-bg: #0b0b0e;
      --subbox-border: rgba(255, 255, 255, 0.09);
      --input-bg: #0d0d11;
      --input-border: rgba(255, 255, 255, 0.14);
      --input-focus-bg: #141419;
      --th-bg: #141418;
      --tr-hover: rgba(255, 255, 255, 0.04);
      --sheet-wrap-bg: #0d0d10;
      --sheet-th-bg: #141418;
      --sheet-num-bg: #121216;
      --sheet-num-hover: #202026;
      --empty-dash: #52525b;
      --watermark-opacity: 0.09;
      --watermark-filter: none;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      font-size: 14px;
      line-height: 1.5;
      min-height: 100dvh;
      text-wrap: pretty;
      -webkit-font-smoothing: antialiased;
      transition: background-color 0.2s ease, color 0.2s ease;
    }
    h1, h2, h3, .section-title { text-wrap: balance; }
    p, .hint, .section-sub, .lead-body { text-wrap: pretty; }
    .bg-watermark {
      position: fixed;
      inset: 0;
      z-index: 0;
      pointer-events: none;
      user-select: none;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 56px 24px 24px;
    }
    .bg-watermark img {
      width: min(540px, 70vw);
      max-height: 70vh;
      object-fit: contain;
      opacity: var(--watermark-opacity);
      filter: var(--watermark-filter);
      transition: opacity 0.25s ease, filter 0.25s ease;
    }
    .app-shell {
      display: flex; min-height: 100dvh; position: relative; z-index: 1;
    }
    .sidebar {
      width: 248px; flex-shrink: 0;
      position: sticky; top: 0; height: 100dvh;
      display: flex; flex-direction: column; justify-content: space-between;
      padding: 18px 14px calc(18px + env(safe-area-inset-bottom, 0px));
      background: var(--header-bg);
      border-right: 1px solid var(--header-border);
      z-index: 40;
    }
    .sidebar-top { display: flex; flex-direction: column; gap: 18px; }
    .sidebar-section-lbl {
      font-size: 10.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.08em;
      color: var(--muted); padding: 8px 10px 4px;
    }
    .sidebar-footer {
      display: flex; flex-direction: column; gap: 8px;
      padding-top: 12px; border-top: 1px solid var(--border);
    }
    .main-area {
      flex: 1; min-width: 0; display: flex; flex-direction: column;
    }
    .app-header {
      position: sticky; top: 0; z-index: 30;
      background: var(--header-bg);
      border-bottom: 1px solid var(--header-border);
    }
    .header-inner {
      max-width: 1260px; margin: 0 auto; padding: 11px 24px;
      display: flex; align-items: center; justify-content: space-between; gap: 12px;
      min-height: 56px;
    }
    .header-inner.wide { max-width: 1500px; }
    .shell {
      position: relative; z-index: 1; width: 100%;
      max-width: 1260px; margin: 0 auto; padding: 24px 24px 56px;
      background: transparent;
      transition: max-width 0.15s ease;
    }
    .shell.wide { max-width: 1500px; }
    .brand { display: flex; align-items: center; gap: 11px; padding: 2px 4px; }
    .brand-mark {
      width: 36px; height: 36px; border-radius: 10px;
      background: var(--brand-mark-bg);
      border: 1px solid var(--border);
      padding: 3px;
      display: inline-flex; align-items: center; justify-content: center;
      box-shadow: var(--shadow-sm);
      flex-shrink: 0;
      overflow: hidden;
    }
    .brand-mark img { width: 100%; height: 100%; object-fit: contain; display: block; }
    .brand h1 { margin: 0; font-size: 15px; font-weight: 750; line-height: 1.2; }
    .brand p { margin: 2px 0 0; font-size: 11.5px; color: var(--muted); }
    .nav {
      display: flex; flex-direction: column; gap: 3px;
      background: transparent; padding: 0; border: 0; box-shadow: none;
    }
    .nav button {
      width: 100%; justify-content: space-between;
      background: transparent; color: var(--muted); border: 1px solid transparent;
      padding: 8px 11px; border-radius: 9px; font-size: 13px; font-weight: 600; cursor: pointer;
      display: inline-flex; align-items: center; gap: 8px; transition: all 0.14s ease;
      text-align: left;
    }
    .nav button:hover { color: var(--text); background: var(--nav-hover); }
    .nav button.active {
      background: var(--primary-soft); color: var(--text);
      border-color: var(--pill-query-border);
      box-shadow: none;
    }
    .nav-label { display: inline-flex; align-items: center; gap: 9px; }
    .nav-ico { width: 15px; height: 15px; opacity: 0.78; flex-shrink: 0; }
    .nav button.active .nav-ico { opacity: 1; color: var(--accent-text); }
    .mobile-only { display: none !important; }
    .nav-count {
      font-size: 11px; font-weight: 700; padding: 1px 6px; border-radius: 999px;
      background: var(--border); color: var(--text-secondary);
      font-variant-numeric: tabular-nums;
    }
    .nav button.active .nav-count { background: var(--primary-soft); color: var(--accent-text); }
    .theme-toggle {
      background: var(--btn-sec-bg); color: var(--text);
      border: 1px solid var(--border-strong); border-radius: 999px;
      padding: 5px 11px; font-size: 12px; font-weight: 600; cursor: pointer;
      display: inline-flex; align-items: center; gap: 6px;
      transition: background 0.12s ease, border-color 0.12s ease;
    }
    .theme-toggle:hover { background: var(--btn-sec-hover); }
    .status-pill {
      display: inline-flex; align-items: center; gap: 6px; font-size: 12px; font-weight: 600;
      padding: 4px 10px; border-radius: 999px; border: 1px solid transparent; white-space: nowrap;
    }
    .status-ok { background: var(--ok-bg); color: var(--ok-text); border-color: var(--ok-border); }
    .status-warn { background: var(--warn-bg); color: var(--warn-text); border-color: var(--warn-border); }
    .status-err { background: var(--err-bg); color: var(--err-text); border-color: var(--err-border); }
    .status-neutral { background: var(--soft); color: var(--muted); border-color: var(--border); }
    .section-head {
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
      gap: 12px; margin-bottom: 16px;
    }
    .section-title { margin: 0; font-size: 18px; font-weight: 700; }
    .section-sub { margin: 2px 0 0; font-size: 13px; color: var(--muted); }
    .card {
      background: var(--card); border: 1px solid var(--glass-border); border-radius: 22px;
      padding: 20px 22px; margin-bottom: 16px; box-shadow: var(--glass-shadow);
    }
    .card-header {
      display: flex; flex-wrap: wrap; align-items: flex-start; justify-content: space-between;
      gap: 12px; margin-bottom: 14px;
    }
    .card h2 { margin: 0 0 3px; font-size: 15.5px; font-weight: 650; }
    .hint { color: var(--muted); font-size: 13px; margin: 0 0 14px; }
    .toolbar {
      display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
      gap: 12px; margin-bottom: 16px;
    }
    .row { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    .btn {
      background: var(--text); color: var(--bg); border: 1px solid transparent; border-radius: 999px;
      padding: 8px 16px; font-size: 13px; font-weight: 600; cursor: pointer;
      text-decoration: none; display: inline-flex; align-items: center; gap: 6px;
      transition: opacity 0.14s ease, background 0.14s ease, border-color 0.14s ease, transform 0.12s ease;
    }
    .btn:hover { opacity: 0.9; }
    .btn:active { transform: scale(0.98); }
    .btn.lime { background: var(--accent); color: var(--accent-ink); }
    .btn.sec {
      background: var(--btn-sec-bg); color: var(--text);
      border: 1px solid var(--border-strong);
    }
    .btn.sec:hover { background: var(--btn-sec-hover); opacity: 1; }
    .btn.sm { padding: 6px 12px; font-size: 12px; border-radius: 999px; }
    .btn.warn { background: #d97706; color: #fff; }
    .btn.warn:hover { background: #b45309; opacity: 1; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-variant-numeric: tabular-nums; }
    /* Bento grid (inspired by web3-bento) */
    .bento-grid {
      display: grid; grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 12px; margin-bottom: 16px;
    }
    .bento-tile {
      position: relative; display: flex; flex-direction: column; min-width: 0; overflow: hidden;
      background: var(--card); border: 1px solid var(--border); border-radius: 24px;
      padding: 20px; color: var(--text); box-shadow: var(--glass-shadow);
    }
    .bento-span-2 { grid-column: span 2; }
    .bento-tile-head {
      display: flex; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 14px;
    }
    .bento-tile-title { margin: 0; font-size: 12.5px; font-weight: 600; color: var(--muted); }
    .bento-hero-top {
      display: flex; flex-wrap: wrap; align-items: flex-start; justify-content: space-between; gap: 16px;
    }
    .bento-hero-top > div:first-child { flex: 1 1 180px; min-width: 0; }
    .bento-greeting {
      margin: 0; font-size: clamp(24px, 3vw, 32px); font-weight: 700; line-height: 1.1;
    }
    .bento-greeting span { color: var(--accent-text); }
    .bento-kpi-right { text-align: right; margin-left: auto; flex-shrink: 0; }
    .bento-kpi-num {
      margin: 2px 0 0; font-size: clamp(32px, 3.6vw, 40px); font-weight: 700; line-height: 1;
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-variant-numeric: tabular-nums;
    }
    .bento-kpi-sub { margin: 6px 0 0; font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }
    .bento-bars-wrap { margin-top: 22px; display: flex; flex: 1; flex-direction: column; justify-content: flex-end; }
    .bento-bars {
      display: flex; align-items: flex-end; gap: 4px; height: 68px; min-height: 68px;
    }
    .bento-bar {
      flex: 1; min-width: 4px; border: 0; padding: 0; border-radius: 5px; cursor: pointer;
      transition: height 500ms cubic-bezier(0.22, 1, 0.36, 1), opacity 160ms ease;
    }
    .bento-bar:focus-visible { outline: 2px solid var(--accent-text); outline-offset: 2px; }
    .bento-bars-foot {
      margin-top: 8px; display: flex; align-items: center; justify-content: space-between; gap: 8px;
      font-size: 11px; color: var(--muted);
    }
    .bento-alloc-bar { display: flex; gap: 4px; height: 34px; margin-top: 12px; }
    .bento-alloc-seg { border-radius: 8px; transition: flex-basis 600ms cubic-bezier(0.22, 1, 0.36, 1), opacity 150ms ease; }
    .bento-alloc-legend {
      margin: 14px 0 0; padding: 0; list-style: none;
      display: grid; grid-template-columns: 1fr; gap: 7px 12px; font-size: 12px;
    }
    .bento-alloc-legend li { display: flex; align-items: center; justify-content: space-between; gap: 6px; min-width: 0; }
    .bento-dot-lbl { display: inline-flex; align-items: center; gap: 6px; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .bento-dot { width: 8px; height: 8px; border-radius: 999px; flex-shrink: 0; }
    .bento-highlight {
      background: var(--accent); color: var(--accent-ink); border-color: transparent;
    }
    .bento-highlight .bento-tile-title { color: rgba(22, 36, 9, 0.78); }
    .bento-hl-pill {
      display: inline-flex; align-items: center; gap: 6px; padding: 3px 9px; border-radius: 999px;
      background: rgba(22, 36, 9, 0.12); color: var(--accent-ink); font-size: 11px; font-weight: 600;
    }
    .bento-hl-num {
      margin: 4px 0 0; font-size: 44px; font-weight: 700; line-height: 1;
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-variant-numeric: tabular-nums;
    }
    .bento-hl-subcard {
      margin-top: 14px; border-radius: 15px; padding: 11px 12px;
      background: rgba(22, 36, 9, 0.10);
    }
    .bento-hl-track {
      margin-top: 7px; height: 6px; border-radius: 999px; overflow: hidden;
      background: rgba(22, 36, 9, 0.16);
    }
    .bento-hl-fill {
      height: 100%; border-radius: 999px; background: var(--accent-ink);
      transition: width 600ms cubic-bezier(0.22, 1, 0.36, 1);
    }
    .bento-hl-dl { margin: 12px 0 0; display: flex; flex-direction: column; gap: 5px; font-size: 12px; }
    .bento-hl-dl div { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
    .bento-hl-dl dt { color: rgba(22, 36, 9, 0.72); }
    .bento-hl-dl dd { margin: 0; font-weight: 700; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-variant-numeric: tabular-nums; }
    .bento-hl-cta {
      margin-top: 14px; width: 100%; border: 0; border-radius: 14px; padding: 11px 14px;
      background: var(--accent-ink); color: var(--accent); font-size: 13px; font-weight: 700;
      cursor: pointer; transition: transform 0.12s ease, opacity 0.12s ease;
    }
    .bento-hl-cta:hover { opacity: 0.92; }
    .bento-hl-cta:active { transform: scale(0.98); }
    .stats { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; margin-bottom: 14px; }
    .stat {
      background: var(--card); border: 1px solid var(--glass-border); border-radius: 18px;
      padding: 15px 16px; box-shadow: var(--glass-shadow);
      border-top: 2px solid var(--border-strong);
      font-variant-numeric: tabular-nums;
    }
    .stat.accent-blue, .stat.accent-ok { border-top-color: var(--accent-text); }
    .stat.accent-warn { border-top-color: var(--border-strong); }
    .stat-num { font-size: 26px; font-weight: 750; line-height: 1.15; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
    .stat-lbl { font-size: 12px; font-weight: 600; color: var(--muted); margin-top: 3px; }
    .query-chips { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }
    .query-pill {
      display: inline-flex; align-items: center; gap: 7px;
      background: var(--primary-soft); color: var(--pill-query-color); border: 1px solid var(--pill-query-border);
      padding: 5px 10px 5px 12px; border-radius: 999px; font-size: 12.5px; font-weight: 600;
    }
    .query-pill button {
      border: 0; background: var(--pill-query-btn-bg); color: var(--pill-query-color);
      width: 18px; height: 18px; border-radius: 999px; cursor: pointer;
      display: inline-flex; align-items: center; justify-content: center;
      font-size: 13px; line-height: 1; padding: 0;
    }
    .query-pill button:hover { background: var(--pill-query-btn-hover); }
    .query-add-row { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    .query-add-row input { flex: 1; min-width: 240px; }
    .filters {
      display: inline-flex; flex-wrap: wrap; gap: 3px;
      border: 1px solid var(--border); background: var(--soft); padding: 3px; border-radius: 999px;
    }
    .chip {
      background: transparent; border: 0; color: var(--muted);
      padding: 6px 12px; border-radius: 999px; font-size: 12px; font-weight: 600; cursor: pointer;
      transition: background 0.14s ease, color 0.14s ease;
    }
    .chip:hover { color: var(--text); }
    .chip.active { background: var(--chip-active-bg); color: var(--chip-active-color); }
    .lead {
      background: var(--card); border: 1px solid var(--glass-border); border-radius: 22px;
      padding: 18px 20px; margin-bottom: 12px; box-shadow: var(--glass-shadow);
    }
    .lead-head {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-start;
      gap: 10px; margin-bottom: 10px;
    }
    .lead-name { font-weight: 700; font-size: 15px; }
    .lead-role { font-size: 12.5px; color: var(--muted); margin-top: 2px; }
    .lead-body {
      font-size: 13.5px; color: var(--text-secondary); white-space: pre-wrap;
      background: var(--subbox-bg); border: 1px solid var(--subbox-border); border-radius: 10px;
      padding: 10px 12px; margin-bottom: 12px;
    }
    .draft-box {
      background: var(--subbox-bg); border: 1px solid var(--subbox-border); border-radius: 11px;
      padding: 14px; margin-bottom: 12px;
    }
    .draft-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
    @media (max-width: 780px) { .draft-grid { grid-template-columns: 1fr; } }
    label { display: block; font-size: 12px; font-weight: 600; color: var(--text-secondary); margin-bottom: 5px; }
    input, textarea {
      width: 100%; border: 1px solid var(--input-border); border-radius: 8px; padding: 8px 11px;
      font-size: 13px; font-family: inherit; background: var(--input-bg); color: var(--text);
      transition: border-color 0.12s ease, box-shadow 0.12s ease, background 0.12s ease;
    }
    input:focus, textarea:focus, select.sel:focus {
      outline: none; border-color: var(--primary); background: var(--input-focus-bg);
      box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.18);
    }
    textarea { resize: vertical; min-height: 82px; }
    .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin-bottom: 12px; }
    .setup-grid { display: grid; grid-template-columns: 1fr; gap: 16px; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; background: transparent; font-variant-numeric: tabular-nums; }
    th, td { text-align: left; padding: 10px 11px; border-bottom: 1px solid var(--border); vertical-align: top; background: transparent; }
    th { font-size: 11.5px; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); font-weight: 700; background: var(--th-bg); }
    tbody tr:hover td { background: var(--tr-hover); }
    .hidden { display: none !important; }
    .empty {
      text-align: center; padding: 36px 16px; color: var(--muted);
      background: var(--card); border: 1px dashed var(--border-strong); border-radius: 12px;
      box-shadow: var(--glass-shadow);
    }
    .toast {
      position: fixed; bottom: calc(20px + env(safe-area-inset-bottom, 0px)); right: 20px; max-width: 400px; z-index: 60;
      background: #0f172a; color: #fff; padding: 11px 16px; border-radius: 10px;
      font-size: 13px; font-weight: 500; box-shadow: 0 10px 25px rgba(15,23,42,0.28);
      border: 1px solid rgba(255, 255, 255, 0.12);
    }
    .sheet-wrap {
      overflow: auto; max-height: 68vh; border: 1px solid var(--glass-border);
      border-radius: 11px; background: var(--sheet-wrap-bg);
    }
    .sheet-table { width: max-content; min-width: 100%; border-collapse: separate; border-spacing: 0; font-size: 12.5px; font-variant-numeric: tabular-nums; }
    .sheet-table th, .sheet-table td {
      border-right: 1px solid var(--border); border-bottom: 1px solid var(--border);
      padding: 8px 10px; text-align: left; vertical-align: top;
      max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
      background: transparent;
    }
    .sheet-table.wrap-cells td, .sheet-table td.wrap-list {
      white-space: normal; word-break: break-word; min-width: 220px; max-width: 340px; line-height: 1.4;
    }
    .sheet-table thead th {
      position: sticky; top: 0; z-index: 3; background: var(--sheet-th-bg);
      color: var(--text); font-weight: 700; border-bottom: 2px solid var(--border);
      text-transform: none; letter-spacing: 0; font-size: 12px;
    }
    .sheet-table th.col-num, .sheet-table td.col-num {
      position: sticky; left: 0; z-index: 2; background: var(--sheet-num-bg); color: var(--muted);
      width: 44px; min-width: 44px; text-align: center; font-variant-numeric: tabular-nums;
    }
    .sheet-table thead th.col-num { z-index: 4; }
    .sheet-table tbody tr:hover td { background: var(--tr-hover); }
    .sheet-table tbody tr:hover td.col-num { background: var(--sheet-num-hover); }
    .link { color: var(--primary); text-decoration: none; font-weight: 600; }
    .link:hover { text-decoration: underline; }
    select, select.sel {
      width: 100%;
      border: 1px solid var(--input-border); border-radius: 8px; padding: 8px 11px;
      font-size: 13px; font-family: inherit; background: var(--input-bg); color: var(--text);
      transition: border-color 0.12s ease, box-shadow 0.12s ease, background 0.12s ease;
    }
    select.sel { width: auto; }
    select:focus {
      outline: none; border-color: var(--primary); background: var(--input-focus-bg);
      box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.18);
    }
    .table-wrap { width: 100%; overflow-x: auto; -webkit-overflow-scrolling: touch; border: 1px solid var(--border); border-radius: 10px; }
    .stat { transition: transform 0.14s ease, border-color 0.14s ease; }
    .stat:hover, .lead:hover { border-color: var(--border-strong); }
    .header-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; justify-content: flex-end; }
    @media (max-width: 960px) {
      html, body { overflow-x: hidden; }
      .app-shell { flex-direction: column; }
      .sidebar {
        width: 100%; height: auto; position: sticky; top: 0;
        padding: 10px 14px; border-right: 0; border-bottom: 1px solid var(--header-border);
        gap: 8px;
      }
      .sidebar-top { gap: 8px; }
      .sidebar-section-lbl, .sidebar-footer { display: none; }
      .mobile-only { display: inline-flex !important; }
      .app-header { display: none; }
      .nav {
        flex-direction: row; flex-wrap: nowrap; overflow-x: auto; -webkit-overflow-scrolling: touch;
        scrollbar-width: none; gap: 4px; background: var(--nav-bg); padding: 4px; border-radius: 10px;
        border: 1px solid var(--nav-border);
      }
      .nav::-webkit-scrollbar { display: none; }
      .nav button { width: auto; white-space: nowrap; flex-shrink: 0; padding: 6px 11px; font-size: 12.5px; }
      .shell { padding: 16px 14px 44px; }
      .bento-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      .bento-span-2 { grid-column: span 2; }
      .stats { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 9px; }
    }
    @media (max-width: 640px) {
      .bento-grid { grid-template-columns: 1fr; }
      .bento-span-2 { grid-column: span 1; }
      .bento-kpi-right { text-align: left; }
      .section-head { flex-direction: column; align-items: stretch; }
      .section-head > .row { width: 100%; }
      .stat { padding: 12px 13px; }
      .stat-num { font-size: 22px; }
      .card, .bento-tile, .lead { padding: 16px; border-radius: 20px; }
      .toolbar { flex-direction: column; align-items: stretch; }
      .filters { overflow-x: auto; flex-wrap: nowrap; border-radius: 14px; }
      .chip { white-space: nowrap; flex-shrink: 0; }
      .sheet-wrap { max-height: 58vh; }
      .toast { left: 12px; right: 12px; bottom: calc(12px + env(safe-area-inset-bottom, 0px)); max-width: none; }
      .brand p { display: none; }
      .grid-2, .draft-grid { grid-template-columns: 1fr !important; }
      select.sel { width: 100%; }
      .query-add-row input { min-width: 0; width: 100%; }
    }
    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after {
        animation-duration: 0.01ms !important;
        transition-duration: 0.01ms !important;
      }
    }
  </style>
</head>
<body>
  <div class="bg-watermark" aria-hidden="true">
    <img src="/static/zodiac-logo.webp" alt="" />
  </div>
  <div class="app-shell">
    <aside class="sidebar" aria-label="Workspace navigation">
      <div class="sidebar-top">
        <div style="display:flex; align-items:center; justify-content:space-between; gap:8px;">
          <div class="brand">
            <div class="brand-mark"><img src="/static/zodiac-logo.webp" alt="Zodiac HR Consultants" /></div>
            <div>
              <h1 id="brand-title">Zodiac HR SaaS</h1>
              <p id="brand-sub">B2B Lead Intelligence</p>
            </div>
          </div>
          <button type="button" class="theme-toggle mobile-only" onclick="toggleTheme()" aria-label="Toggle theme">&#9728;</button>
        </div>

        <nav class="nav" aria-label="Primary sections">
          <div id="nav-grp-growth" class="sidebar-section-lbl">Growth &amp; Pipeline</div>
          <button id="nav-leads" class="active" onclick="goTab('leads')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 2L2 7l10 5 10-5-10-5zM2 17l10 5 10-5M2 12l10 5 10-5"/></svg>Buyer Leads</span>
            <span id="nav-leads-cnt" class="nav-count">0</span>
          </button>
          <button id="nav-post" onclick="goTab('post')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="3" width="18" height="18" rx="3"/><path d="M7 8h10M7 12h6M7 16h8"/></svg>Post Studio</span>
            <span id="nav-post-cnt" class="nav-count">0</span>
          </button>
          <button id="nav-job-analytics" onclick="goTab('job-analytics')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M18 20V10M12 20V4M6 20v-6"/></svg>Job &amp; Mail Analytics</span>
          </button>
          <button id="nav-team-mail" onclick="goTab('team-mail')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 4h16v16H4z"/><path d="M4 6l8 6 8-6"/></svg>Team &amp; Mail Config</span>
          </button>
          <button id="nav-contacts" onclick="goTab('contacts')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M23 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/></svg>Contacts</span>
            <span id="nav-contacts-cnt" class="nav-count">0</span>
          </button>
          <button id="nav-data" onclick="goTab('data')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 3h18v18H3zM3 9h18M9 21V9"/></svg>Data Sheet</span>
          </button>

          <div class="sidebar-section-lbl">Workspace &amp; Settings</div>
          <button id="nav-free-lab" onclick="goTab('free-lab')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M9 3h6v4l4 9a2 2 0 0 1-1.8 3H6.8A2 2 0 0 1 5 16l4-9V3z"/></svg>Free Lab</span>
            <span class="nav-count">Trial</span>
          </button>
          <button id="nav-setup" onclick="goTab('setup')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.604.852.997 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>Setup</span>
          </button>
          <button id="nav-activity" onclick="goTab('activity')">
            <span class="nav-label"><svg class="nav-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>Activity</span>
          </button>
        </nav>
      </div>

      <div class="sidebar-footer">
        <span id="user-role-pill" class="status-pill status-neutral" style="justify-content:center;">Loading user...</span>
        <span id="li-badge" class="status-pill status-neutral" style="justify-content:center;">Checking LinkedIn...</span>
        <button id="theme-toggle" type="button" class="theme-toggle" style="justify-content:center; width:100%;" onclick="toggleTheme()" aria-label="Toggle dark mode">Dark Mode</button>
        <button type="button" class="theme-toggle" style="justify-content:center; width:100%;" onclick="logoutDashboard()" aria-label="Sign out">Sign Out</button>
      </div>
    </aside>

    <div class="main-area">
      <header class="app-header">
        <div id="header-inner" class="header-inner">
          <div style="font-size:13px; font-weight:650; color:var(--text-secondary);" id="topbar-crumb">Growth &amp; Pipeline / Buyer Leads</div>
          <div class="row">
            <span id="topbar-engine-pill" class="status-pill status-ok">Engine: Apify Safe Mode</span>
            <button type="button" class="btn sec sm" onclick="refreshState()">Refresh Data</button>
          </div>
        </div>
      </header>

      <div class="shell">
    <!-- TAB 1: LEADS -->
    <section id="tab-leads">
      <div class="bento-grid">
        <!-- Hero Bento Tile (2 cols) -->
        <div class="bento-tile bento-span-2">
          <div class="bento-hero-top">
            <div style="min-width:0;">
              <p class="bento-greeting">gm, <span id="bento-account">Zodiac HR</span></p>
              <p class="section-sub" style="margin-top:6px;">External HR buying-intent intelligence &amp; outreach at a glance.</p>
            </div>
            <div class="bento-kpi-right">
              <p class="bento-tile-title" style="margin:0;">Qualified Buyers (HOT + WARM)</p>
              <p id="st-ready" class="bento-kpi-num">0</p>
              <p class="bento-kpi-sub mono">
                <span id="st-hot" style="color:var(--accent-text); font-weight:700;">0 / 0</span>
                <span> HOT/WARM &middot; </span>
                <span id="st-total">0</span> scanned
              </p>
            </div>
          </div>

          <div class="bento-bars-wrap">
            <div id="bento-bars" class="bento-bars" role="group" aria-label="14-day discovery activity"></div>
            <div class="bento-bars-foot mono">
              <span id="bento-bars-start">14d ago</span>
              <span id="bento-bar-readout" style="color:var(--text); font-weight:600;" aria-live="polite">Daily Buyer Signal</span>
              <span>Today</span>
            </div>
          </div>
        </div>

        <!-- HR Service Mix Tile (1 col) -->
        <div class="bento-tile">
          <div class="bento-tile-head">
            <h3 class="bento-tile-title">HR Service Mix</h3>
            <button type="button" class="btn sec sm" style="padding:3px 9px; font-size:11px;" onclick="document.getElementById('ld-breakdown-box').classList.toggle('hidden')">Details</button>
          </div>
          <p id="bento-alloc-total" class="mono" style="margin:0; font-size:24px; font-weight:700;">0 leads</p>
          <p class="hint" style="margin:2px 0 0; font-size:11.5px;">Category distribution</p>
          <div id="bento-alloc-bar" class="bento-alloc-bar"></div>
          <ul id="bento-alloc-legend" class="bento-alloc-legend"></ul>
        </div>

        <!-- Solid Lime Highlight Action Tile (1 col) -->
        <div class="bento-tile bento-highlight">
          <div class="bento-tile-head" style="margin-bottom:10px;">
            <h3 class="bento-tile-title">AI Lead Agent</h3>
            <span class="bento-hl-pill">
              <span style="width:6px; height:6px; border-radius:999px; background:currentColor;"></span>
              <span id="bento-agent-mode">Ready</span>
            </span>
          </div>
          <p id="bento-signal-rate" class="bento-hl-num">0%</p>
          <p id="bento-avg-score" style="margin:4px 0 0; font-size:12px; font-weight:600; opacity:0.75;">Qualification signal rate</p>

          <div class="bento-hl-subcard">
            <div style="display:flex; justify-content:space-between; font-size:11.5px; font-weight:700;">
              <span style="opacity:0.75;">Action quota</span>
              <span id="bento-quota-text" class="mono">0 / 20</span>
            </div>
            <div class="bento-hl-track">
              <div id="bento-quota-bar" class="bento-hl-fill" style="width:0%;"></div>
            </div>
          </div>

          <dl class="bento-hl-dl">
            <div><dt>Needs Review (50&ndash;74)</dt><dd id="st-review">0</dd></div>
            <div><dt>Rejected / Dupes</dt><dd id="st-rejected">0 / 0</dd></div>
            <div><dt>Replies Sent</dt><dd id="st-sent">0</dd></div>
            <div><dt>Post Studio Queue</dt><dd id="bento-post-queue">0</dd></div>
          </dl>

          <div style="margin-top:auto; padding-top:14px; display:flex; flex-direction:column; gap:7px;">
            <button type="button" class="bento-hl-cta" style="margin-top:0;" onclick="findNewLeads()">Find New Leads Now</button>
            <button id="btn-safe-mode" type="button" class="btn sm" style="width:100%; justify-content:center; background:rgba(22,36,9,0.12); color:var(--accent-ink); border:1px solid rgba(22,36,9,0.18);" onclick="toggleSafeMode()">Sending: OFF (Safe Mode)</button>
          </div>
        </div>
      </div>

      <div id="ld-breakdown-box" class="card hidden" style="padding: 14px 18px;">
        <div id="ld-breakdown-content" class="hint" style="margin:0;"></div>
      </div>

      <div id="ld-query-card" class="card hidden">
        <div class="card-header" style="margin-bottom:10px;">
          <div>
            <h2>What to Search For on LinkedIn</h2>
            <p class="hint" style="margin-bottom:0;">Active buying-intent phrases used to discover external HR service buyers.</p>
          </div>
          <div class="row">
            <button type="button" class="btn sec sm" onclick="loadSmartQueries()">Load Smart Buyer Queries</button>
            <button id="btn-bulk-searches" type="button" class="btn sec sm" onclick="toggleBulkSearches()">Bulk Edit</button>
          </div>
        </div>

        <div id="search-structured-box">
          <div id="search-chips" class="query-chips"></div>
          <div class="query-add-row">
            <input id="search-add-input" type="text" placeholder='Add a buying-intent phrase (e.g. staffing vendor empanelment, payroll outsourcing partner)' onkeydown="if(event.key==='Enter'){event.preventDefault();addSearchQuery();}" />
            <button type="button" class="btn sec sm" onclick="addSearchQuery()">Add Phrase</button>
          </div>
        </div>

        <div id="search-bulk-box" class="hidden">
          <p class="hint" style="margin-bottom:8px;">Enter one LinkedIn search phrase per line, then click Save Search Phrases.</p>
          <textarea id="searches-input" style="min-height: 110px; margin-bottom: 10px;" placeholder="looking for staffing partner&#10;recruitment vendor empanelment"></textarea>
          <div class="row">
            <button type="button" class="btn sm" onclick="saveSearches()">Save Search Phrases</button>
          </div>
        </div>
      </div>

      <div class="toolbar" style="margin-bottom: 10px; gap: 10px;">
        <div class="filters" role="radiogroup" aria-label="Lead view filter">
          <button id="f-ready" class="chip active" onclick="setFilter('ready')">HOT &amp; WARM Leads</button>
          <button id="f-review" class="chip" onclick="setFilter('review')">Review Queue (50&ndash;74)</button>
          <button id="f-sent" class="chip" onclick="setFilter('sent')">Sent</button>
          <button id="f-rejected" class="chip" onclick="setFilter('rejected')">Rejected</button>
          <button id="f-all" class="chip" onclick="setFilter('all')">All Discovered</button>
        </div>
        <div class="row">
          <button type="button" class="btn sec sm" onclick="document.getElementById('ld-query-card').classList.toggle('hidden')">Search Queries</button>
          <button type="button" class="btn sec sm" onclick="document.getElementById('ld-breakdown-box').classList.toggle('hidden')">Analytics</button>
          <button type="button" class="btn sec sm" onclick="downloadExport('csv', 'leads')">CSV</button>
          <button type="button" class="btn sec sm" onclick="downloadExport('xlsx', 'leads')">Excel</button>
        </div>
      </div>

      <div class="card" style="padding: 12px 14px; margin-bottom: 12px;">
        <div class="row" style="gap: 8px;">
          <input id="lf-search" type="search" placeholder="Filter company, location, keyword..." oninput="if(state) renderLeads(state.leads || [], true)" style="flex:1; min-width: 180px;" />
          <select id="lf-category" class="sel" onchange="if(state) renderLeads(state.leads || [], true)">
            <option value="">All HR Categories</option>
            <option value="recruitment_staffing">Recruitment &amp; Staffing</option>
            <option value="vendor_empanelment">Vendor Empanelment</option>
            <option value="rpo_workforce">RPO / Workforce</option>
            <option value="payroll_eor_peo">Payroll / EOR / PEO</option>
            <option value="compliance_bgv">Compliance / BGV</option>
            <option value="hr_consulting_ops">HR Consulting / Ops</option>
            <option value="training_development">Training &amp; Development</option>
          </select>
          <select id="lf-freshness" class="sel" onchange="if(state) renderLeads(state.leads || [], true)">
            <option value="">Any Freshness</option>
            <option value="1">Last 24 Hours</option>
            <option value="3">Last 3 Days</option>
            <option value="7">Last 7 Days</option>
            <option value="15">Last 15 Days</option>
            <option value="30">Last 30 Days</option>
          </select>
          <select id="lf-urgency" class="sel" onchange="if(state) renderLeads(state.leads || [], true)">
            <option value="">Any Urgency</option>
            <option value="immediate">Immediate</option>
            <option value="active">Active</option>
            <option value="exploratory">Exploratory</option>
          </select>
          <select id="lf-min-score" class="sel" onchange="if(state) renderLeads(state.leads || [], true)">
            <option value="0">Any Score</option>
            <option value="90">HOT (90+)</option>
            <option value="75">WARM+ (75+)</option>
            <option value="50">REVIEW+ (50+)</option>
          </select>
        </div>
      </div>

      <div id="leads-list"></div>
    </section>

    <!-- TAB 1B: POST STUDIO (Daily HR Posts + Harness Memory + Human Approval) -->
    <section id="tab-post" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">HR Post Studio &amp; Harness Memory</h2>
          <p class="section-sub">Plan daily LinkedIn job &amp; hiring posts from a prompt (or Telegram <code>/post</code>), scrub AI tells, and publish only on your approval.</p>
        </div>
        <div id="ps-admin-gates" class="row">
          <button id="btn-image-gate" class="btn sec" onclick="toggleImageGate()">Post Images: OFF (Text Only)</button>
          <button id="btn-posting-gate" class="btn sec" onclick="togglePostingGate()">Posting: OFF (Safe Mode)</button>
          <button class="btn sec sm" onclick="refreshState()">Refresh</button>
        </div>
      </div>

      <div id="ps-tl-mirror-note" class="card hidden" style="padding: 12px 16px; border-color: var(--accent);">
        <div style="font-size: 13px; font-weight: 600;">Personal LinkedIn + Central Mirror Active</div>
        <div class="hint" style="margin: 2px 0 0;">Every post and poster you create here generates <strong>once</strong> and dispatches to both your personal LinkedIn account and the centralized corporate LinkedIn account automatically (if image fails, clean text-only posts without stopping).</div>
      </div>

      <div class="card">
        <div class="card-header" style="margin-bottom: 10px;">
          <div>
            <h2>Prompt Box &mdash; What are we posting today?</h2>
            <p class="hint" style="margin-bottom: 0;">Enter job details, client placement wins, or HR insights. The AI rotates hooks automatically so daily posts never look spammy.</p>
          </div>
          <span class="status-pill status-neutral">Posting Limit: <span id="ps-daily-cap">Unlimited</span></span>
        </div>

        <textarea id="ps-prompt" style="min-height: 92px; margin-bottom: 12px;" placeholder="e.g. Hiring 3 Senior Java Developers in Pune (4-7 yrs exp, Spring Boot, Microservices, hybrid). Immediate joiners preferred. Invite candidates to comment JAVA or DM me."></textarea>

        <div class="grid-2" style="margin-bottom: 12px;">
          <div>
            <label for="ps-pillar">Post Pillar</label>
            <select id="ps-pillar" class="sel" style="width: 100%;">
              <option value="job_opening">Daily Job Opening</option>
              <option value="client_win">Client Placement Win</option>
              <option value="hiring_insight">HR / Hiring Insight</option>
              <option value="custom">Custom Brief</option>
            </select>
          </div>
          <div>
            <label for="ps-goal">Primary Goal</label>
            <select id="ps-goal" class="sel" style="width: 100%;">
              <option value="comments">Comments &amp; Inbound DMs</option>
              <option value="saves">Saves</option>
              <option value="likes">Likes &amp; Reach</option>
              <option value="reposts">Reposts / Referrals</option>
            </select>
          </div>
        </div>

        <div class="row" style="justify-content: space-between;">
          <span id="ps-tg-hint" class="hint" style="margin: 0;">Telegram commands: <code>/post &lt;brief&gt;</code> &bull; <code>/find</code> &bull; <code>/status</code> &bull; <code>/approve &lt;id&gt;</code></span>
          <button id="btn-ps-plan" class="btn" onclick="planSocialPost()">Plan &amp; Humanize Post</button>
        </div>
      </div>

      <div id="ps-drafts-list"></div>

      <div id="ps-memory-card" class="card" style="margin-top: 16px;">
        <div class="card-header">
          <div>
            <h2>Harness Memory (Learns From Your Edits)</h2>
            <p class="hint" style="margin-bottom: 0;">Approved posts (<span id="ps-gold-count">0</span> saved) and explicit rules guide every future draft. Rules change only when you click Approve.</p>
          </div>
          <button type="button" class="btn sec sm" onclick="toggleMemoryEditor()">Edit Voice &amp; Story Bank</button>
        </div>

        <div id="ps-pending-rules"></div>
        <div id="ps-active-rules" style="margin-top: 10px;"></div>

        <div id="ps-memory-editor" class="hidden" style="margin-top: 14px; padding-top: 14px; border-top: 1px solid var(--border);">
          <div class="draft-grid">
            <div>
              <label for="ps-voice-profile">Voice Profile (<code>voice-profile.md</code>)</label>
              <textarea id="ps-voice-profile" style="min-height: 130px;"></textarea>
            </div>
            <div>
              <label for="ps-story-bank">Story Bank &amp; Placement Facts (<code>story-bank.md</code>)</label>
              <textarea id="ps-story-bank" style="min-height: 130px;"></textarea>
            </div>
          </div>
          <div class="row" style="margin-top: 10px;">
            <button type="button" class="btn sm" onclick="saveMemoryDocs()">Save Voice &amp; Story Bank</button>
          </div>
        </div>
      </div>
    </section>

    <!-- TAB 2: CONTACTS (Apollo/ZoomInfo-style B2B Lead Finder) -->
    <section id="tab-contacts" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Decision-Maker Contacts</h2>
          <p class="section-sub">Discover verified B2B hiring managers and contact details using PipelineLabs.</p>
        </div>
      </div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>Find Decision Makers &amp; Emails</h2>
            <p class="hint" style="margin-bottom:0;">Filter by role, industry, and country. Results are saved automatically.</p>
          </div>
          <span class="status-pill status-neutral">~$0.001 / contact</span>
        </div>
        <div class="grid-2">
          <div><label>Job Titles (comma-separated)</label><input id="ct-titles" placeholder="e.g. VP Engineering, CTO, Head of Talent" /></div>
          <div><label>Industries (comma-separated)</label><input id="ct-industries" placeholder="e.g. Computer Software, Financial Services" /></div>
          <div><label>Countries (comma-separated)</label><input id="ct-countries" placeholder="e.g. United States, India" /></div>
          <div><label>Max Contacts (1&ndash;50)</label><input id="ct-limit" type="number" min="1" max="50" value="10" /></div>
        </div>
        <div class="row">
          <button class="btn" onclick="findContacts()">Find Contacts Now</button>
        </div>
      </div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>Saved Contacts (<span id="ct-count">0</span>)</h2>
            <p class="hint" style="margin-bottom:0;">Latest enriched contacts and company records.</p>
          </div>
          <div class="row">
            <button class="btn sec sm" onclick="downloadExport('csv', 'contacts')">CSV</button>
            <button class="btn sec sm" onclick="downloadExport('xlsx', 'contacts')">Excel</button>
            <button class="btn sec sm" onclick="downloadExport('pdf', 'contacts')">PDF</button>
            <button class="btn sec sm" onclick="goTab('data')">Open Full Spreadsheet</button>
            <button class="btn sec sm" onclick="refreshState()">Refresh</button>
          </div>
        </div>
        <div id="contacts-list"></div>
      </div>
    </section>

    <!-- TAB 3: DATA SHEET (Built-in Spreadsheet & Multi-Format Export) -->
    <section id="tab-data" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Structured Data Sheet</h2>
          <p class="section-sub">Real extracted fields only (empty cells indicate LinkedIn/Apify did not return that field).</p>
        </div>
        <div class="row">
          <button id="ds-btn-contacts" class="chip active" onclick="setDataView('contacts')">Contacts Data (<span id="ds-ct-count">0</span>)</button>
          <button id="ds-btn-leads" class="chip" onclick="setDataView('leads')">Leads &amp; Posts Data (<span id="ds-ld-count">0</span>)</button>
        </div>
      </div>

      <div class="card">
        <div class="toolbar" style="margin-bottom: 12px; gap: 10px;">
          <div class="row" style="flex: 1; min-width: 240px;">
            <input id="ds-search" type="search" placeholder="Filter rows by name, role, company, email, location, skill..." oninput="renderDataSheet()" style="max-width: 320px;" />
            <select id="ds-type-filter" class="sel" onchange="renderDataSheet()">
              <option value="all">People &amp; Companies</option>
              <option value="person">People Only</option>
              <option value="company">Companies Only</option>
            </select>
            <select id="ds-status-filter" class="sel hidden" onchange="renderDataSheet()">
              <option value="all">All Statuses</option>
              <option value="qualified">Ready to Message</option>
              <option value="actioned">Sent / Actioned</option>
              <option value="low_score">Low Fit</option>
              <option value="ignored">Not a Lead</option>
              <option value="failed">Failed</option>
            </select>
            <label style="display:flex; align-items:center; gap:6px; margin:0; cursor:pointer; font-weight:500;">
              <input id="ds-wrap" type="checkbox" style="width:auto;" onchange="renderDataSheet()" /> Wrap all columns
            </label>
          </div>
          <div class="row">
            <button class="btn sm" onclick="downloadExport('csv')">Download CSV</button>
            <button class="btn sm" onclick="downloadExport('xlsx')">Download Excel (.xlsx)</button>
            <button class="btn sec sm" onclick="downloadExport('pdf')">Download PDF</button>
            <button class="btn sec sm" onclick="downloadExport('json')">Download JSON</button>
            <button class="btn sec sm" onclick="downloadExport('xlsx', 'all')">Both Sheets (.xlsx)</button>
          </div>
        </div>

        <div id="ds-meta" class="hint" style="margin-bottom: 8px;"></div>
        <div id="data-sheet-box"></div>
      </div>
    </section>

    <!-- TAB 4: SETUP -->
    <section id="tab-setup" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Workspace Setup</h2>
          <p class="section-sub">Connect your LinkedIn account, configure outreach safety, and add past placement proof points. Search queries live in the Leads tab.</p>
        </div>
      </div>

      <div class="setup-grid">
        <div class="card">
          <h2>1. LinkedIn Account &amp; Outreach Safety</h2>
          <p class="hint">Sign in once &mdash; your password is never stored, only your active session cookies.</p>
          <div class="row" style="margin-bottom: 8px;">
            <span id="setup-li-status" class="status-pill status-neutral">Checking...</span>
            <button class="btn sec sm" onclick="verifyLinkedIn()">Test Connection</button>
            <button class="btn sm" onclick="toggleReconnect()">Connect / Switch Account</button>
            <button class="btn danger sm" onclick="disconnectLinkedIn()">Disconnect</button>
          </div>
          <div id="li-profile-detail" class="hint" style="margin: 0 0 10px;"></div>
          <div id="reconnect-box" class="hidden" style="padding-top: 12px; border-top: 1px solid var(--border);">
            <div id="li-role-wrap" style="margin-bottom: 10px;">
              <label for="li-role-select">Account Role (Keep Outreach &amp; Scraping Separate)</label>
              <select id="li-role-select" onchange="onLinkedInRoleChange()">
                <option value="outreach">Main Outreach &amp; Posting Account (bd-bot-1)</option>
                <option value="scraper">Dedicated Burner Scraper Account (scraper-bot-1) — Safe Isolation</option>
              </select>
            </div>
            <div id="pw-login-box">
              <div class="grid-2">
                <div>
                  <label>LinkedIn Email</label>
                  <input id="li-email" type="email" placeholder="you@company.com" />
                </div>
                <div>
                  <label>LinkedIn Password</label>
                  <input id="li-pass" type="password" placeholder="Your LinkedIn password" />
                </div>
              </div>
              <div class="row" style="margin-bottom: 8px;">
                <button class="btn sm" onclick="openLinkedInWindow()">Open Login Window</button>
                <button class="btn sec sm" onclick="loginWithPassword()">Sign In to LinkedIn</button>
                <button class="btn sec sm" onclick="toggleCookieMode()">Use cookie instead</button>
                <button class="btn sec sm" onclick="resetSafetyLock()">Reset Safety Pause</button>
              </div>
            </div>

            <div id="pin-box" class="hidden" style="margin-top: 10px; padding: 12px; background: var(--soft); border-radius: 8px; border: 1px solid var(--border);">
              <label>Enter the verification code LinkedIn sent to your email or phone</label>
              <div class="row">
                <input id="li-code" type="text" placeholder="6-digit code" style="max-width: 180px;" />
                <button class="btn sm" onclick="submitLoginCode()">Verify Code</button>
              </div>
            </div>

            <div id="approval-box" class="hidden" style="margin-top: 10px; padding: 12px; background: var(--soft); border-radius: 8px; border: 1px solid var(--border);">
              <label>Check your LinkedIn mobile app &amp; tap &ldquo;Yes, it&rsquo;s me&rdquo;, then click below</label>
              <div class="row">
                <button type="button" class="btn sm" onclick="checkLoginApproval()">Check Approval</button>
              </div>
            </div>

            <div id="li-login-modal" class="hidden" style="position:fixed; inset:0; background:rgba(15,23,42,0.72); z-index:9999; display:flex; align-items:center; justify-content:center; padding:16px;">
              <div style="background:var(--card, #fff); color:var(--text, #111); border-radius:12px; width:100%; max-width:540px; overflow:hidden; box-shadow:0 20px 50px rgba(0,0,0,0.4);">
                <div style="display:flex; align-items:center; justify-content:space-between; padding:10px 14px; border-bottom:1px solid var(--border, #e2e8f0);">
                  <strong id="li-modal-title" style="font-size:14px;">LinkedIn Sign In</strong>
                  <button type="button" class="btn sec sm" onclick="closeLinkedInWindow()">Close</button>
                </div>
                <div id="li-modal-status" class="hint" style="padding:8px 14px; margin:0; border-bottom:1px solid var(--border, #e2e8f0);">Connecting...</div>
                <div style="background:#0f172a; display:flex; align-items:center; justify-content:center; min-height:400px;">
                  <img id="li-modal-screen" alt="" tabindex="0" style="width:100%; max-width:500px; height:auto; display:none; cursor:pointer; outline:none;" />
                  <span id="li-modal-placeholder" class="hint" style="color:#94a3b8;">Waiting for browser video stream...</span>
                </div>
                <div class="hint" style="padding:8px 14px; margin:0;">Click inside the window to focus and type normally. It closes automatically once you&rsquo;re signed in.</div>
              </div>
            </div>

            <div id="cookie-login-box" class="hidden" style="margin-top: 10px; padding-top: 10px; border-top: 1px dashed var(--border);">
              <div class="grid-2">
                <div>
                  <label>Account Label</label>
                  <input id="li-identity" type="text" value="bd-bot-1" />
                </div>
                <div>
                  <label>LinkedIn Cookie (<code>li_at</code>)</label>
                  <input id="li-at-input" type="password" placeholder="Paste li_at cookie value" />
                </div>
              </div>
              <button class="btn sm" onclick="saveLinkedIn()">Save Cookie</button>
            </div>
          </div>
          <div id="verify-msg" class="hint" style="margin: 8px 0 0;"></div>
          <div id="setup-connect-toggle" style="margin-top: 12px; padding-top: 12px; border-top: 1px solid var(--border);">
            <label style="display:flex; align-items:center; gap:8px; margin:0; cursor:pointer; font-weight: 500;">
              <input id="opt-send-connect" type="checkbox" style="width:auto;" onchange="toggleConnectMode()" />
              <span>Send LinkedIn connection requests during outreach (keep unchecked for comments only)</span>
            </label>
          </div>
        </div>

        <div id="setup-admin-cards" style="display:contents;">
        <div id="setup-card-clients" class="card">
          <h2>2. Past Clients You Have Placed</h2>
          <p class="hint">The AI uses these real placement examples to write credible replies tailored to your experience.</p>
          <div class="grid-2">
            <div><label>Industry</label><input id="cl-industry" placeholder="e.g. FinTech" /></div>
            <div><label>Role Placed</label><input id="cl-role" placeholder="e.g. Senior Python Developer" /></div>
            <div><label>Client Name</label><input id="cl-name" placeholder="Client or label" /></div>
            <div><label>Key Skills</label><input id="cl-skills" placeholder="Python, FastAPI, AWS" /></div>
          </div>
          <div class="row" style="margin-bottom: 14px;">
            <label style="display:flex; align-items:center; gap:6px; margin:0; cursor:pointer; font-weight: 500;">
              <input id="cl-anon" type="checkbox" checked style="width:auto;" /> Keep client name private ("a similar client")
            </label>
            <button class="btn sm" onclick="addClient()">Add Example</button>
          </div>
          <div style="overflow-x:auto; border: 1px solid var(--border); border-radius: 9px;">
            <table>
              <thead><tr><th>Industry</th><th>Role</th><th>Client</th><th>Skills</th><th>Privacy</th><th></th></tr></thead>
              <tbody id="clients-tbody"></tbody>
            </table>
          </div>
        </div>

        <div id="setup-card-whatsapp" class="card">
          <div class="card-header">
            <div>
              <h2>3. WhatsApp Command Bot (Direct Chat Control)</h2>
              <p class="hint" style="margin-bottom:0;">Link a WhatsApp number via QR or 8-digit pairing code to send <code>/post</code>, <code>/approve &lt;id&gt;</code>, <code>/find</code>, and <code>/status</code> right from WhatsApp.</p>
            </div>
            <span id="wa-bot-badge" class="status-pill status-neutral">Checking WhatsApp...</span>
          </div>

          <div class="draft-grid">
            <div class="draft-box" style="display:flex; flex-direction:column; align-items:center; justify-content:center; text-align:center;">
              <div id="wa-qr-area" style="min-height:170px; display:flex; flex-direction:column; align-items:center; justify-content:center;">
                <span class="hint" style="margin:0;">Loading WhatsApp status...</span>
              </div>
              <div class="row" style="margin-top:12px;">
                <button type="button" class="btn sec sm" onclick="refreshWaBot()">Refresh QR / Status</button>
                <button type="button" class="btn sec sm" onclick="resetWaBot()">Reset / New QR</button>
              </div>
            </div>

            <div style="display:flex; flex-direction:column; gap:12px;">
              <div>
                <label for="wa-whitelist">Authorized Admin WhatsApp Phone(s) (comma-separated, e.g. 919876543210)</label>
                <div class="row">
                  <input id="wa-whitelist" placeholder="919876543210" style="flex:1;" />
                  <button type="button" class="btn sm" onclick="saveWaWhitelist()">Save Numbers</button>
                </div>
                <div class="hint" style="margin:4px 0 0;">Only these numbers (plus self-chat prefixed with <code>/</code>) can send commands. Random chats are ignored.</div>
              </div>

              <div>
                <label for="wa-pair-phone">Or Link via 8-Digit Pairing Code (phone with country code)</label>
                <div class="row">
                  <input id="wa-pair-phone" placeholder="919876543210" style="flex:1;" />
                  <button type="button" class="btn sec sm" onclick="requestWaPairingCode()">Get Code</button>
                </div>
                <div id="wa-pair-code-box" class="hint" style="margin:6px 0 0; font-weight:700;"></div>
              </div>

              <div>
                <label for="wa-test-phone">Send Test Message from Bot</label>
                <div class="row">
                  <input id="wa-test-phone" placeholder="919876543210" style="flex:1;" />
                  <button type="button" class="btn sec sm" onclick="sendWaTest()">Test Reply</button>
                </div>
              </div>
            </div>
          </div>
        </div>
        <div id="setup-card-chatgpt" class="card">
          <div class="card-header">
            <div>
              <h2>4. ChatGPT Image Worker (Zero-API Poster Artwork)</h2>
              <p class="hint" style="margin-bottom:0;">Sign in once &mdash; your password is never stored, only your isolated ChatGPT session.</p>
            </div>
            <span id="cgpt-badge" class="status-pill status-neutral">Checking Worker...</span>
          </div>

          <div class="row" style="margin-bottom: 10px;">
            <button type="button" class="btn sec sm" onclick="checkChatGPTSession()">Test ChatGPT Session</button>
            <button type="button" class="btn sm" onclick="toggleChatGPTReconnect()">Connect / Switch Account</button>
            <button type="button" class="btn danger sm" onclick="disconnectChatGPT()">Disconnect</button>
            <select id="cgpt-provider-select" class="sel" onchange="switchImageProvider(this.value)">
              <option value="chatgpt_browser">chatgpt_browser (Free Web Session)</option>
              <option value="gemini">gemini (GEMINI_API_KEY)</option>
              <option value="procedural">procedural (Offline Fallback)</option>
            </select>
            <button id="btn-cgpt-kill" type="button" class="btn sec sm" onclick="toggleImageProvider()">Provider: ON</button>
          </div>
          <div id="cgpt-status-detail" class="hint" style="margin: 0 0 10px;">Loading ChatGPT worker health &amp; quota...</div>

          <div id="cgpt-reconnect-box" class="hidden" style="padding-top: 12px; border-top: 1px solid var(--border);">
            <div id="cgpt-pw-box">
              <div class="grid-2">
                <div>
                  <label for="cgpt-email">ChatGPT Email</label>
                  <input id="cgpt-email" type="email" placeholder="you@company.com" />
                </div>
                <div>
                  <label for="cgpt-pass">ChatGPT Password</label>
                  <input id="cgpt-pass" type="password" placeholder="Your ChatGPT password" />
                </div>
              </div>
              <div class="row" style="margin-bottom: 8px;">
                <button type="button" class="btn sm" onclick="openLinkedInWindow('chatgpt')">Open Login Window</button>
                <button type="button" class="btn sec sm" onclick="loginChatGPTWithPassword()">Sign In to ChatGPT</button>
                <button type="button" class="btn sec sm" onclick="openChatGPTBrowserWindow()">Open Chrome Window</button>
                <button type="button" class="btn sec sm" onclick="toggleChatGPTCookieMode()">Use cookies instead</button>
              </div>
            </div>

            <div id="cgpt-pin-box" class="hidden" style="margin-top: 10px; padding: 12px; background: var(--soft); border-radius: 8px; border: 1px solid var(--border);">
              <label for="cgpt-code">Enter the verification code OpenAI sent to your email</label>
              <div class="row">
                <input id="cgpt-code" type="text" placeholder="6-digit code" style="max-width: 180px;" />
                <button type="button" class="btn sm" onclick="submitChatGPTCode()">Verify Code</button>
              </div>
            </div>

            <div id="cgpt-cookie-box" class="hidden" style="margin-top: 10px; padding-top: 10px; border-top: 1px dashed var(--border);">
              <label for="cgpt-cookies-input">Import ChatGPT Cookies (JSON array or DevTools rows)</label>
              <textarea id="cgpt-cookies-input" style="min-height: 82px; margin-bottom: 8px;" placeholder='Paste Cookie-Editor JSON array or DevTools cookie rows...'></textarea>
              <div class="row">
                <button type="button" class="btn sm" onclick="connectChatGPTCookies()">Save &amp; Verify Cookies</button>
                <button type="button" class="btn sec sm" onclick="toggleChatGPTCookieMode()">Back to Email Sign-In</button>
              </div>
            </div>

            <div id="cgpt-login-msg" class="hint" style="margin-top: 8px;"></div>
          </div>
        </div>
        </div>
      </div>
    </section>

    <!-- TAB 5: ACTIVITY -->
    <section id="tab-activity" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Activity &amp; Alerts</h2>
          <p class="section-sub">Track LinkedIn outreach actions, replies received, and system health events.</p>
        </div>
        <button class="btn sec sm" onclick="testTelegram()">Send Test Telegram Message</button>
      </div>
      <div class="card" style="padding: 0; overflow: hidden;">
        <div id="activity-list"></div>
      </div>
    </section>

    <!-- TAB 6: FREE SCRAPER LAB (Isolated StealthBrowser Testing — Apify Untouched) -->
    <section id="tab-free-lab" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Free Scraper Lab <span class="status-pill status-warn" style="vertical-align:middle; margin-left:6px;">Trial Sandbox</span></h2>
          <p class="section-sub">Optional trial of zero-API StealthBrowser search &amp; scoring. Your main Apify workflow remains safe &amp; active; trial results stay in temporary Redis memory only.</p>
        </div>
        <div class="row">
          <span id="fl-job-badge" class="status-pill status-neutral">Idle</span>
          <button class="btn sec sm" onclick="loadFreeLabState()">Refresh</button>
          <button class="btn sec sm" onclick="clearFreeLab()">Clear Results</button>
        </div>
      </div>

      <div id="fl-status-banner" class="card hidden" style="padding: 12px 16px;">
        <div id="fl-status-text" style="font-size: 13px; font-weight: 600;"></div>
      </div>

      <div class="card">
        <div class="card-header" style="margin-bottom:10px;">
          <div>
            <h2>Discovery Engine &amp; Safety Mode</h2>
            <p class="hint" style="margin-bottom:0;">Recommended production default: <strong>Apify</strong> (zero scraping risk). Safe trial limits: <code>3/hr</code>, <code>8/day</code>, <code>9 AM&ndash;9 PM IST</code>.</p>
          </div>
          <span id="sg-oci-badge" class="status-pill status-neutral">Checking...</span>
        </div>
        <div class="row" style="gap:10px; justify-content:space-between;">
          <div class="row" style="flex:1; min-width:260px;">
            <select id="sg-provider" style="max-width:420px; margin:0;" onchange="saveScraperGuard()">
              <option value="apify">Apify Only (Current Default — Zero Scraping Risk)</option>
              <option value="hybrid">Hybrid (Free Stealth Posts + Apify Contacts)</option>
              <option value="stealth">100% Free Stealth (Posts + People + Company Email)</option>
            </select>
            <button type="button" class="btn sec sm" onclick="goTab('setup'); document.getElementById('reconnect-box').classList.remove('hidden'); document.getElementById('li-role-select').value='scraper'; onLinkedInRoleChange();">Connect Burner Scraper</button>
          </div>
          <div class="row">
            <span id="sg-ist-clock" class="hint" style="margin:0;"></span>
            <button id="btn-sg-adv" type="button" class="btn sec sm" onclick="toggleAdvancedGuard()">Advanced OCI Settings &#9662;</button>
          </div>
        </div>

        <div id="sg-advanced-box" class="hidden" style="margin-top:14px; padding-top:14px; border-top:1px solid var(--border);">
          <div class="grid-2">
            <div>
              <label for="sg-identities">Burner Scraper Labels (comma-separated)</label>
              <input id="sg-identities" placeholder="scraper-bot-1, scraper-bot-2" />
            </div>
            <div>
              <label for="sg-proxy">Scraper Proxy URL (Tailscale Home or Residential Proxy)</label>
              <input id="sg-proxy" type="text" placeholder="http://user:pass@host:port or http://tailscale-home:8888" />
            </div>
            <div class="grid-2">
              <div>
                <label for="sg-hour-cap">Searches / Hour / Bot</label>
                <input id="sg-hour-cap" type="number" min="1" max="20" value="3" />
              </div>
              <div>
                <label for="sg-day-cap">Searches / Day / Bot</label>
                <input id="sg-day-cap" type="number" min="1" max="50" value="8" />
              </div>
            </div>
            <div class="grid-2">
              <div>
                <label for="sg-start-hr">Active Start (IST Hour)</label>
                <input id="sg-start-hr" type="number" min="0" max="23" value="9" />
              </div>
              <div>
                <label for="sg-end-hr">Active End (IST Hour)</label>
                <input id="sg-end-hr" type="number" min="1" max="24" value="21" />
              </div>
            </div>
          </div>
          <div class="row" style="margin-top:10px; gap:16px;">
            <label style="display:flex; align-items:center; gap:8px; margin:0; cursor:pointer; font-size:12.5px;">
              <input id="sg-strict-iso" type="checkbox" style="width:auto;" />
              <span><strong>Strict Isolation:</strong> Never scrape with main <code>bd-bot-1</code> outreach account</span>
            </label>
            <label style="display:flex; align-items:center; gap:8px; margin:0; cursor:pointer; font-size:12.5px;">
              <input id="sg-req-proxy" type="checkbox" style="width:auto;" />
              <span><strong>OCI Cloud Guard:</strong> Block scraping if proxy URL is empty</span>
            </label>
            <button type="button" class="btn sm" onclick="saveScraperGuard()">Save Advanced Settings</button>
          </div>
          <div id="sg-health-table" style="margin-top: 12px;"></div>
        </div>
      </div>

      <div class="grid-2">
        <div class="card">
          <div class="card-header">
            <div>
              <h2>1. Free Post Search</h2>
              <p class="hint" style="margin-bottom:0;">Replaces Apify <code>memo23~linkedin-posts-scraper</code></p>
            </div>
            <span class="status-pill status-ok">$0 / run</span>
          </div>
          <label>Search Phrase / Keywords</label>
          <input id="fl-post-query" placeholder="e.g. hiring react developer, looking for staffing vendor" value="hiring react developer" />
          <div id="fl-quick-queries" class="query-chips" style="margin-top:8px;"></div>
          <div class="grid-2" style="margin-top:10px;">
            <div>
              <label>Sort Order</label>
              <select id="fl-post-sort">
                <option value="date_posted" selected>Latest (date_posted)</option>
                <option value="relevance">Top Match (relevance)</option>
              </select>
            </div>
            <div>
              <label>Max Posts (1&ndash;15)</label>
              <input id="fl-post-limit" type="number" min="1" max="15" value="5" />
            </div>
          </div>
          <label class="row" style="margin-top:10px; font-size:12.5px; cursor:pointer;">
            <input id="fl-post-expand" type="checkbox" checked style="width:auto;" /> Expand &ldquo;&hellip; more&rdquo; text on cards
          </label>
          <div class="row" style="margin-top:12px;">
            <button id="fl-btn-posts" class="btn" onclick="runFreeLab('posts')">Run Free Post Search</button>
          </div>
        </div>

        <div class="card">
          <div class="card-header">
            <div>
              <h2>2. Free People Search</h2>
              <p class="hint" style="margin-bottom:0;">Tests replacing Apify B2B People Finder (LinkedIn network visibility applies)</p>
            </div>
            <span class="status-pill status-ok">$0 / run</span>
          </div>
          <label>Title / Role / City Keywords</label>
          <input id="fl-people-query" placeholder="e.g. HR Manager Mumbai, Talent Acquisition Lead" value="HR Manager Mumbai" />
          <div style="margin-top:10px;">
            <label>Max People (1&ndash;10)</label>
            <input id="fl-people-limit" type="number" min="1" max="10" value="5" />
          </div>
          <div class="row" style="margin-top:12px;">
            <button id="fl-btn-people" class="btn" onclick="runFreeLab('people')">Run Free People Search</button>
          </div>

          <hr style="border:0; border-top:1px solid var(--border); margin:16px 0;" />

          <div class="card-header" style="margin-bottom:8px;">
            <div>
              <h2>3. Free Profile Enrichment</h2>
              <p class="hint" style="margin-bottom:0;">Replaces Apify <code>dev_fusion~Linkedin-Profile-Scraper</code></p>
            </div>
          </div>
          <label>LinkedIn Profile URL (<code>/in/...</code>)</label>
          <input id="fl-profile-url" placeholder="https://www.linkedin.com/in/..." />
          <div class="row" style="margin-top:10px;">
            <button id="fl-btn-profile" class="btn sec" onclick="runFreeLab('profile')">Enrich Single Profile</button>
          </div>
        </div>
      </div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>Posts Search Results <span id="fl-posts-meta" class="hint" style="font-weight:500;"></span></h2>
          </div>
          <button class="btn sec sm" onclick="toggleFreeLabRaw('posts')">Toggle Raw JSON</button>
        </div>
        <div id="fl-posts-results"><div class="empty">No Free Post Search run yet. Click <strong>Run Free Post Search</strong> above to test live LinkedIn extraction.</div></div>
        <pre id="fl-posts-raw" class="hidden" style="margin-top:12px; padding:12px; border-radius:8px; background:var(--soft); font-size:11.5px; overflow:auto; max-height:320px;"></pre>
      </div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>People Search Results <span id="fl-people-meta" class="hint" style="font-weight:500;"></span></h2>
          </div>
          <button class="btn sec sm" onclick="toggleFreeLabRaw('people')">Toggle Raw JSON</button>
        </div>
        <div id="fl-people-results"><div class="empty">No Free People Search run yet. Click <strong>Run Free People Search</strong> above to compare results &amp; check how many profiles are open vs masked.</div></div>
        <pre id="fl-people-raw" class="hidden" style="margin-top:12px; padding:12px; border-radius:8px; background:var(--soft); font-size:11.5px; overflow:auto; max-height:320px;"></pre>
      </div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>Profile Enrichment Result <span id="fl-profile-meta" class="hint" style="font-weight:500;"></span></h2>
          </div>
          <button class="btn sec sm" onclick="toggleFreeLabRaw('profile')">Toggle Raw JSON</button>
        </div>
        <div id="fl-profile-results"><div class="empty">No profile enriched yet. Paste any <code>/in/...</code> URL or click <strong>Enrich</strong> on any Post or People card above.</div></div>
        <pre id="fl-profile-raw" class="hidden" style="margin-top:12px; padding:12px; border-radius:8px; background:var(--soft); font-size:11.5px; overflow:auto; max-height:320px;"></pre>
      </div>
    </section>

    <!-- TAB 7: LIVE JOB & MAIL ANALYTICS (Zero Mock Data) -->
    <section id="tab-job-analytics" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Job Automation &amp; Mail Analytics</h2>
          <p id="ja-sub" class="section-sub">Live database telemetry: JD email ingestion, deduplication, Team Lead posting timestamps, and centralized mirror dispatches.</p>
        </div>
        <div class="row">
          <button id="ja-poll-btn" class="btn sec sm" onclick="pollMailNow()">Poll JD Inbox Now</button>
          <button class="btn sec sm" onclick="loadJobAnalytics()">Refresh Analytics</button>
        </div>
      </div>

      <div id="ja-mail-cards" class="stats" style="margin-bottom: 16px;"></div>
      <div id="ja-post-cards" class="stats" style="margin-bottom: 16px;"></div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>Daily Job Posts &amp; Fallbacks (Last 14 Days)</h2>
            <p class="hint" style="margin-bottom:0;">Hover or focus any day bar for live published vs text-fallback breakdown.</p>
          </div>
          <span id="ja-chart-readout" class="status-pill status-neutral">Live SQL Feed</span>
        </div>
        <div id="ja-daily-chart" style="display:flex; align-items:flex-end; gap:6px; height:120px; padding:12px 6px 6px; border-bottom:1px solid var(--border);"></div>
        <div id="ja-daily-labels" style="display:flex; justify-content:space-between; font-size:11px; color:var(--muted); margin-top:6px;"></div>
      </div>

      <div id="ja-tl-card" class="card">
        <div class="card-header">
          <div>
            <h2>Team Lead Activity &amp; Publish Breakdown</h2>
            <p class="hint" style="margin-bottom:0;">Each Team Lead's isolated LinkedIn connection status, drafts, published count, and last posted time.</p>
          </div>
        </div>
        <div id="ja-tl-table"></div>
      </div>

      <div id="ja-mail-card" class="card">
        <div class="card-header">
          <div>
            <h2>Inbound JD Email Ledger (Sender Name &amp; Deduplication)</h2>
            <p class="hint" style="margin-bottom:0;">Every email scanned from the JD inbox: sender name, JD classification, duplicate check, and LinkedIn post outcome.</p>
          </div>
        </div>
        <div id="ja-mail-table"></div>
      </div>

      <div class="card">
        <div class="card-header">
          <div>
            <h2>Publication Dispatch Timeline</h2>
            <p class="hint" style="margin-bottom:0;">Exact timestamps and outcomes for personal LinkedIn posts and centralized mirror posts.</p>
          </div>
        </div>
        <div id="ja-timeline-table"></div>
      </div>
    </section>

    <!-- TAB 8: TEAM LEADS & MAIL CONFIG (Admin Only) -->
    <section id="tab-team-mail" class="hidden">
      <div class="section-head">
        <div>
          <h2 class="section-title">Team Leads &amp; Automated JD Mailbox</h2>
          <p class="section-sub">Create isolated Team Lead accounts (each connects their own LinkedIn) and configure the dedicated IMAP inbox for hands-free JD auto-posting.</p>
        </div>
      </div>

      <div class="grid-2" style="align-items:start;">
        <div class="card">
          <div class="card-header">
            <div>
              <h2>1. Team Lead Accounts</h2>
              <p class="hint" style="margin-bottom:0;">TLs only see their own job posts, analytics, and personal LinkedIn setup. Their approved posts also mirror to your central corporate LinkedIn without extra AI generation.</p>
            </div>
          </div>
          <div class="grid-2">
            <div><label>Full Name</label><input id="tm-user-name" placeholder="e.g. Priya Sharma" /></div>
            <div><label>Login Email</label><input id="tm-user-email" type="email" placeholder="priya@zodiachr.in" /></div>
            <div><label>Password</label><input id="tm-user-pass" type="password" placeholder="Min 6 chars" /></div>
            <div>
              <label>Role</label>
              <select id="tm-user-role">
                <option value="tl">Team Lead (Personal LinkedIn + Central Mirror)</option>
                <option value="admin">Admin (Full Access)</option>
              </select>
            </div>
          </div>
          <div class="row" style="margin-bottom: 14px;">
            <button type="button" class="btn sm" onclick="createTeamLeadUser()">Create Account</button>
          </div>
          <div id="tm-users-table"></div>
        </div>

        <div class="card">
          <div class="card-header">
            <div>
              <h2>2. Dedicated JD Email Inbox (IMAP)</h2>
              <p class="hint" style="margin-bottom:0;">Polled automatically every 2 minutes. Genuine JD emails are deduplicated, formatted, poster-generated (or text-only if image fails), and posted cleanly.</p>
            </div>
            <span id="tm-mail-badge" class="status-pill status-neutral">Not Configured</span>
          </div>
          <div class="grid-2">
            <div><label>IMAP Host</label><input id="tm-imap-host" placeholder="imap.gmail.com" /></div>
            <div><label>IMAP Port</label><input id="tm-imap-port" type="number" value="993" /></div>
            <div><label>Mailbox Email / Username</label><input id="tm-imap-user" placeholder="jobs@yourcompany.com" /></div>
            <div><label>App Password</label><input id="tm-imap-pass" type="password" placeholder="Leave blank to keep existing password" /></div>
            <div><label>IMAP Folder</label><input id="tm-imap-folder" value="INBOX" /></div>
            <div style="display:flex; flex-direction:column; gap:8px; justify-content:center; padding-top:16px;">
              <label style="display:flex; align-items:center; gap:6px; margin:0; font-weight:500;"><input id="tm-mail-enabled" type="checkbox" style="width:auto;" /> Enable Auto-Polling</label>
              <label style="display:flex; align-items:center; gap:6px; margin:0; font-weight:500;"><input id="tm-mail-autopublish" type="checkbox" checked style="width:auto;" /> Auto-Publish JD Emails</label>
              <label style="display:flex; align-items:center; gap:6px; margin:0; font-weight:500;"><input id="tm-mail-withimg" type="checkbox" checked style="width:auto;" /> Generate Branded Poster (with Text Fallback)</label>
            </div>
          </div>
          <div class="row" style="margin-bottom: 14px;">
            <button type="button" class="btn sm" onclick="saveMailConfig()">Save Mail Settings</button>
            <button type="button" class="btn sec sm" onclick="testMailConnection()">Test IMAP Connection</button>
            <button type="button" class="btn sec sm" onclick="pollMailNow()">Poll Inbox Now</button>
          </div>
          <div id="tm-mail-msg" class="hint" style="margin-bottom: 12px;"></div>

          <div style="padding-top:12px; border-top:1px dashed var(--border);">
            <h3 style="margin:0 0 6px; font-size:13.5px;">Test JD Email Classification &amp; Deduplication</h3>
            <div class="grid-2">
              <div><label>Sender Name</label><input id="tm-test-sname" placeholder="Rahul Verma (HR Client)" /></div>
              <div><label>Sender Email</label><input id="tm-test-semail" placeholder="rahul@acme.com" /></div>
            </div>
            <label>Email Subject</label>
            <input id="tm-test-subject" placeholder="Urgent Requirement: Senior React Developer - Pune" style="margin-bottom:8px;" />
            <label>Email Body</label>
            <textarea id="tm-test-body" style="min-height:80px; margin-bottom:8px;" placeholder="Paste full job description email content here..."></textarea>
            <div class="row" style="justify-content:space-between;">
              <span class="hint" style="margin:0;">Processed automatically using your saved Mail Config above (Poster + Text Fallback).</span>
              <button type="button" class="btn sec sm" onclick="runIngestMailTest()">Analyze &amp; Ingest Test Email</button>
            </div>
            <div id="tm-test-result" class="hint" style="margin-top:8px;"></div>
          </div>
        </div>
      </div>
    </section>
      </div>
    </div>
  </div>

  <div id="toast" class="toast hidden"></div>

  <script>
    let state = null;
    let activeTab = 'leads';
    let leadFilter = 'ready';
    let dataView = 'contacts';
    const draftEdits = {};

    function esc(v) {
      return String(v ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
    }

    function notify(msg) {
      const el = document.getElementById('toast');
      el.textContent = msg;
      el.classList.remove('hidden');
      clearTimeout(window.__tt);
      window.__tt = setTimeout(() => el.classList.add('hidden'), 4200);
    }

    async function logoutDashboard() {
      try { await fetch('/api/auth/logout', { method: 'POST' }); } catch (_) {}
      window.location.href = '/login';
    }

    async function api(url, opts = {}) {
      const res = await fetch(url, { headers: { 'Content-Type': 'application/json' }, ...opts });
      if (res.status === 401) {
        window.location.href = '/login';
        throw new Error('Authentication required');
      }
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.detail || 'Request failed');
      return data;
    }

    function goTab(tab) {
      activeTab = tab;
      document.querySelector('.shell').classList.toggle('wide', tab === 'data' || tab === 'job-analytics');
      document.getElementById('header-inner').classList.toggle('wide', tab === 'data' || tab === 'job-analytics');
      const crumbs = {
        'leads': 'Growth & Pipeline / HR Buyer Leads',
        'post': 'Job Automation / Post Studio',
        'job-analytics': 'Job Automation / Live Analytics & Mail',
        'team-mail': 'Workspace / Team Leads & JD Mailbox',
        'contacts': 'Growth & Pipeline / Decision-Maker Contacts',
        'data': 'Growth & Pipeline / Spreadsheet & Export',
        'free-lab': 'Trial & Settings / Free Scraper Lab (Trial)',
        'setup': 'Workspace & Settings / LinkedIn Setup',
        'activity': 'Trial & Settings / Activity & Alerts',
      };
      const cr = document.getElementById('topbar-crumb');
      if (cr) cr.textContent = crumbs[tab] || 'Zodiac HR SaaS';
      ['leads', 'post', 'job-analytics', 'team-mail', 'contacts', 'data', 'free-lab', 'setup', 'activity'].forEach(t => {
        const navBtn = document.getElementById('nav-' + t);
        const tabEl = document.getElementById('tab-' + t);
        if (navBtn) navBtn.classList.toggle('active', t === tab);
        if (tabEl) tabEl.classList.toggle('hidden', t !== tab);
      });
      if (tab === 'data') renderDataSheet();
      if (tab === 'job-analytics') loadJobAnalytics();
      if (tab === 'team-mail') loadTeamAndMail();
      if (tab === 'free-lab') { renderFreeLabQuickQueries(); loadFreeLabState(); loadScraperGuard(); }
      if (tab === 'setup' && (!state || !state.user || state.user.role === 'admin')) {
        refreshWaBot(); refreshChatGPTStatus();
      }
    }

    function applyEditionAndRole(s) {
      const user = s.user || { role: 'admin', full_name: 'Admin' };
      const isAdmin = user.role === 'admin';
      const isPoster = String(s.app_edition || 'full') === 'poster';

      const rolePill = document.getElementById('user-role-pill');
      if (rolePill) {
        rolePill.textContent = `${isAdmin ? 'Admin' : 'Team Lead'} · ${user.full_name || user.email || ''}`;
        rolePill.className = 'status-pill ' + (isAdmin ? 'status-ok' : 'status-neutral');
      }
      const brandTitle = document.getElementById('brand-title');
      const brandSub = document.getElementById('brand-sub');
      const enginePill = document.getElementById('topbar-engine-pill');
      if (isPoster) {
        document.title = 'Zodiac LinkedIn Job Automation';
        if (brandTitle) brandTitle.textContent = 'Zodiac Job Poster';
        if (brandSub) brandSub.textContent = isAdmin ? 'Mail JD & Team Automation' : 'Team Lead Job Posting';
        if (enginePill) enginePill.textContent = isAdmin ? 'Edition: Job Automation' : 'Personal + Central Mirror';
      } else if (!isAdmin) {
        if (brandSub) brandSub.textContent = 'Team Lead Posting Portal';
        if (enginePill) enginePill.textContent = 'Personal + Central Mirror';
      }

      const hideScraper = isPoster || !isAdmin;
      ['leads', 'contacts', 'data', 'free-lab', 'activity'].forEach(t => {
        const nb = document.getElementById('nav-' + t);
        if (nb) nb.classList.toggle('hidden', hideScraper);
      });
      const navGrp = document.getElementById('nav-grp-growth');
      if (navGrp) navGrp.textContent = hideScraper ? 'Job Automation' : 'Growth & Pipeline';
      const tmNav = document.getElementById('nav-team-mail');
      if (tmNav) tmNav.classList.toggle('hidden', !isAdmin);

      // Team Lead workspace isolation inside Setup & Post Studio
      const hideIfTL = [
        'ps-admin-gates', 'ps-memory-card', 'ps-tg-hint',
        'setup-admin-cards', 'li-role-wrap', 'setup-connect-toggle',
        'ja-poll-btn', 'ja-tl-card', 'ja-mail-card', 'ja-mail-cards',
      ];
      hideIfTL.forEach(id => {
        const el = document.getElementById(id);
        if (el) el.classList.toggle('hidden', !isAdmin);
      });
      const tlNote = document.getElementById('ps-tl-mirror-note');
      if (tlNote) tlNote.classList.toggle('hidden', isAdmin);

      if (isPoster && isAdmin) {
        // Hide lead-gen only cards inside Setup for Job Poster Edition
        ['setup-card-clients', 'setup-card-whatsapp'].forEach(id => {
          const el = document.getElementById(id);
          if (el) el.classList.add('hidden');
        });
      }

      if (!window.__initTabDone) {
        window.__initTabDone = true;
        if (!isAdmin) {
          goTab('post');
        } else if (isPoster) {
          goTab('job-analytics');
        }
      }
    }

    function setFilter(f) {
      leadFilter = f;
      ['ready', 'review', 'sent', 'rejected', 'all'].forEach(k => {
        const el = document.getElementById('f-' + k);
        if (el) el.className = 'chip ' + (k === f ? 'active' : '');
      });
      if (state) renderLeads(state.leads || [], true);
    }

    function toggleReconnect() {
      document.getElementById('reconnect-box').classList.toggle('hidden');
    }

    function toggleCookieMode() {
      document.getElementById('cookie-login-box').classList.toggle('hidden');
    }

    function onLinkedInRoleChange() {
      const roleEl = document.getElementById('li-role-select');
      const idEl = document.getElementById('li-identity');
      if (!roleEl || !idEl) return;
      if (roleEl.value === 'scraper') {
        idEl.value = 'scraper-bot-1';
      } else {
        idEl.value = (state && state.flags && state.flags.identity_name) ? state.flags.identity_name : 'bd-bot-1';
      }
    }

    async function loginWithPassword() {
      const email = document.getElementById('li-email').value.trim();
      const password = document.getElementById('li-pass').value;
      const roleEl = document.getElementById('li-role-select');
      const is_scraper = Boolean(roleEl && roleEl.value === 'scraper');
      const identity_name = document.getElementById('li-identity').value.trim() || (is_scraper ? 'scraper-bot-1' : 'bd-bot-1');
      const msg = document.getElementById('verify-msg');
      if (!email || !password) {
        notify('Enter your LinkedIn email and password.');
        return;
      }
      msg.textContent = is_scraper ? `Signing into burner scraper (${identity_name})...` : 'Signing into LinkedIn...';
      try {
        const res = await api('/api/linkedin/login', {
          method: 'POST',
          body: JSON.stringify({ identity_name, email, password, is_scraper }),
        });
        document.getElementById('li-pass').value = '';
        if (res.status === 'connected') {
          document.getElementById('pin-box').classList.add('hidden');
          document.getElementById('approval-box').classList.add('hidden');
          msg.textContent = res.detail;
          notify('LinkedIn connected!');
          await refreshState();
        } else if (res.status === 'needs_code') {
          document.getElementById('pin-box').classList.remove('hidden');
          document.getElementById('approval-box').classList.add('hidden');
          msg.textContent = res.detail;
          notify('Enter the verification code sent by LinkedIn.');
        } else if (res.status === 'needs_approval') {
          document.getElementById('approval-box').classList.remove('hidden');
          document.getElementById('pin-box').classList.add('hidden');
          msg.textContent = res.detail;
          notify('Approve the sign-in in your LinkedIn app, then click Check Approval.');
        } else {
          msg.textContent = res.detail || 'Could not sign in.';
          if (res.status === 'challenge') {
            document.getElementById('cookie-login-box').classList.remove('hidden');
          }
        }
      } catch (e) {
        document.getElementById('li-pass').value = '';
        msg.textContent = 'Sign-in error: ' + e.message;
        notify(e.message);
      }
    }

    async function checkLoginApproval() {
      const msg = document.getElementById('verify-msg');
      msg.textContent = 'Checking LinkedIn app approval...';
      try {
        const res = await api('/api/linkedin/login-check', { method: 'POST' });
        if (res.status === 'connected') {
          document.getElementById('approval-box').classList.add('hidden');
          msg.textContent = res.detail;
          notify('LinkedIn connected!');
          await refreshState();
        } else {
          msg.textContent = res.detail || 'Still waiting for approval.';
          notify('Tap Yes in your LinkedIn app, then click Check Approval again.');
        }
      } catch (e) {
        msg.textContent = e.message;
        notify(e.message);
      }
    }

    async function submitLoginCode() {
      const code = document.getElementById('li-code').value.trim();
      const msg = document.getElementById('verify-msg');
      if (!code) { notify('Enter the verification code.'); return; }
      msg.textContent = 'Verifying code...';
      try {
        const res = await api('/api/linkedin/login-code', {
          method: 'POST',
          body: JSON.stringify({ code }),
        });
        document.getElementById('li-code').value = '';
        document.getElementById('pin-box').classList.add('hidden');
        msg.textContent = res.detail;
        notify('LinkedIn connected!');
        await refreshState();
      } catch (e) {
        msg.textContent = e.message;
        notify(e.message);
      }
    }

    function statusBadge(st, score, priority) {
      const sc = score !== null && score !== undefined ? ` (${score}/100)` : '';
      if (priority === 'HOT') return `<span class="status-pill status-ok">HOT${sc}</span>`;
      if (priority === 'WARM' || st === 'qualified') return `<span class="status-pill status-ok">${priority || 'WARM'}${sc}</span>`;
      if (priority === 'REVIEW' || st === 'review') return `<span class="status-pill status-warn">REVIEW${sc}</span>`;
      if (st === 'actioned') return `<span class="status-pill status-ok">Sent${sc}</span>`;
      if (st === 'new') return `<span class="status-pill status-warn">Checking...</span>`;
      if (st === 'duplicate') return `<span class="status-pill status-neutral">Duplicate</span>`;
      return `<span class="status-pill status-neutral">${esc(priority || 'REJECT')}${sc}</span>`;
    }

    async function refreshState() {
      try {
        const s = await api('/api/state');
        state = s;
        applyEditionAndRole(s);

        const liOk = s.flags.cookie_connected;
        const prof = s.flags.linkedin_profile || {};
        const profName = (prof.name || '').trim();
        const badge = document.getElementById('li-badge');
        badge.textContent = liOk ? (profName ? `LinkedIn: ${profName}` : 'LinkedIn: Connected') : 'LinkedIn: Not Connected';
        badge.className = 'status-pill ' + (liOk ? 'status-ok' : 'status-warn');

        const sBadge = document.getElementById('setup-li-status');
        sBadge.textContent = liOk
          ? (profName ? `Connected: ${profName}` : `Connected (${s.flags.identity_name})`)
          : 'Not Connected';
        sBadge.className = 'status-pill ' + (liOk ? 'status-ok' : 'status-warn');

        const detailEl = document.getElementById('li-profile-detail');
        if (detailEl) {
          if (liOk && profName) {
            const hl = prof.headline ? ` — ${esc(prof.headline)}` : '';
            const lnk = prof.profile_url ? ` · <a href="${esc(prof.profile_url)}" target="_blank" style="color:var(--brand); font-weight:600;">View profile</a>` : '';
            detailEl.innerHTML = `Active LinkedIn account (<code>${esc(s.flags.identity_name)}</code>): <strong>${esc(profName)}</strong>${hl}${lnk}`;
          } else if (liOk) {
            detailEl.innerHTML = `Session saved under <code>${esc(s.flags.identity_name)}</code>. Click <strong>Test Connection</strong> to show which LinkedIn profile is signed in.`;
          } else {
            detailEl.textContent = 'No LinkedIn account signed in right now. Click Connect / Switch Account to sign in.';
          }
        }
        const idInput = document.getElementById('li-identity');
        if (idInput && document.activeElement !== idInput && s.flags.identity_name) {
          idInput.value = s.flags.identity_name;
        }

        const actionsOn = s.flags.enable_linkedin_actions;
        const safeBtn = document.getElementById('btn-safe-mode');
        safeBtn.textContent = actionsOn ? 'Sending: ON' : 'Sending: OFF (Safe Mode)';
        safeBtn.style.background = actionsOn ? '#d97706' : 'rgba(22,36,9,0.12)';
        safeBtn.style.color = actionsOn ? '#fff' : 'var(--accent-ink)';

        const postingOn = Boolean(s.flags.enable_linkedin_posting);
        const postGateBtn = document.getElementById('btn-posting-gate');
        if (postGateBtn) {
          postGateBtn.textContent = postingOn ? 'Posting: ON' : 'Posting: OFF (Safe Mode)';
          postGateBtn.className = postingOn ? 'btn warn' : 'btn sec';
        }
        const imagesOn = Boolean(s.flags.enable_post_images);
        const imgGateBtn = document.getElementById('btn-image-gate');
        if (imgGateBtn) {
          imgGateBtn.textContent = imagesOn ? 'Post Images: ON (Poster)' : 'Post Images: OFF (Text Only)';
          imgGateBtn.className = imagesOn ? 'btn' : 'btn sec';
        }
        const provSel = document.getElementById('cgpt-provider-select');
        if (provSel && s.flags.image_provider) provSel.value = s.flags.image_provider;
        const provKill = document.getElementById('btn-cgpt-kill');
        if (provKill) {
          const pOn = Boolean(s.flags.enable_image_provider);
          provKill.textContent = pOn ? 'Provider: ON' : 'Provider: PAUSED';
          provKill.className = pOn ? 'btn sec sm' : 'btn warn sm';
        }
        if (s.image_status) renderImageWorkerStatus(s.image_status);
        const capEl = document.getElementById('ps-daily-cap');
        if (capEl && s.rate_limits && s.rate_limits.post !== undefined) {
          capEl.textContent = Number(s.rate_limits.post) > 0 ? `${s.rate_limits.post}/day` : 'Unlimited';
        }
        const connectBox = document.getElementById('opt-send-connect');
        if (connectBox) connectBox.checked = Boolean(s.flags.enable_linkedin_connect);

        const leads = s.leads || [];
        const lm = s.lead_metrics || {};
        const readyCount = lm.qualified_leads ?? leads.filter(l => l.status === 'qualified').length;
        const postDrafts = s.post_drafts || [];
        const pendingPostCount = postDrafts.filter(d => d.status === 'awaiting_approval').length;
        document.getElementById('st-ready').textContent = readyCount;
        document.getElementById('st-total').textContent = lm.total_discovered ?? leads.length;
        const stHot = document.getElementById('st-hot');
        if (stHot) stHot.textContent = `${lm.hot_leads || 0} / ${lm.warm_leads || 0}`;
        const stRev = document.getElementById('st-review');
        if (stRev) stRev.textContent = lm.review_leads || 0;
        const stRej = document.getElementById('st-rejected');
        if (stRej) stRej.textContent = `${lm.rejected_posts || 0} / ${lm.duplicates_removed || 0}`;
        document.getElementById('st-sent').textContent = leads.filter(l => l.status === 'actioned').length;
        const bdEl = document.getElementById('ld-breakdown-content');
        if (bdEl) {
          const fmtMap = obj => Object.entries(obj || {}).map(([k, v]) => `<code>${esc(k)}</code>: ${v}`).join(' · ') || 'None yet';
          bdEl.innerHTML =
            `<div><strong>By HR Category:</strong> ${fmtMap(lm.by_category)}</div>` +
            `<div style="margin-top:4px;"><strong>By Location:</strong> ${fmtMap(lm.by_location)}</div>` +
            `<div style="margin-top:4px;"><strong>By Industry:</strong> ${fmtMap(lm.by_industry)}</div>` +
            `<div style="margin-top:4px;"><strong>By Date:</strong> ${fmtMap(lm.by_date)}</div>`;
        }
        document.getElementById('nav-leads-cnt').textContent = readyCount;
        const navPostCnt = document.getElementById('nav-post-cnt');
        if (navPostCnt) navPostCnt.textContent = pendingPostCount;
        document.getElementById('nav-contacts-cnt').textContent = (s.prospects || []).length;

        renderBento(s, lm, leads, postDrafts, readyCount, pendingPostCount);

        const searchInput = document.getElementById('searches-input');
        if (searchInput && document.activeElement !== searchInput) {
          searchInput.value = (s.searches || []).join('\n');
        }
        renderSearchChips(s.searches || []);

        renderLeads(leads);
        renderPostStudio(postDrafts, s.post_memory || {});
        renderContacts(s.prospects || []);
        renderDataSheet();
        renderClients(s.clients || []);
        renderActivity(s.actions || [], s.replies || [], s.audit_log || []);
        if (activeTab === 'job-analytics') loadJobAnalytics();
      } catch (e) {
        notify('Could not refresh: ' + e.message);
      }
    }

    function renderBento(s, lm, leads, postDrafts, readyCount, pendingPostCount) {
      const prof = (s.flags && s.flags.linkedin_profile) || {};
      const acctEl = document.getElementById('bento-account');
      if (acctEl) {
        const rawName = (prof.name || '').trim();
        acctEl.textContent = rawName ? rawName.split(/\s+/)[0] : 'Zodiac HR';
      }

      // 14-day discovery activity strip from lead_metrics.by_date & leads
      const barsEl = document.getElementById('bento-bars');
      const readoutEl = document.getElementById('bento-bar-readout');
      const startEl = document.getElementById('bento-bars-start');
      if (barsEl) {
        const qualByDay = { ...(lm.by_date || {}) };
        const totalByDay = {};
        (leads || []).forEach(l => {
          const dKey = String(l.post_published_at || l.detected_at || '').slice(0, 10);
          if (!dKey || !/^\d{4}-\d{2}-\d{2}$/.test(dKey)) return;
          totalByDay[dKey] = (totalByDay[dKey] || 0) + 1;
        });
        const days = [];
        const today = new Date();
        for (let i = 13; i >= 0; i--) {
          const dt = new Date(today);
          dt.setDate(dt.getDate() - i);
          const iso = dt.toISOString().slice(0, 10);
          const lbl = dt.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
          const qCnt = Number(qualByDay[iso] || 0);
          const tCnt = Math.max(qCnt, Number(totalByDay[iso] || 0));
          days.push({ iso, lbl, total: tCnt, qual: qCnt });
        }
        if (startEl && days.length) startEl.textContent = days[0].lbl;
        const maxDay = Math.max(1, ...days.map(d => d.total));
        const sig = JSON.stringify(days);
        if (barsEl.dataset.sig !== sig) {
          barsEl.dataset.sig = sig;
          barsEl.innerHTML = days.map((d, idx) => {
            const h = d.total > 0 ? Math.round(18 + (d.total / maxDay) * 82) : 10;
            const bg = d.qual > 0 ? 'var(--accent)' : (d.total > 0 ? 'var(--accent2)' : 'var(--border-strong)');
            const op = d.total > 0 ? (0.45 + (d.total / maxDay) * 0.55).toFixed(2) : '0.35';
            return `<button type="button" class="bento-bar" data-idx="${idx}" aria-label="${esc(d.lbl)}: ${d.qual} qualified of ${d.total} posts" style="height:${h}%; background:${bg}; opacity:${op};"></button>`;
          }).join('');
          barsEl.querySelectorAll('.bento-bar').forEach(btn => {
            const idx = Number(btn.dataset.idx);
            const d = days[idx];
            const show = () => { if (readoutEl) readoutEl.textContent = `${d.lbl} · ${d.qual} buyers / ${d.total} scanned`; };
            btn.addEventListener('pointerenter', show);
            btn.addEventListener('focus', show);
          });
          barsEl.onpointerleave = () => { if (readoutEl) readoutEl.textContent = 'Daily Buyer Signal'; };
        }
      }

      // HR Service Category Allocation bar
      const allocBar = document.getElementById('bento-alloc-bar');
      const allocLeg = document.getElementById('bento-alloc-legend');
      const allocTot = document.getElementById('bento-alloc-total');
      if (allocBar && allocLeg) {
        const catMap = lm.by_category || {};
        const entries = Object.entries(catMap).sort((a, b) => b[1] - a[1]);
        const sum = entries.reduce((acc, [, v]) => acc + Number(v || 0), 0);
        if (allocTot) allocTot.textContent = `${sum} ${sum === 1 ? 'lead' : 'leads'}`;
        const palette = ['var(--accent)', 'var(--accent2)', '#60a5fa', '#94a3b8', '#475569'];
        const niceLabel = k => {
          const raw = String(k || 'general_hr').toLowerCase();
          if (raw === 'noise' || raw === 'other' || raw === 'general') return 'General HR';
          return raw.replace(/_/g, ' ').replace(/\b\w/g, c => c.toUpperCase());
        };
        if (!entries.length || sum === 0) {
          allocBar.innerHTML = `<span class="bento-alloc-seg" style="flex:1; background:var(--border-strong); opacity:0.4;"></span>`;
          allocLeg.innerHTML = `<li style="grid-column:span 2; color:var(--muted);">Run lead discovery to populate HR service mix.</li>`;
        } else {
          const top = entries.slice(0, 4);
          const rest = entries.slice(4).reduce((acc, [, v]) => acc + Number(v || 0), 0);
          if (rest > 0) top.push(['other', rest]);
          allocBar.innerHTML = top.map(([k, v], i) => `<span class="bento-alloc-seg" title="${esc(niceLabel(k))}: ${v}" style="flex-basis:${((v / sum) * 100).toFixed(1)}%; background:${palette[i % palette.length]};"></span>`).join('');
          allocLeg.innerHTML = top.map(([k, v], i) => `
            <li>
              <span class="bento-dot-lbl"><span class="bento-dot" style="background:${palette[i % palette.length]};"></span>${esc(niceLabel(k))}</span>
              <span class="mono" style="color:var(--muted);">${((v / sum) * 100).toFixed(0)}%</span>
            </li>
          `).join('');
        }
      }

      // Highlight Lime Tile (AI Signal + Quota)
      const totalDisc = Number(lm.total_discovered ?? leads.length ?? 0);
      const sigRate = totalDisc > 0 ? Math.round((readyCount / totalDisc) * 100) : 0;
      const sigEl = document.getElementById('bento-signal-rate');
      if (sigEl) sigEl.textContent = `${sigRate}%`;
      const scored = (leads || []).map(l => Number(l.relevance_score)).filter(n => Number.isFinite(n) && n > 0);
      const avgScore = scored.length ? Math.round(scored.reduce((a, b) => a + b, 0) / scored.length) : null;
      const avgEl = document.getElementById('bento-avg-score');
      if (avgEl) avgEl.textContent = avgScore !== null ? `Avg relevance: ${avgScore}/100` : 'Qualification signal rate';

      const sentCount = (leads || []).filter(l => l.status === 'actioned').length;
      const dailyLimit = Number((s.rate_limits && (s.rate_limits.comment || s.rate_limits.dm)) || 20);
      const qPct = dailyLimit > 0 ? Math.min(100, Math.round((sentCount / dailyLimit) * 100)) : 0;
      const qtEl = document.getElementById('bento-quota-text');
      if (qtEl) qtEl.textContent = `${sentCount} / ${dailyLimit}`;
      const qbEl = document.getElementById('bento-quota-bar');
      if (qbEl) qbEl.style.width = `${qPct}%`;
      const pqEl = document.getElementById('bento-post-queue');
      if (pqEl) pqEl.textContent = String(pendingPostCount || 0);
      const modeEl = document.getElementById('bento-agent-mode');
      if (modeEl) modeEl.textContent = (s.flags && s.flags.enable_linkedin_actions) ? 'Auto Send' : 'Safe Mode';
    }

    function renderSearchChips(queries) {
      const box = document.getElementById('search-chips');
      if (!box) return;
      if (!queries.length) {
        box.innerHTML = '<span class="hint" style="margin:0;">No search phrases configured yet. Add one below to find LinkedIn hiring posts.</span>';
        return;
      }
      box.innerHTML = queries.map((q, idx) => `
        <span class="query-pill">
          <span>${esc(q)}</span>
          <button type="button" title="Remove search phrase" aria-label="Remove ${esc(q)}" onclick="removeSearchQuery(${idx})">&times;</button>
        </span>
      `).join('');
    }

    function toggleBulkSearches() {
      const structBox = document.getElementById('search-structured-box');
      const bulkBox = document.getElementById('search-bulk-box');
      const btn = document.getElementById('btn-bulk-searches');
      const showBulk = bulkBox.classList.contains('hidden');
      bulkBox.classList.toggle('hidden', !showBulk);
      structBox.classList.toggle('hidden', showBulk);
      btn.textContent = showBulk ? 'Structured View' : 'Bulk Edit';
    }

    async function persistSearchQueries(queries, message) {
      try {
        await api('/api/searches', { method: 'PUT', body: JSON.stringify({ queries }) });
        notify(message || 'Saved search phrases.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function addSearchQuery() {
      const input = document.getElementById('search-add-input');
      const phrase = (input ? input.value : '').trim();
      if (!phrase) {
        notify('Enter a LinkedIn search phrase first.');
        return;
      }
      const existing = (state && Array.isArray(state.searches)) ? [...state.searches] : [];
      if (existing.includes(phrase)) {
        notify('That search phrase is already added.');
        return;
      }
      existing.push(phrase);
      input.value = '';
      await persistSearchQueries(existing, 'Added search phrase.');
    }

    async function removeSearchQuery(index) {
      const existing = (state && Array.isArray(state.searches)) ? [...state.searches] : [];
      existing.splice(index, 1);
      await persistSearchQueries(existing, 'Removed search phrase.');
    }

    function onDraftInput(postId) {
      const c = document.getElementById(`dc-${postId}`);
      const d = document.getElementById(`dd-${postId}`);
      const dmText = d ? d.value : '';
      draftEdits[postId] = {
        comment: c ? c.value : '',
        dm: dmText,
        dirty: true,
      };
      const stEl = document.getElementById(`ds-${postId}`);
      if (stEl) stEl.textContent = 'Unsaved edits';
      const cntEl = document.getElementById(`dm-len-${postId}`);
      if (cntEl) cntEl.textContent = `${dmText.length}/400`;
    }

    async function loadSmartQueries() {
      try {
        const res = await api('/api/leads/smart-queries?syntax=plain');
        const smart = res.queries || [];
        const existing = (state && Array.isArray(state.searches)) ? [...state.searches] : [];
        const merged = Array.from(new Set([...existing, ...smart]));
        await persistSearchQueries(merged, `Loaded ${merged.length} smart buying-intent queries.`);
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function updateLeadFollowUp(postId, statusVal) {
      try {
        await api(`/api/leads/${postId}/follow-up`, {
          method: 'PUT',
          body: JSON.stringify({ follow_up_status: statusVal }),
        });
        notify(`Updated Lead #${postId} status to ${statusVal}.`);
      } catch (e) { notify('Error: ' + e.message); }
    }

    function renderLeads(leads, force = false) {
      const box = document.getElementById('leads-list');
      if (!force && box && document.activeElement && box.contains(document.activeElement)) {
        return;
      }
      const qSearch = (document.getElementById('lf-search')?.value || '').trim().toLowerCase();
      const qCat = document.getElementById('lf-category')?.value || '';
      const qFresh = parseInt(document.getElementById('lf-freshness')?.value || '0', 10);
      const qUrg = document.getElementById('lf-urgency')?.value || '';
      const qMin = parseInt(document.getElementById('lf-min-score')?.value || '0', 10);
      const nowMs = Date.now();

      let list = leads.filter(l => !l.is_duplicate && l.status !== 'duplicate');
      if (leadFilter === 'ready') list = list.filter(l => l.status === 'qualified' || l.priority === 'HOT' || l.priority === 'WARM');
      else if (leadFilter === 'review') list = list.filter(l => l.status === 'review' || l.priority === 'REVIEW');
      else if (leadFilter === 'sent') list = list.filter(l => l.status === 'actioned');
      else if (leadFilter === 'rejected') list = list.filter(l => l.status === 'ignored' || l.status === 'low_score' || l.priority === 'REJECT');

      list = list.filter(l => {
        if (qCat && (l.service_category || '') !== qCat) return false;
        if (qUrg && (l.urgency || '') !== qUrg) return false;
        if (qMin && Number(l.lead_score || 0) < qMin) return false;
        if (qFresh > 0) {
          const dt = new Date(l.post_published_at || l.detected_at || 0).getTime();
          if (!dt || (nowMs - dt) > qFresh * 86400 * 1000) return false;
        }
        if (qSearch) {
          const hay = [l.author_name, l.company, l.industry, l.location, l.required_service, l.evidence_quote, l.post_text].join(' ').toLowerCase();
          if (!hay.includes(qSearch)) return false;
        }
        return true;
      });

      if (!list.length) {
        const msg = leadFilter === 'ready'
          ? 'No HOT or WARM buyer leads match the active filters right now.'
          : 'Nothing matches these filters yet.';
        box.innerHTML = `<div class="empty">${msg}</div>`;
        return;
      }

      box.innerHTML = list.map(l => {
        const shortText = (l.post_text || '').length > 280 ? l.post_text.slice(0, 280) + '...' : (l.post_text || '');
        const edit = draftEdits[l.id];
        const commentVal = (edit && edit.dirty) ? edit.comment : (l.drafted_comment || '');
        const dmVal = (edit && edit.dirty) ? edit.dm : (l.drafted_dm || '');
        const showDraftBox = l.status === 'qualified' || l.status === 'review' || Boolean(commentVal || dmVal);
        const fu = l.follow_up_status || 'new';
        return `
          <div class="lead">
            <div class="lead-head">
              <div>
                <div class="lead-name">${esc(l.author_name || 'LinkedIn User')} ${l.company ? `&middot; <span style="color:var(--primary);">${esc(l.company)}</span>` : ''}</div>
                <div class="lead-role">${esc(l.author_headline || '')}${l.location ? ` &middot; ${esc(l.location)}` : ''}${l.post_published_at ? ` &middot; ${esc(l.post_published_at.slice(0, 10))}` : ''}</div>
              </div>
              <div class="row">
                ${l.service_category && l.service_category !== 'noise' ? `<span class="status-pill status-neutral">${esc(l.service_category)}</span>` : ''}
                ${statusBadge(l.status, l.lead_score, l.priority)}
              </div>
            </div>
            ${(l.evidence_quote || l.reason) ? `
              <div style="margin-bottom:8px; padding:8px 10px; border-radius:8px; background:var(--soft); border:1px solid var(--border); font-size:12.5px;">
                <div><strong>Buyer Intent:</strong> <code>${esc(l.buyer_intent || '—')}</code> &middot; <strong>Need:</strong> ${esc(l.required_service || l.role || '—')}${l.urgency && l.urgency !== 'not_specified' ? ` &middot; <strong>Urgency:</strong> ${esc(l.urgency)}` : ''}${l.contact_info ? ` &middot; <strong>Contact:</strong> <code>${esc(l.contact_info)}</code>` : ''}</div>
                ${l.evidence_quote ? `<div style="margin-top:4px; color:var(--text-secondary);"><strong>Evidence:</strong> &ldquo;${esc(l.evidence_quote)}&rdquo;</div>` : ''}
                ${l.reason ? `<div class="hint" style="margin:3px 0 0;">${esc(l.reason)}</div>` : ''}
              </div>
            ` : ''}
            <div class="lead-body">${esc(shortText)}</div>
            ${showDraftBox ? `
              <div class="draft-box">
                ${l.matched_client_name ? `<div class="hint" style="margin-bottom:10px;">Matched experience: <strong>${esc(l.matched_client_name)}</strong></div>` : ''}
                <div class="draft-grid">
                  <div>
                    <label for="dc-${l.id}">Suggested Comment (Editable)</label>
                    <textarea id="dc-${l.id}" oninput="onDraftInput(${l.id})" placeholder="Write or edit the LinkedIn comment...">${esc(commentVal)}</textarea>
                  </div>
                  <div>
                    <div class="row" style="justify-content:space-between;margin-bottom:5px;">
                      <label for="dd-${l.id}" style="margin-bottom:0;">Suggested Direct Message (Editable)</label>
                      <span id="dm-len-${l.id}" style="font-size:11px;color:var(--muted);">${dmVal.length}/400</span>
                    </div>
                    <textarea id="dd-${l.id}" maxlength="400" oninput="onDraftInput(${l.id})" placeholder="Write or edit the LinkedIn message / connection note...">${esc(dmVal)}</textarea>
                  </div>
                </div>
                <div class="row" style="justify-content:space-between;margin-top:10px;">
                  <span id="ds-${l.id}" style="font-size:12px;color:var(--muted);">${edit && edit.dirty ? 'Unsaved edits' : ''}</span>
                  <button type="button" class="btn sec sm" onclick="saveDraft(${l.id})">Save Draft</button>
                </div>
              </div>
            ` : ''}
            <div class="row" style="justify-content:space-between;">
              <div class="row">
                ${l.post_url ? `<a class="btn sec sm" href="${esc(l.post_url)}" target="_blank">Open Post</a>` : ''}
                ${l.status === 'qualified' ? `<button class="btn sm" onclick="sendReply(${l.id})">Approve &amp; Send on LinkedIn</button>` : ''}
                ${l.status !== 'qualified' ? `<button class="btn sec sm" onclick="recheck(${l.id})">Re-check</button>` : ''}
              </div>
              <div class="row">
                <span class="hint" style="margin:0; font-size:11.5px;">Follow-up:</span>
                <select class="sel" style="padding:4px 8px; font-size:12px;" onchange="updateLeadFollowUp(${l.id}, this.value)">
                  ${['new', 'reviewing', 'approved', 'contacted', 'replied', 'closed', 'rejected'].map(opt => `<option value="${opt}" ${fu === opt ? 'selected' : ''}>${opt}</option>`).join('')}
                </select>
              </div>
            </div>
          </div>
        `;
      }).join('');
    }

    function renderClients(clients) {
      const tb = document.getElementById('clients-tbody');
      if (!clients.length) {
        tb.innerHTML = '<tr><td colspan="6" style="color:var(--muted);">No examples added yet.</td></tr>';
        return;
      }
      tb.innerHTML = clients.map(c => `
        <tr>
          <td>${esc(c.industry)}</td>
          <td>${esc(c.role_placed)}</td>
          <td>${esc(c.client_name)}</td>
          <td>${esc((c.key_skills || []).join(', '))}</td>
          <td>${c.anonymised ? 'Private' : 'Public'}</td>
          <td><button class="btn sec sm" onclick="removeClient(${c.id})">Remove</button></td>
        </tr>
      `).join('');
    }

    function renderActivity(actions, replies, logs) {
      const box = document.getElementById('activity-list');
      const items = [];
      replies.forEach(r => items.push({ time: r.replied_at || '', type: 'Reply Received', text: `${r.author_name || 'Someone'}: ${r.reply_text}` }));
      actions.forEach(a => items.push({ time: a.created_at || '', type: `Outreach (${a.action_type})`, text: `Post #${a.post_id} — ${a.status}${a.error ? ': ' + a.error : ''}` }));
      logs.slice(0, 15).forEach(g => items.push({ time: g.created_at || '', type: g.level, text: g.message }));

      if (!items.length) {
        box.innerHTML = '<div class="empty" style="border:0;border-radius:0;">No activity yet.</div>';
        return;
      }
      function evtBadge(t) {
        const up = String(t || '').toUpperCase();
        if (up.includes('ERROR') || up.includes('CRITICAL')) return `<span class="status-pill status-err" style="padding:2px 8px;font-size:11px;">${esc(t)}</span>`;
        if (up.includes('WARNING')) return `<span class="status-pill status-warn" style="padding:2px 8px;font-size:11px;">${esc(t)}</span>`;
        if (up.includes('REPLY') || up.includes('OUTREACH')) return `<span class="status-pill status-ok" style="padding:2px 8px;font-size:11px;">${esc(t)}</span>`;
        return `<span class="status-pill status-neutral" style="padding:2px 8px;font-size:11px;">${esc(t)}</span>`;
      }
      box.innerHTML = `<div style="overflow-x:auto;"><table><thead><tr><th>When</th><th>Event</th><th>Details</th></tr></thead><tbody>` +
        items.map(i => `
          <tr>
            <td style="white-space:nowrap; color:var(--muted);">${esc((i.time || '').slice(0,16).replace('T',' '))}</td>
            <td>${evtBadge(i.type)}</td>
            <td>${esc(i.text)}</td>
          </tr>
        `).join('') + '</tbody></table></div>';
    }

    async function findNewLeads() {
      try {
        if (state && !state.flags.enable_linkedin_scraping) {
          await api('/api/settings/gates', { method: 'POST', body: JSON.stringify({ enable_linkedin_scraping: true }) });
        }
        await api('/trigger/watcher', { method: 'POST' });
        notify('Searching LinkedIn for new posts. Results will appear in ~30–60 seconds.');
        setTimeout(refreshState, 4000);
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function toggleSafeMode() {
      if (!state) return;
      const next = !state.flags.enable_linkedin_actions;
      try {
        await api('/api/settings/gates', { method: 'POST', body: JSON.stringify({ enable_linkedin_actions: next }) });
        notify(next ? 'Sending is now ON. You can approve replies on leads.' : 'Safe Mode ON. Nothing will be sent to LinkedIn.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function toggleConnectMode() {
      const box = document.getElementById('opt-send-connect');
      const next = Boolean(box && box.checked);
      try {
        await api('/api/settings/gates', { method: 'POST', body: JSON.stringify({ enable_linkedin_connect: next }) });
        notify(next ? 'Connection requests enabled.' : 'Connection requests disabled (comments only).');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function saveLinkedIn() {
      const identity_name = document.getElementById('li-identity').value.trim();
      const li_at = document.getElementById('li-at-input').value.trim();
      const roleEl = document.getElementById('li-role-select');
      const is_scraper = Boolean(roleEl && roleEl.value === 'scraper');
      try {
        await api('/api/linkedin/connect', { method: 'POST', body: JSON.stringify({ identity_name, li_at, is_scraper }) });
        document.getElementById('li-at-input').value = '';
        if (is_scraper) {
          notify(`Saved scraper cookie under ${identity_name}. Main outreach account untouched!`);
          await loadScraperGuard();
        } else {
          notify('LinkedIn cookie saved. Testing connection...');
          await verifyLinkedIn();
        }
      } catch (e) { notify('Could not save: ' + e.message); }
    }

    async function verifyLinkedIn() {
      const msg = document.getElementById('verify-msg');
      msg.textContent = 'Checking LinkedIn connection...';
      try {
        const res = await api('/api/linkedin/verify', { method: 'POST' });
        msg.textContent = res.connected ? (res.detail || 'Connected! Your LinkedIn feed opened normally.') : ('Not connected: ' + res.detail);
        notify(res.connected ? (res.profile && res.profile.name ? `Connected as ${res.profile.name}` : 'LinkedIn connection verified.') : 'LinkedIn session needs login.');
        await refreshState();
      } catch (e) { msg.textContent = 'Check failed: ' + e.message; }
    }

    async function disconnectLinkedIn() {
      const msg = document.getElementById('verify-msg');
      try {
        await api('/api/linkedin/disconnect', { method: 'POST' });
        document.getElementById('reconnect-box').classList.remove('hidden');
        msg.textContent = 'Disconnected old LinkedIn account. Enter the LinkedIn email/password or cookie for the account you want to use.';
        notify('LinkedIn account disconnected.');
        await refreshState();
      } catch (e) { notify('Error disconnecting: ' + e.message); }
    }

    let _liLoginWs = null;
    let _liViewport = { w: 500, h: 640 };

    function openLinkedInWindow(platform = 'linkedin') {
      closeLinkedInWindow();
      const isChatGPT = platform === 'chatgpt';
      const label = isChatGPT ? 'ChatGPT' : 'LinkedIn';
      const modal = document.getElementById('li-login-modal');
      const titleEl = document.getElementById('li-modal-title');
      const statusEl = document.getElementById('li-modal-status');
      const screenEl = document.getElementById('li-modal-screen');
      const placeholderEl = document.getElementById('li-modal-placeholder');
      const idEl = document.getElementById('li-identity');
      const roleEl = document.getElementById('li-role-select');
      const identity_name = idEl ? idEl.value.trim() : '';
      const is_scraper = !isChatGPT && Boolean(roleEl && roleEl.value === 'scraper');

      if (titleEl) titleEl.textContent = `${label} Sign In`;
      modal.classList.remove('hidden');
      screenEl.removeAttribute('src');
      screenEl.style.display = 'none';
      if (placeholderEl) { placeholderEl.style.display = 'block'; placeholderEl.textContent = 'Connecting to login browser...'; }
      statusEl.textContent = `Starting ${label} login browser...`;

      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const wsPath = isChatGPT
        ? `${proto}//${window.location.host}/ws/chatgpt/login`
        : `${proto}//${window.location.host}/ws/linkedin/login?${new URLSearchParams({ identity_name, is_scraper: String(is_scraper) })}`;
      const ws = new WebSocket(wsPath);
      _liLoginWs = ws;

      ws.onmessage = async (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'frame' && msg.data) {
          screenEl.src = 'data:image/jpeg;base64,' + msg.data;
          screenEl.style.display = 'block';
          if (placeholderEl) placeholderEl.style.display = 'none';
        } else if (msg.type === 'status') {
          if (msg.width && msg.height) _liViewport = { w: msg.width, h: msg.height };
          statusEl.textContent = msg.message || 'Starting...';
        } else if (msg.type === 'ready') {
          statusEl.textContent = msg.message || 'Ready — sign in below.';
          screenEl.focus();
        } else if (msg.type === 'connected') {
          statusEl.textContent = msg.message || 'Connected!';
          notify(msg.message || `${label} connected!`);
          closeLinkedInWindow();
          if (isChatGPT) {
            if (typeof refreshChatGPTStatus === 'function') await refreshChatGPTStatus();
          } else if (is_scraper && typeof loadScraperGuard === 'function') {
            await loadScraperGuard();
          } else {
            await verifyLinkedIn();
          }
        } else if (msg.type === 'error') {
          statusEl.textContent = msg.message || 'Login error.';
          if (placeholderEl) placeholderEl.textContent = msg.message || 'Login error.';
          notify(msg.message || `${label} login error.`);
        }
      };

      ws.onerror = () => {
        statusEl.textContent = 'WebSocket connection failed. Please retry or use cookie/email login.';
        if (placeholderEl) placeholderEl.textContent = 'Could not connect to browser stream.';
      };

      ws.onclose = (ev) => {
        if (_liLoginWs === ws) {
          _liLoginWs = null;
          if (ev.code !== 1000 && !screenEl.src && placeholderEl) {
            placeholderEl.textContent = `Connection closed (code ${ev.code}). Please try again.`;
          }
        }
      };

      screenEl.onclick = (e) => {
        if (!_liLoginWs || _liLoginWs.readyState !== 1) return;
        const rect = screenEl.getBoundingClientRect();
        const x = ((e.clientX - rect.left) / rect.width) * _liViewport.w;
        const y = ((e.clientY - rect.top) / rect.height) * _liViewport.h;
        _liLoginWs.send(JSON.stringify({ type: 'click', x, y }));
        screenEl.focus();
      };

      screenEl.onwheel = (e) => {
        if (!_liLoginWs || _liLoginWs.readyState !== 1) return;
        e.preventDefault();
        _liLoginWs.send(JSON.stringify({ type: 'wheel', dx: e.deltaX, dy: e.deltaY }));
      };

      screenEl.onkeydown = (e) => {
        if (!_liLoginWs || _liLoginWs.readyState !== 1) return;
        if (e.metaKey || e.ctrlKey) return;
        e.preventDefault();
        if (e.key.length === 1) {
          _liLoginWs.send(JSON.stringify({ type: 'text', text: e.key }));
        } else {
          _liLoginWs.send(JSON.stringify({ type: 'key', key: e.key }));
        }
      };
    }

    function closeLinkedInWindow() {
      const modal = document.getElementById('li-login-modal');
      if (modal) modal.classList.add('hidden');
      if (_liLoginWs) {
        try { _liLoginWs.send(JSON.stringify({ type: 'close' })); } catch (_) {}
        try { _liLoginWs.close(); } catch (_) {}
        _liLoginWs = null;
      }
    }

    async function resetSafetyLock() {
      try {
        await api('/api/linkedin/reset-breaker', { method: 'POST' });
        notify('Safety pause cleared.');
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function addClient() {
      const industry = document.getElementById('cl-industry').value.trim();
      const role_placed = document.getElementById('cl-role').value.trim();
      const client_name = document.getElementById('cl-name').value.trim();
      const key_skills = document.getElementById('cl-skills').value.split(/[|,]/).map(s => s.trim()).filter(Boolean);
      const anonymised = document.getElementById('cl-anon').checked;
      if (!industry || !role_placed || !client_name) {
        notify('Please fill Industry, Role Placed, and Client Name.');
        return;
      }
      try {
        await api('/api/clients', { method: 'POST', body: JSON.stringify({ industry, role_placed, client_name, key_skills, anonymised }) });
        document.getElementById('cl-industry').value = '';
        document.getElementById('cl-role').value = '';
        document.getElementById('cl-name').value = '';
        document.getElementById('cl-skills').value = '';
        notify('Added placement example.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function removeClient(id) {
      try {
        await api('/api/clients/' + id, { method: 'DELETE' });
        notify('Removed placement.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function saveSearches() {
      const queries = document.getElementById('searches-input').value.split('\n').map(s => s.trim()).filter(Boolean);
      try {
        await api('/api/searches', { method: 'PUT', body: JSON.stringify({ queries }) });
        notify('Saved search phrases.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function recheck(postId) {
      try {
        await api(`/api/posts/${postId}/analyse`, { method: 'POST' });
        notify('Re-checking post...');
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function saveDraft(postId) {
      const c = document.getElementById(`dc-${postId}`);
      const d = document.getElementById(`dd-${postId}`);
      const drafted_comment = c ? c.value : '';
      const drafted_dm = d ? d.value : '';
      try {
        const res = await api(`/api/posts/${postId}/drafts`, {
          method: 'PUT',
          body: JSON.stringify({ drafted_comment, drafted_dm }),
        });
        draftEdits[postId] = {
          comment: res.drafted_comment ?? drafted_comment,
          dm: res.drafted_dm ?? drafted_dm,
          dirty: false,
        };
        if (state && Array.isArray(state.leads)) {
          const item = state.leads.find(x => x.id === postId);
          if (item) {
            item.drafted_comment = draftEdits[postId].comment;
            item.drafted_dm = draftEdits[postId].dm;
          }
        }
        const stEl = document.getElementById(`ds-${postId}`);
        if (stEl) stEl.textContent = 'Saved';
        notify('Comment & message draft saved.');
      } catch (e) { notify('Error saving draft: ' + e.message); }
    }

    async function sendReply(postId) {
      const c = document.getElementById(`dc-${postId}`);
      const d = document.getElementById(`dd-${postId}`);
      const comment_override = c ? c.value : null;
      const dm_override = d ? d.value : null;
      try {
        await api(`/api/posts/${postId}/outreach`, {
          method: 'POST',
          body: JSON.stringify({ comment_override, dm_override }),
        });
        if (draftEdits[postId]) draftEdits[postId].dirty = false;
        notify(
          state && state.flags && state.flags.enable_linkedin_connect
            ? 'Queued! Posting comment now (takes ~15s, then waits 1–3 min before connecting). Check Activity tab for progress.'
            : 'Queued! Posting comment now (takes ~15–20s). Connection requests are OFF. Check Activity tab for progress.'
        );
        setTimeout(refreshState, 6000);
      } catch (e) { notify(e.message); }
    }

    async function testTelegram() {
      try {
        await api('/api/test-telegram', { method: 'POST' });
        notify('Test alert sent to Telegram.');
      } catch (e) { notify('Error: ' + e.message); }
    }

    function setDataView(view) {
      dataView = view;
      document.getElementById('ds-btn-contacts').className = 'chip ' + (view === 'contacts' ? 'active' : '');
      document.getElementById('ds-btn-leads').className = 'chip ' + (view === 'leads' ? 'active' : '');
      document.getElementById('ds-status-filter').classList.toggle('hidden', view !== 'leads');
      renderDataSheet();
    }

    function formatSheetCell(key, val) {
      if (val === null || val === undefined || val === '') {
        return '<span style="color:var(--empty-dash);">—</span>';
      }
      const s = String(val);
      if (key === 'record_type') {
        const cls = s === 'Company' ? 'status-warn' : 'status-ok';
        return `<span class="status-pill ${cls}" style="padding:2px 8px;font-size:11px;">${esc(s)}</span>`;
      }
      if (key === 'email' && s.includes('@')) {
        return `<a class="link" href="mailto:${esc(s)}">${esc(s)}</a>`;
      }
      if (key === 'phone') {
        return `<a class="link" href="tel:${esc(s.replace(/[^+0-9]/g, ''))}">${esc(s)}</a>`;
      }
      if ((s.startsWith('https://') || s.startsWith('http://')) && !s.includes(' ')) {
        let label = s.replace(/^https?:\/\/(www\.)?/, '').replace(/\/.*$/, '');
        if (key === 'linkedin_profile_url' || key === 'author_profile_url') label = 'LinkedIn profile';
        else if (key === 'company_linkedin') label = 'LinkedIn company page';
        else if (key === 'post_url') label = 'LinkedIn post';
        return `<a class="link" href="${esc(s)}" target="_blank" rel="noopener" title="${esc(s)}">${esc(label)}</a>`;
      }
      if (key === 'extracted_links') {
        const first = s.split(',')[0].trim();
        if (first.startsWith('http')) {
          const dom = first.replace(/^https?:\/\/(www\.)?/, '');
          return `<a class="link" href="${esc(first)}" target="_blank" rel="noopener" title="${esc(s)}">${esc(dom)}</a>`;
        }
      }
      return `<span title="${esc(s)}">${esc(s)}</span>`;
    }

    function renderDataSheet() {
      if (!state) return;
      const contacts = state.structured_contacts || [];
      const leads = state.structured_leads || [];
      document.getElementById('ds-ct-count').textContent = contacts.length;
      document.getElementById('ds-ld-count').textContent = leads.length;

      const cols = (state.data_columns && state.data_columns[dataView]) || [];
      const rawRows = dataView === 'contacts' ? contacts : leads;
      const q = (document.getElementById('ds-search')?.value || '').trim().toLowerCase();
      const typeVal = (document.getElementById('ds-type-filter')?.value || 'all').toLowerCase();
      const statusVal = document.getElementById('ds-status-filter')?.value || 'all';
      const wrap = Boolean(document.getElementById('ds-wrap')?.checked);
      const wrapKeys = new Set(['industry', 'technologies', 'skills', 'reason', 'outreach_status']);

      const filtered = rawRows.filter(r => {
        if (typeVal !== 'all' && String(r.record_type || '').toLowerCase() !== typeVal) return false;
        if (dataView === 'leads' && statusVal !== 'all' && r.status !== statusVal) return false;
        if (!q) return true;
        return cols.some(c => String(r[c.key] ?? '').toLowerCase().includes(q));
      });

      const meta = document.getElementById('ds-meta');
      meta.textContent = `Showing ${filtered.length} of ${rawRows.length} rows (${cols.length} validated columns)`;

      const box = document.getElementById('data-sheet-box');
      if (!filtered.length) {
        box.innerHTML = '<div class="empty">No matching rows found for this view.</div>';
        return;
      }

      const thead = '<thead><tr><th class="col-num">#</th>' +
        cols.map(c => `<th>${esc(c.label)}</th>`).join('') + '</tr></thead>';
      const tbody = '<tbody>' + filtered.map((r, i) =>
        `<tr><td class="col-num">${i + 1}</td>` +
        cols.map(c => `<td class="${wrapKeys.has(c.key) ? 'wrap-list' : ''}">${formatSheetCell(c.key, r[c.key])}</td>`).join('') +
        '</tr>'
      ).join('') + '</tbody>';

      box.innerHTML = `<div class="sheet-wrap"><table class="sheet-table${wrap ? ' wrap-cells' : ''}">${thead}${tbody}</table></div>`;
    }

    function downloadExport(format, datasetOverride) {
      const ds = datasetOverride || dataView;
      const q = (document.getElementById('ds-search')?.value || '').trim();
      const typeVal = (document.getElementById('ds-type-filter')?.value || 'all').toLowerCase();
      const status = document.getElementById('ds-status-filter')?.value || 'all';
      const params = new URLSearchParams({ dataset: ds, format });
      if (q && activeTab === 'data') params.set('q', q);
      if (typeVal !== 'all' && activeTab === 'data') params.set('record_type', typeVal);
      if (ds === 'leads' && status && status !== 'all' && activeTab === 'data') params.set('status', status);
      window.location.href = '/api/export?' + params.toString();
    }

    function renderContacts(prospects) {
      document.getElementById('ct-count').textContent = prospects.length;
      const box = document.getElementById('contacts-list');
      if (!prospects.length) {
        box.innerHTML = '<div class="empty">No contacts saved yet. Enter titles/industries above and click <strong>Find Contacts Now</strong>.</div>';
        return;
      }
      box.innerHTML = `<div style="overflow-x:auto;"><table><thead><tr><th>Type</th><th>Name</th><th>Position / Role</th><th>Company</th><th>Email</th><th>Email Status</th><th>Phone</th><th>Location</th><th>Profile / Page</th></tr></thead><tbody>` +
        prospects.map(p => {
          const isComp = p.record_type === 'Company';
          const linkUrl = p.linkedin_profile_url || p.company_linkedin || '';
          const linkLabel = isComp ? 'LinkedIn company page' : 'LinkedIn profile';
          return `
            <tr>
              <td><span class="status-pill ${isComp ? 'status-warn' : 'status-ok'}" style="padding:2px 8px;font-size:11px;">${esc(p.record_type || 'Person')}</span></td>
              <td><strong>${esc(p.name || '—')}</strong></td>
              <td>${esc(p.headline || '—')}</td>
              <td>${esc(p.company || '—')}${p.followers ? `<div style="font-size:11px;color:var(--muted);">${esc(p.followers)} followers</div>` : ''}${p.company_industry ? `<div style="font-size:11px;color:var(--muted);">${esc(p.company_industry)}</div>` : ''}</td>
              <td>${p.email ? `<a class="link" href="mailto:${esc(p.email)}">${esc(p.email)}</a>` : '<span style="color:var(--muted);">—</span>'}</td>
              <td>${esc(p.email_status || '—')}</td>
              <td>${esc(p.phone || '—')}</td>
              <td>${esc(p.location || '—')}</td>
              <td>${linkUrl && linkUrl.startsWith('http') ? `<a class="link" href="${esc(linkUrl)}" target="_blank" rel="noopener">${esc(linkLabel)}</a>` : '<span style="color:var(--muted);">—</span>'}</td>
            </tr>
          `;
        }).join('') + '</tbody></table></div>';
    }

    async function findContacts() {
      const splitCsv = id => document.getElementById(id).value.split(',').map(s => s.trim()).filter(Boolean);
      const titles = splitCsv('ct-titles');
      const industries = splitCsv('ct-industries');
      const countries = splitCsv('ct-countries');
      const total_results = Math.min(50, Math.max(1, parseInt(document.getElementById('ct-limit').value || '10', 10)));
      if (!titles.length && !industries.length && !countries.length) {
        notify('Enter at least one Job Title, Industry, or Country.');
        return;
      }
      try {
        await api('/api/leads/find-b2b', {
          method: 'POST',
          body: JSON.stringify({ titles, industries, countries, has_email: true, total_results }),
        });
        notify('Searching for contacts... Results will appear here in ~30–60 seconds.');
        setTimeout(refreshState, 5000);
      } catch (e) { notify('Error: ' + e.message); }
    }

    function syncThemeToggleLabel() {
      const btn = document.getElementById('theme-toggle');
      if (!btn) return;
      const isDark = document.documentElement.classList.contains('dark');
      btn.textContent = isDark ? '☀ Light' : '☾ Dark';
      btn.title = isDark ? 'Switch to light mode' : 'Switch to dark mode';
    }

    function toggleTheme() {
      const isDark = document.documentElement.classList.toggle('dark');
      try { localStorage.setItem('bd_theme', isDark ? 'dark' : 'light'); } catch (_) {}
      syncThemeToggleLabel();
    }

    const postEdits = {};

    function onPostEditInput(draftId) {
      const el = document.getElementById(`ps-text-${draftId}`);
      if (!el) return;
      postEdits[draftId] = { text: el.value, dirty: true };
      const cnt = document.getElementById(`ps-chars-${draftId}`);
      if (cnt) cnt.textContent = `${el.value.length}/3000 chars`;
    }

    function postStatusBadge(st) {
      if (st === 'published') return '<span class="status-pill status-ok">Published</span>';
      if (st === 'approved' || st === 'publishing') return `<span class="status-pill status-ok">${esc(st)}</span>`;
      if (st === 'generating_image') return '<span class="status-pill status-warn">Generating Poster...</span>';
      if (st === 'awaiting_approval') return '<span class="status-pill status-warn">Awaiting Approval</span>';
      if (st === 'failed') return '<span class="status-pill status-err">Failed</span>';
      return `<span class="status-pill status-neutral">${esc(st)}</span>`;
    }

    function renderPostStudio(drafts, mem) {
      const box = document.getElementById('ps-drafts-list');
      if (box && !(document.activeElement && box.contains(document.activeElement))) {
        if (!drafts.length) {
          box.innerHTML = '<div class="empty">No LinkedIn post drafts yet. Type a brief above or send <code>/post &lt;brief&gt;</code> on Telegram.</div>';
        } else {
          box.innerHTML = drafts.map(d => {
            const edit = postEdits[d.id];
            const txt = (edit && edit.dirty) ? edit.text : (d.approved_text || d.draft_text || '');
            const hooks = Array.isArray(d.hooks_json) ? d.hooks_json : [];
            const qa = d.judge_json || {};
            const blockers = qa.blockers || [];
            const warnings = qa.warnings || [];
            const dec = qa.decider || null;
            const locked = d.status === 'published' || d.status === 'publishing';
            const withImg = Boolean(d.with_image);
            const imgReady = withImg && d.image_status === 'ready' && Boolean(d.image_path);
            const imgGenerating = withImg && (d.status === 'generating_image' || d.image_status === 'queued' || d.image_status === 'generating');
            const allowFallback = d.allow_text_fallback !== false;
            const imgBlocked = withImg && imgGenerating;
            const arch = (d.poster_spec_json && d.poster_spec_json.archetype) ? d.poster_spec_json.archetype : '';
            const pubs = Array.isArray(d.publications) ? d.publications : [];
            const senderName = d.jd_sender_name || d.mail_sender_name || '';
            const senderEmail = d.jd_sender_email || d.mail_sender_email || '';
            const senderLine = senderName || senderEmail
              ? `<div class="hint" style="margin:3px 0 0;">From Mail: <strong>${esc(senderName || senderEmail)}</strong> ${senderEmail ? `&lt;${esc(senderEmail)}&gt;` : ''}</div>`
              : '';
            const creatorBadge = d.author_name
              ? `<span class="status-pill status-neutral">${esc(d.author_name)}</span>`
              : '';
            const fallbackBadge = (d.image_status === 'fallback_text' || pubs.some(p => p.used_text_fallback))
              ? '<span class="status-pill status-warn">Text Fallback Active</span>'
              : '';
            return `
              <div class="lead">
                <div class="lead-head">
                  <div>
                    <div class="lead-name">Post #${d.id} &mdash; ${esc(d.pillar || 'job_opening')} <span class="hint" style="display:inline;">(${esc(d.source_channel || 'web')} &bull; ${esc(d.chosen_formula || '')}${withImg ? ' &bull; Poster' + (arch ? ': ' + esc(arch) : '') : ''})</span></div>
                    <div class="lead-role">Brief: ${esc((d.user_prompt || '').slice(0, 140))}</div>
                    ${senderLine}
                  </div>
                  <div class="row">${creatorBadge}${fallbackBadge}${postStatusBadge(d.status)}</div>
                </div>

                ${pubs.length ? `
                  <div class="row" style="margin-bottom:8px; gap:6px;">
                    ${pubs.map(p => {
                      const pLbl = p.is_central_mirror ? `Central (${p.target_identity})` : `Personal (${p.target_identity})`;
                      const pCls = p.status === 'published' ? 'status-ok' : (p.status === 'failed' ? 'status-err' : (p.status === 'queued' || p.status === 'publishing' ? 'status-warn' : 'status-neutral'));
                      const lnk = p.published_url ? ` <a href="${esc(p.published_url)}" target="_blank" rel="noopener" style="text-decoration:underline; margin-left:4px;">Open</a>` : '';
                      return `<span class="status-pill ${pCls}" title="${esc(p.error || '')}">${esc(pLbl)}: ${esc(p.status)}${p.used_text_fallback ? ' (text)' : ''}${lnk}</span>`;
                    }).join('')}
                  </div>
                ` : ''}

                ${withImg ? `
                  <div class="draft-box" style="margin-bottom: 10px;">
                    <div class="row" style="justify-content: space-between; margin-bottom: 6px;">
                      <strong style="font-size: 12.5px;">Zodiac Branded Job Poster (${esc(d.image_status || 'none')})</strong>
                      ${!locked ? `<button type="button" class="btn sec sm" onclick="regenSocialImage(${d.id})">Regen Image</button>` : ''}
                    </div>
                    ${imgReady ? `
                      <div style="display:flex; gap:14px; align-items:flex-start; flex-wrap:wrap;">
                        <a href="/api/social-posts/${d.id}/image?v=${encodeURIComponent(d.updated_at || '')}" target="_blank">
                          <img src="/api/social-posts/${d.id}/image?v=${encodeURIComponent(d.updated_at || '')}" alt="Poster preview #${d.id}" style="max-width: 240px; border-radius: 8px; border: 1px solid var(--border);" />
                        </a>
                        <div class="hint" style="margin:0; flex:1; min-width:180px;">
                          Composed at 1080&times;1350 with Zodiac logo.<br/>
                          Click image to inspect full-size before approving.
                        </div>
                      </div>
                    ` : imgGenerating ? `
                      <div class="hint" style="margin:0;">ChatGPT worker is generating artwork &amp; composing your Zodiac poster. Refreshing automatically...</div>
                    ` : `
                      <div style="color: var(--warn-text); font-size: 12px;">Poster image unavailable (${esc(d.image_status || 'failed')}). ${allowFallback ? 'Approving will automatically post as <strong>clean text-only</strong> so production never stops (or click <strong>Regen Image</strong>).' : 'Click <strong>Regen Image</strong> before approving.'}</div>
                    `}
                  </div>
                ` : ''}

                ${hooks.length > 1 && !locked ? `
                  <div style="margin-bottom: 10px;">
                    <div class="hint" style="margin-bottom: 6px;">Pick a hook option (logs preference to Harness Memory):</div>
                    <div class="filters">
                      ${hooks.map((h, i) => `
                        <button type="button" class="chip ${h.hook_line === d.chosen_hook ? 'active' : ''}" onclick="selectPostHook(${d.id}, ${i})">
                          ${esc(h.formula_code || '')}: ${esc((h.hook_line || '').slice(0, 55))}${(h.hook_line || '').length > 55 ? '...' : ''}
                        </button>
                      `).join('')}
                    </div>
                  </div>
                ` : ''}

                <div class="draft-box">
                  <div class="row" style="justify-content: space-between; margin-bottom: 6px;">
                    <label for="ps-text-${d.id}" style="margin: 0;">Humanized Post Text</label>
                    <span id="ps-chars-${d.id}" style="font-size: 11px; color: var(--muted);">${txt.length}/3000 chars</span>
                  </div>
                  <textarea id="ps-text-${d.id}" style="min-height: 170px;" ${locked ? 'readonly' : ''} oninput="onPostEditInput(${d.id})">${esc(txt)}</textarea>
                  ${blockers.length ? `<div style="margin-top: 8px; color: var(--err-text); font-size: 12px;">Blockers: ${esc(blockers.join(' | '))}</div>` : ''}
                  ${warnings.length ? `<div style="margin-top: 6px; color: var(--warn-text); font-size: 12px;">QA Notes: ${esc(warnings.join(' | '))}</div>` : ''}
                  ${dec ? `<div style="margin-top: 6px; font-size: 11.5px; color: var(--muted);">Decision QA (${esc(dec.tone && dec.tone.choice || '')}): Safe ${(Number(dec.safe_for_linkedin && dec.safe_for_linkedin.noul || 0) * 100).toFixed(0)}% &bull; Readiness ${(Number(dec.readiness && dec.readiness.score || 0) * 100).toFixed(0)}%</div>` : ''}
                  ${d.error ? `<div style="margin-top: 6px; color: var(--err-text); font-size: 12px;">Note: ${esc(d.error)}</div>` : ''}
                </div>

                <div class="row">
                  ${!locked ? `<button type="button" class="btn sec sm" onclick="saveSocialDraft(${d.id})">Save Edits</button>` : ''}
                  ${!locked && d.status !== 'cancelled' ? `<button type="button" class="btn sm" ${imgBlocked ? 'disabled title="Wait for poster image or click Regen Image"' : ''} onclick="approveAndPublishPost(${d.id})">Approve &amp; Publish on LinkedIn</button>` : ''}
                  ${d.status === 'awaiting_approval' || d.status === 'generating_image' ? `<button type="button" class="btn sec sm" onclick="cancelSocialDraft(${d.id})">Cancel</button>` : ''}
                </div>
              </div>
            `;
          }).join('');
        }
      }

      const goldEl = document.getElementById('ps-gold-count');
      if (goldEl) goldEl.textContent = (mem.gold_posts || []).length;

      const pendEl = document.getElementById('ps-pending-rules');
      if (pendEl) {
        const props = mem.pending_proposals || [];
        pendEl.innerHTML = props.length
          ? '<div style="font-size:12px;font-weight:700;margin-bottom:6px;">Proposed Rules From Your Edits (Waiting for Your Approval):</div>' +
            props.map(p => `
              <div class="draft-box" style="margin-bottom:8px; padding:10px 12px;">
                <div style="font-size:13px;font-weight:600;">[${esc(p.id)}] ${esc(p.rule || '')}</div>
                <div class="hint" style="margin:4px 0 8px;">${esc(p.observed || '')}</div>
                <div class="row">
                  <button type="button" class="btn sm" onclick="decideRubricRule('${esc(p.id)}', true)">Approve Rule</button>
                  <button type="button" class="btn sec sm" onclick="decideRubricRule('${esc(p.id)}', false)">Reject</button>
                </div>
              </div>
            `).join('')
          : '<div class="hint" style="margin-bottom:0;">No pending rule proposals. Edit a draft before approving and the system will learn your preferences automatically.</div>';
      }

      const actEl = document.getElementById('ps-active-rules');
      if (actEl) {
        const rules = mem.active_rules || [];
        actEl.innerHTML = rules.length
          ? '<div style="font-size:12px;font-weight:700;margin-bottom:4px;">Active Voice Rules (' + rules.length + '):</div>' +
            rules.map(r => `<div style="font-size:12.5px; color:var(--muted);">&bull; [${esc(r.id)}] ${esc(r.rule || '')}</div>`).join('')
          : '';
      }

      const vpEl = document.getElementById('ps-voice-profile');
      if (vpEl && document.activeElement !== vpEl && !vpEl.dataset.loaded) {
        vpEl.value = mem.voice_profile || '';
        vpEl.dataset.loaded = '1';
      }
      const sbEl = document.getElementById('ps-story-bank');
      if (sbEl && document.activeElement !== sbEl && !sbEl.dataset.loaded) {
        sbEl.value = mem.story_bank || '';
        sbEl.dataset.loaded = '1';
      }
    }

    async function togglePostingGate() {
      if (!state) return;
      const next = !state.flags.enable_linkedin_posting;
      try {
        await api('/api/settings/gates', { method: 'POST', body: JSON.stringify({ enable_linkedin_posting: next }) });
        notify(next ? 'Posting gate ON — approved posts will publish to LinkedIn.' : 'Posting Safe Mode ON — posts stay parked after approval.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function toggleImageGate() {
      if (!state) return;
      const next = !state.flags.enable_post_images;
      try {
        await api('/api/settings/gates', { method: 'POST', body: JSON.stringify({ enable_post_images: next }) });
        notify(next ? 'Post Images ON — every new post will generate a Zodiac branded poster.' : 'Post Images OFF — text-only LinkedIn posts.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function regenSocialImage(draftId) {
      try {
        await api(`/api/social-posts/${draftId}/regen-image`, { method: 'POST' });
        notify(`Queued fresh poster generation for Post #${draftId}...`);
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    function renderImageWorkerStatus(imgStatus) {
      const rate = imgStatus.rate || {};
      const jobs = imgStatus.jobs || {};
      const el = document.getElementById('cgpt-status-detail');
      if (el) {
        const lastOk = jobs.last_generated_at ? jobs.last_generated_at.slice(0, 16).replace('T', ' ') : 'never';
        el.innerHTML =
          `Provider: <strong>${esc(rate.provider_name || 'chatgpt_browser')}</strong> &bull; ` +
          `Hourly: ${rate.hourly_used || 0}/${rate.hourly_limit || 10} &bull; ` +
          `Daily: ${rate.daily_used || 0}/${rate.daily_limit || 40}<br/>` +
          `Queue: ${jobs.queued_count || 0} queued, ${jobs.running_count || 0} running, ${jobs.failed_count || 0} failed &bull; Last OK: ${esc(lastOk)}`;
      }
    }

    async function refreshChatGPTStatus() {
      const badge = document.getElementById('cgpt-badge');
      try {
        const res = await api('/api/chatgpt/status');
        const w = res.worker || {};
        if (badge) {
          badge.textContent = w.ok ? `Worker Ready (${w.session_state || 'ok'})` : `Worker: ${w.session_state || 'offline'}`;
          badge.className = 'status-pill ' + (w.ok ? 'status-ok' : 'status-warn');
        }
        renderImageWorkerStatus(res);
      } catch (e) {
        if (badge) { badge.textContent = 'Worker Unreachable'; badge.className = 'status-pill status-err'; }
      }
    }

    async function checkChatGPTSession() {
      notify('Checking ChatGPT browser session...');
      try {
        const res = await api('/api/chatgpt/check', { method: 'POST' });
        notify(`ChatGPT session state: ${res.session_state || (res.ok ? 'authenticated' : 'login_required')}`);
        await refreshChatGPTStatus();
      } catch (e) { notify('Error: ' + e.message); }
    }

    function toggleChatGPTReconnect() {
      const box = document.getElementById('cgpt-reconnect-box');
      if (box) box.classList.toggle('hidden');
    }

    function toggleChatGPTCookieMode() {
      const pw = document.getElementById('cgpt-pw-box');
      const ck = document.getElementById('cgpt-cookie-box');
      if (pw && ck) {
        pw.classList.toggle('hidden');
        ck.classList.toggle('hidden');
      }
    }

    async function openChatGPTBrowserWindow() {
      const msg = document.getElementById('cgpt-login-msg');
      if (msg) msg.textContent = 'Opening ChatGPT in the isolated Chrome window...';
      try {
        const res = await api('/api/chatgpt/open-browser', { method: 'POST' });
        if (msg) msg.textContent = `Browser window opened (state: ${res.session_state || 'ready'}). Sign in there, then click Test ChatGPT Session.`;
        await refreshChatGPTStatus();
      } catch (e) {
        if (msg) msg.textContent = 'Error: ' + e.message;
        notify('Error: ' + e.message);
      }
    }

    async function loginChatGPTWithPassword() {
      const email = (document.getElementById('cgpt-email').value || '').trim();
      const password = document.getElementById('cgpt-pass').value || '';
      const msg = document.getElementById('cgpt-login-msg');
      if (!email || !password) { notify('Enter ChatGPT email and password first.'); return; }
      if (msg) msg.textContent = 'Signing into ChatGPT (credentials are never saved)...';
      try {
        const res = await api('/api/chatgpt/login', {
          method: 'POST',
          body: JSON.stringify({ email, password }),
        });
        document.getElementById('cgpt-pass').value = '';
        if (res.status === 'connected') {
          if (msg) msg.textContent = res.detail || 'Signed into ChatGPT!';
          document.getElementById('cgpt-pin-box').classList.add('hidden');
          document.getElementById('cgpt-reconnect-box').classList.add('hidden');
          notify(res.detail || 'Signed into ChatGPT!');
          await refreshChatGPTStatus();
        } else if (res.status === 'needs_code') {
          if (msg) msg.textContent = res.detail || 'Enter the email verification code below.';
          document.getElementById('cgpt-pin-box').classList.remove('hidden');
          notify('Verification code sent to your email.');
        } else {
          if (msg) msg.textContent = res.detail || 'Complete sign-in in the Chrome window, then click Test ChatGPT Session.';
          notify(res.detail || 'Check the Chrome window.');
        }
      } catch (e) {
        if (msg) msg.textContent = 'Login failed: ' + e.message;
        notify('Login failed: ' + e.message);
      }
    }

    async function submitChatGPTCode() {
      const code = (document.getElementById('cgpt-code').value || '').trim();
      const msg = document.getElementById('cgpt-login-msg');
      if (!code) { notify('Enter the verification code.'); return; }
      if (msg) msg.textContent = 'Verifying code...';
      try {
        const res = await api('/api/chatgpt/login-code', {
          method: 'POST',
          body: JSON.stringify({ code }),
        });
        document.getElementById('cgpt-code').value = '';
        if (res.status === 'connected') {
          document.getElementById('cgpt-pin-box').classList.add('hidden');
          document.getElementById('cgpt-reconnect-box').classList.add('hidden');
          if (msg) msg.textContent = res.detail || 'Signed into ChatGPT!';
          notify(res.detail || 'Signed into ChatGPT!');
          await refreshChatGPTStatus();
        } else {
          if (msg) msg.textContent = res.detail || 'Complete sign-in in Chrome, then Test ChatGPT Session.';
        }
      } catch (e) {
        if (msg) msg.textContent = 'Verification failed: ' + e.message;
        notify('Verification failed: ' + e.message);
      }
    }

    async function disconnectChatGPT() {
      const msg = document.getElementById('cgpt-login-msg');
      try {
        await api('/api/chatgpt/reset', { method: 'POST' });
        document.getElementById('cgpt-reconnect-box').classList.remove('hidden');
        if (msg) msg.textContent = 'Cleared ChatGPT session. Sign in below.';
        notify('ChatGPT account disconnected.');
        await refreshChatGPTStatus();
      } catch (e) { notify('Error disconnecting: ' + e.message); }
    }

    async function connectChatGPTCookies() {
      const el = document.getElementById('cgpt-cookies-input');
      const raw = (el ? el.value : '').trim();
      if (!raw) { notify('Paste your chatgpt.com cookies JSON first.'); return; }
      try {
        const res = await api('/api/chatgpt/connect', { method: 'POST', body: JSON.stringify({ cookies_json: raw }) });
        if (el) el.value = '';
        notify(`Imported ${res.imported_count || 0} cookies. Session: ${res.session_state || 'checked'}`);
        await refreshChatGPTStatus();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function toggleImageProvider() {
      if (!state) return;
      const next = !state.flags.enable_image_provider;
      try {
        await api('/api/image-provider', { method: 'POST', body: JSON.stringify({ enabled: next }) });
        notify(next ? 'Image provider enabled.' : 'Image provider paused & queued jobs archived (rollback mode).');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function switchImageProvider(providerName) {
      try {
        await api('/api/image-provider', { method: 'POST', body: JSON.stringify({ provider_name: providerName }) });
        notify(`Switched image provider to ${providerName}.`);
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function planSocialPost() {
      const prompt = (document.getElementById('ps-prompt').value || '').trim();
      if (prompt.length < 5) { notify('Enter your job details or post brief first.'); return; }
      const pillar = document.getElementById('ps-pillar').value;
      const goal = document.getElementById('ps-goal').value;
      const btn = document.getElementById('btn-ps-plan');
      btn.disabled = true;
      btn.textContent = 'Planning & Humanizing...';
      try {
        await api('/api/social-posts/plan', {
          method: 'POST',
          body: JSON.stringify({ prompt, pillar, goal, source_channel: 'web' }),
        });
        document.getElementById('ps-prompt').value = '';
        notify('Post planned & humanized — review and approve below.');
        await refreshState();
      } catch (e) {
        notify('Error: ' + e.message);
      } finally {
        btn.disabled = false;
        btn.textContent = 'Plan & Humanize Post';
      }
    }

    async function selectPostHook(draftId, idx) {
      try {
        await api(`/api/social-posts/${draftId}/select-hook?hook_index=${idx}`, { method: 'POST' });
        if (postEdits[draftId]) postEdits[draftId].dirty = false;
        notify('Updated hook & logged preference to Harness Memory.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function saveSocialDraft(draftId) {
      const el = document.getElementById(`ps-text-${draftId}`);
      if (!el) return;
      try {
        await api(`/api/social-posts/${draftId}`, {
          method: 'PUT',
          body: JSON.stringify({ draft_text: el.value }),
        });
        postEdits[draftId] = { text: el.value, dirty: false };
        notify('Draft saved & QA re-checked.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function approveAndPublishPost(draftId) {
      const el = document.getElementById(`ps-text-${draftId}`);
      const approved_text = el ? el.value : null;
      try {
        const res = await api(`/api/social-posts/${draftId}/approve`, {
          method: 'POST',
          body: JSON.stringify({ approved_text, publish_now: true }),
        });
        if (postEdits[draftId]) postEdits[draftId].dirty = false;
        notify(
          res.posting_enabled
            ? `Approved! Queued humanoid upload (task ${res.task_id || ''}).`
            : 'Approved & saved to Harness Memory (Posting Safe Mode is OFF — enable Posting ON to upload).'
        );
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function cancelSocialDraft(draftId) {
      try {
        await api(`/api/social-posts/${draftId}/cancel`, { method: 'POST' });
        notify('Draft cancelled.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    function toggleMemoryEditor() {
      document.getElementById('ps-memory-editor').classList.toggle('hidden');
    }

    async function saveMemoryDocs() {
      const voice_profile = document.getElementById('ps-voice-profile').value;
      const story_bank = document.getElementById('ps-story-bank').value;
      try {
        await api('/api/social-posts/memory', {
          method: 'PUT',
          body: JSON.stringify({ voice_profile, story_bank }),
        });
        notify('Saved Voice Profile & Story Bank to Harness Memory.');
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function decideRubricRule(proposalId, approve) {
      try {
        await api('/api/social-posts/memory/rule', {
          method: 'POST',
          body: JSON.stringify({ proposal_id: proposalId, approve }),
        });
        notify(approve ? `Approved rule ${proposalId} into active memory.` : `Rejected rule ${proposalId}.`);
        await refreshState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function refreshWaBot() {
      const badge = document.getElementById('wa-bot-badge');
      const area = document.getElementById('wa-qr-area');
      const wl = document.getElementById('wa-whitelist');
      try {
        const st = await api('/api/whatsapp/status');
        if (wl && document.activeElement !== wl && !wl.dataset.loaded && Array.isArray(st.whitelist)) {
          wl.value = st.whitelist.join(', ');
          wl.dataset.loaded = '1';
        }
        if (st.ready) {
          badge.textContent = st.connected_phone ? `Connected (${st.connected_phone})` : 'Connected';
          badge.className = 'status-pill status-ok';
          area.innerHTML = `<div style="font-weight:700; color:var(--ok-text); margin-bottom:4px;">WhatsApp Bot Active</div><div class="hint" style="margin:0;">Message <code>/help</code> or <code>/post ...</code> from an authorized number (or Message Yourself with <code>/</code>).</div>`;
          return;
        }
        badge.textContent = st.status || 'disconnected';
        badge.className = 'status-pill status-warn';
        const q = await api('/api/whatsapp/qr');
        if (q.qr_data_url) {
          area.innerHTML = `<img src="${esc(q.qr_data_url)}" alt="WhatsApp QR" style="width:190px; height:190px; border-radius:10px; background:#fff; padding:8px;" /><div class="hint" style="margin:8px 0 0;">Scan in WhatsApp &rarr; Linked Devices</div>`;
        } else {
          area.innerHTML = `<div class="hint" style="margin:0;">${esc(q.error || 'Initializing QR code... click Refresh in 3s.')}</div>`;
        }
      } catch (e) {
        if (badge) { badge.textContent = 'unreachable'; badge.className = 'status-pill status-err'; }
        if (area) area.innerHTML = `<div class="hint" style="margin:0;">WhatsApp service unavailable: ${esc(e.message)}</div>`;
      }
    }

    async function resetWaBot() {
      try {
        await api('/api/whatsapp/reset', { method: 'POST' });
        notify('Resetting WhatsApp session...');
        setTimeout(refreshWaBot, 1800);
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function saveWaWhitelist() {
      const phones = (document.getElementById('wa-whitelist').value || '').trim();
      try {
        const res = await api('/api/whatsapp/whitelist', {
          method: 'PUT',
          body: JSON.stringify({ phones }),
        });
        document.getElementById('wa-whitelist').value = (res.whitelist || []).join(', ');
        notify('Saved authorized WhatsApp phone number(s).');
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function requestWaPairingCode() {
      const phone = (document.getElementById('wa-pair-phone').value || '').trim();
      const box = document.getElementById('wa-pair-code-box');
      if (!phone) { notify('Enter phone number with country code (e.g. 919876543210).'); return; }
      try {
        const res = await api('/api/whatsapp/pairing-code', {
          method: 'POST',
          body: JSON.stringify({ phone }),
        });
        box.textContent = `Pairing Code: ${res.pairing_code} (Enter in WhatsApp -> Linked Devices -> Link with phone number)`;
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function sendWaTest() {
      const phone = (document.getElementById('wa-test-phone').value || '').trim();
      if (!phone) { notify('Enter target phone number.'); return; }
      try {
        await api('/api/whatsapp/test-send', {
          method: 'POST',
          body: JSON.stringify({ phone, message: 'Zodiac LinkedIn Automation Bot is connected! Send /help for commands.' }),
        });
        notify('Test WhatsApp message sent!');
      } catch (e) { notify('Error: ' + e.message); }
    }

    let freeLabState = null;

    function renderFreeLabQuickQueries() {
      const box = document.getElementById('fl-quick-queries');
      if (!box) return;
      const queries = (state && Array.isArray(state.searches)) ? state.searches : [];
      if (!queries.length) { box.innerHTML = ''; return; }
      box.innerHTML = queries.slice(0, 6).map(q => `
        <button type="button" class="chip" style="padding:4px 10px; font-size:11.5px;" onclick="document.getElementById('fl-post-query').value=${esc(JSON.stringify(q))}">${esc(q)}</button>
      `).join('');
    }

    function toggleFreeLabRaw(kind) {
      const pre = document.getElementById(`fl-${kind}-raw`);
      if (pre) pre.classList.toggle('hidden');
    }

    function enrichFromFreeLab(url) {
      const inp = document.getElementById('fl-profile-url');
      if (inp) inp.value = url || '';
      runFreeLab('profile');
    }

    async function runFreeLab(action) {
      const body = { action };
      if (action === 'posts') {
        body.query = (document.getElementById('fl-post-query').value || '').trim();
        body.sort_by = document.getElementById('fl-post-sort').value || 'date_posted';
        body.max_results = parseInt(document.getElementById('fl-post-limit').value || '5', 10);
        body.expand_more = Boolean(document.getElementById('fl-post-expand').checked);
      } else if (action === 'people') {
        body.query = (document.getElementById('fl-people-query').value || '').trim();
        body.max_results = parseInt(document.getElementById('fl-people-limit').value || '5', 10);
      } else if (action === 'profile') {
        body.profile_url = (document.getElementById('fl-profile-url').value || '').trim();
      }
      try {
        await api('/api/free-lab/run', { method: 'POST', body: JSON.stringify(body) });
        notify(`Started free ${action} test! Checking LinkedIn safely (~20–60s)...`);
        await loadFreeLabState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function clearFreeLab() {
      try {
        await api('/api/free-lab/clear', { method: 'POST' });
        notify('Cleared Free Lab results.');
        await loadFreeLabState();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function loadFreeLabState() {
      try {
        freeLabState = await api('/api/free-lab/state');
        renderFreeLab(freeLabState);
        await loadScraperGuard();
      } catch (e) {
        notify('Could not load Free Lab: ' + e.message);
      }
    }

    function toggleAdvancedGuard() {
      const box = document.getElementById('sg-advanced-box');
      const btn = document.getElementById('btn-sg-adv');
      if (!box || !btn) return;
      const hidden = box.classList.toggle('hidden');
      btn.innerHTML = hidden ? 'Advanced OCI Settings &#9662;' : 'Hide OCI Settings &#9652;';
    }

    async function loadScraperGuard() {
      try {
        const snap = await api('/api/scraper/config');
        const cfg = snap.config || {};
        if (document.getElementById('sg-provider')) document.getElementById('sg-provider').value = cfg.provider || 'apify';
        if (document.getElementById('sg-identities') && document.activeElement !== document.getElementById('sg-identities')) {
          document.getElementById('sg-identities').value = (cfg.scraper_identities || []).join(', ');
        }
        if (document.getElementById('sg-proxy') && document.activeElement !== document.getElementById('sg-proxy')) {
          document.getElementById('sg-proxy').value = cfg.scraper_proxy_url || '';
        }
        if (document.getElementById('sg-hour-cap')) document.getElementById('sg-hour-cap').value = cfg.max_searches_per_hour || 3;
        if (document.getElementById('sg-day-cap')) document.getElementById('sg-day-cap').value = cfg.max_searches_per_day || 8;
        if (document.getElementById('sg-start-hr')) document.getElementById('sg-start-hr').value = cfg.active_start_hour_ist ?? 9;
        if (document.getElementById('sg-end-hr')) document.getElementById('sg-end-hr').value = cfg.active_end_hour_ist ?? 21;
        if (document.getElementById('sg-strict-iso')) document.getElementById('sg-strict-iso').checked = Boolean(cfg.strict_isolation);
        if (document.getElementById('sg-req-proxy')) document.getElementById('sg-req-proxy').checked = Boolean(cfg.require_proxy);

        const badge = document.getElementById('sg-oci-badge');
        if (badge) {
          if (snap.oci_ready) { badge.textContent = 'OCI Ready (Burner + Proxy + Isolated)'; badge.className = 'status-pill status-ok'; }
          else if (snap.has_connected_burner) { badge.textContent = 'Mac Safe (Add Proxy for Cloud OCI)'; badge.className = 'status-pill status-warn'; }
          else { badge.textContent = 'Test Mode (No Burner Connected Yet)'; badge.className = 'status-pill status-neutral'; }
        }
        const clk = document.getElementById('sg-ist-clock');
        if (clk) {
          clk.textContent = `${snap.ist_time || ''} · ${snap.within_active_hours_ist ? 'Active IST window' : 'Sleeping (Outside IST window)'}`;
        }

        const tbl = document.getElementById('sg-health-table');
        if (tbl) {
          const rows = snap.identities || [];
          tbl.innerHTML = '<div class="table-wrap"><table class="ds-table"><thead><tr><th>Identity</th><th>Role</th><th>Cookies</th><th>1h / 24h Searches</th><th>Profiles Today</th><th>Status</th></tr></thead><tbody>' +
            rows.map(r => `
              <tr>
                <td><code>${esc(r.identity)}</code></td>
                <td>${r.role === 'outreach' ? '<span class="status-pill status-neutral">Outreach Only</span>' : '<span class="status-pill status-ok">Burner Scraper</span>'}</td>
                <td>${r.cookies_present ? 'Saved' : '<span style="color:var(--muted);">Missing</span>'}</td>
                <td>${r.searches_1h}/${cfg.max_searches_per_hour} · ${r.searches_24h}/${cfg.max_searches_per_day}</td>
                <td>${r.profiles_24h}/${cfg.max_profiles_per_day}</td>
                <td>${r.locked
                  ? `<span class="status-pill status-err">Locked</span> <button class="btn sec sm" onclick="unlockScraper('${esc(r.identity)}')">Unlock</button>`
                  : (r.cooldown_sec > 0 ? `<span class="status-pill status-warn">Cooldown ${r.cooldown_sec}s</span>` : '<span class="status-pill status-ok">Healthy</span>')}</td>
              </tr>
            `).join('') + '</tbody></table></div>';
        }
      } catch (e) { /* non-fatal */ }
    }

    async function saveScraperGuard() {
      try {
        await api('/api/scraper/config', {
          method: 'PUT',
          body: JSON.stringify({
            provider: document.getElementById('sg-provider').value,
            scraper_identities: document.getElementById('sg-identities').value,
            scraper_proxy_url: document.getElementById('sg-proxy').value.trim(),
            max_searches_per_hour: parseInt(document.getElementById('sg-hour-cap').value || '3', 10),
            max_searches_per_day: parseInt(document.getElementById('sg-day-cap').value || '8', 10),
            active_start_hour_ist: parseInt(document.getElementById('sg-start-hr').value || '9', 10),
            active_end_hour_ist: parseInt(document.getElementById('sg-end-hr').value || '21', 10),
            strict_isolation: Boolean(document.getElementById('sg-strict-iso').checked),
            require_proxy: Boolean(document.getElementById('sg-req-proxy').checked),
          }),
        });
        notify('Saved Scraper Engine & OCI safety settings.');
        await loadScraperGuard();
      } catch (e) { notify('Error saving settings: ' + e.message); }
    }

    async function unlockScraper(identity) {
      try {
        await api(`/api/scraper/unlock/${encodeURIComponent(identity)}`, { method: 'POST' });
        notify(`Unlocked ${identity}.`);
        await loadScraperGuard();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function testScoreFreeLabPost(idx) {
      const items = (freeLabState && freeLabState.posts_result && freeLabState.posts_result.items) || [];
      const it = items[idx];
      const box = document.getElementById(`fl-score-box-${idx}`);
      if (!it || !box) return;
      box.classList.remove('hidden');
      box.innerHTML = '<span class="hint">Scoring against Zodiac HR &amp; Training rubric + checking company email waterfall...</span>';
      try {
        const res = await api('/api/free-lab/score-post', {
          method: 'POST',
          body: JSON.stringify({
            post_text: it.post_text || '',
            author_name: it.author_name || '',
            author_headline: it.author_headline || '',
            post_age: it.post_age || '',
            company: '',
            external_links: it.external_links || [],
          }),
        });
        const sc = res.scoring || {};
        const r = sc.result || {};
        const wf = res.email_waterfall || {};
        const badgeCls = r.priority === 'HOT' || r.priority === 'WARM' ? 'status-ok' : (r.priority === 'REVIEW' ? 'status-warn' : 'status-neutral');
        box.innerHTML = `
          <div class="row" style="justify-content:space-between; margin-bottom:4px;">
            <div>
              <span class="status-pill ${badgeCls}">${esc(r.priority || 'REJECT')} · ${esc(r.lead_score ?? 0)}/100</span>
              <span class="status-pill status-neutral" style="margin-left:4px;">${esc(r.buyer_intent || '—')} · ${esc(r.service_category || 'noise')}</span>
              <span class="hint" style="margin-left:6px;">(${esc(sc.stage || '')})</span>
            </div>
            ${wf.domain ? `<span class="hint">Domain: <code>${esc(wf.domain)}</code> · MX: ${wf.mx_valid ? 'Valid' : 'None'}</span>` : ''}
          </div>
          ${r.evidence_quote ? `<div style="font-size:12px; margin-bottom:4px;"><strong>Evidence:</strong> &ldquo;${esc(r.evidence_quote)}&rdquo;</div>` : ''}
          <div style="font-size:12.5px; margin-bottom:4px;">${esc(r.reason || '')}</div>
          ${(wf.website_emails || []).length ? `<div style="font-size:12px;"><strong>Company Site Emails:</strong> ${wf.website_emails.map(e => `<code>${esc(e)}</code>`).join(', ')}</div>` : ''}
          ${(wf.pattern_candidates || []).length ? `<div style="font-size:12px;"><strong>MX-Checked Patterns:</strong> ${wf.pattern_candidates.map(e => `<code>${esc(e)}</code>`).join(', ')}</div>` : ''}
        `;
      } catch (e) {
        box.innerHTML = `<span style="color:var(--err-text);">Score test failed: ${esc(e.message)}</span>`;
      }
    }

    function renderFreeLab(data) {
      if (!data) return;
      const job = data.job || {};
      const badge = document.getElementById('fl-job-badge');
      const banner = document.getElementById('fl-status-banner');
      const bannerTxt = document.getElementById('fl-status-text');
      const busy = job.status === 'queued' || job.status === 'running';

      ['fl-btn-posts', 'fl-btn-people', 'fl-btn-profile'].forEach(id => {
        const b = document.getElementById(id);
        if (b) b.disabled = busy;
      });

      if (badge) {
        if (busy) { badge.textContent = `${job.action || 'task'}: ${job.status}...`; badge.className = 'status-pill status-warn'; }
        else if (job.status === 'completed') { badge.textContent = `Completed (${job.action})`; badge.className = 'status-pill status-ok'; }
        else if (job.status === 'failed') { badge.textContent = `Failed (${job.action})`; badge.className = 'status-pill status-err'; }
        else { badge.textContent = 'Idle'; badge.className = 'status-pill status-neutral'; }
      }

      if (banner && bannerTxt) {
        if (job.error) {
          banner.classList.remove('hidden');
          bannerTxt.style.color = 'var(--err-text)';
          bannerTxt.textContent = `Error: ${job.error}`;
        } else if (job.message) {
          banner.classList.remove('hidden');
          bannerTxt.style.color = busy ? 'var(--warn-text)' : 'var(--ok-text)';
          bannerTxt.textContent = job.message;
        } else {
          banner.classList.add('hidden');
        }
      }

      // Render Posts
      const pr = data.posts_result;
      const postsBox = document.getElementById('fl-posts-results');
      const postsMeta = document.getElementById('fl-posts-meta');
      const postsRaw = document.getElementById('fl-posts-raw');
      if (postsBox && pr) {
        postsMeta.textContent = `· "${pr.query}" (${pr.count} posts in ${pr.duration_sec}s)`;
        postsRaw.textContent = JSON.stringify(pr, null, 2);
        const items = pr.items || [];
        postsBox.innerHTML = !items.length
          ? '<div class="empty">0 posts matched this query on LinkedIn.</div>'
          : items.map((it, idx) => `
            <div style="border:1px solid var(--border); border-radius:10px; padding:12px 14px; margin-bottom:10px;">
              <div class="row" style="justify-content:space-between; margin-bottom:6px;">
                <div>
                  <strong>#${idx + 1} ${esc(it.author_name)}</strong>
                  ${it.post_age ? `<span class="status-pill status-neutral" style="margin-left:6px;">${esc(it.post_age)}</span>` : ''}
                  ${it.post_url ? `<span class="status-pill status-ok" style="margin-left:6px;">Post Link Ready</span>` : (it.urn ? `<span class="status-pill status-ok" style="margin-left:6px;">${esc(it.urn)}</span>` : '<span class="status-pill status-neutral" style="margin-left:6px;">Hash ID Only</span>')}
                </div>
                <div class="row">
                  ${it.author_url && it.author_url.includes('/in/') ? `<button class="btn sec sm" onclick="enrichFromFreeLab(${esc(JSON.stringify(it.author_url))})">Test Enrich Author</button>` : ''}
                  <button class="btn sec sm" onclick="testScoreFreeLabPost(${idx})">Test Zodiac Score</button>
                  ${it.author_url ? `<a class="btn sec sm" href="${esc(it.author_url)}" target="_blank" rel="noopener">Author</a>` : ''}
                  ${it.post_url ? `<a class="btn sm" href="${esc(it.post_url)}" target="_blank" rel="noopener">Open Post</a>` : ''}
                </div>
              </div>
              ${it.author_headline ? `<div class="hint" style="margin:0 0 6px;">${esc(it.author_headline)}</div>` : ''}
              <div style="white-space:pre-wrap; font-size:13px; line-height:1.45;">${esc(it.post_text)}</div>
              <div style="margin-top:8px; font-size:12px;"><strong>Post Link:</strong> ${it.post_url ? `<a class="link" href="${esc(it.post_url)}" target="_blank" rel="noopener">${esc(it.post_url)}</a>` : '<span style="color:var(--muted);">Not returned by LinkedIn</span>'}</div>
              ${(it.extracted_emails || []).length ? `<div style="margin-top:4px; font-size:12px;"><strong>Emails found:</strong> ${(it.extracted_emails || []).map(e => `<code>${esc(e)}</code>`).join(', ')}</div>` : ''}
              ${(it.external_links || []).length ? `<div style="margin-top:4px; font-size:12px;"><strong>Links:</strong> ${(it.external_links || []).map(u => `<a class="link" href="${esc(u)}" target="_blank" rel="noopener">${esc(u)}</a>`).join(' · ')}</div>` : ''}
              <div id="fl-score-box-${idx}" class="hidden" style="margin-top:8px; padding:10px 12px; border-radius:8px; background:var(--soft); border:1px solid var(--border);"></div>
            </div>
          `).join('');
      } else if (postsBox) {
        postsMeta.textContent = '';
        postsRaw.textContent = '';
        postsBox.innerHTML = '<div class="empty">No Free Post Search run yet. Click <strong>Run Free Post Search</strong> above to test live LinkedIn extraction.</div>';
      }

      // Render People
      const pe = data.people_result;
      const peopleBox = document.getElementById('fl-people-results');
      const peopleMeta = document.getElementById('fl-people-meta');
      const peopleRaw = document.getElementById('fl-people-raw');
      if (peopleBox && pe) {
        peopleMeta.textContent = `· "${pe.keywords}" (${pe.open_profiles} open, ${pe.masked_profiles} masked in ${pe.duration_sec}s)`;
        peopleRaw.textContent = JSON.stringify(pe, null, 2);
        const items = pe.items || [];
        peopleBox.innerHTML = !items.length
          ? '<div class="empty">0 people returned on LinkedIn.</div>'
          : '<div class="table-wrap"><table class="ds-table"><thead><tr><th>Name</th><th>Headline</th><th>Location</th><th>Visibility</th><th>Action</th></tr></thead><tbody>' +
            items.map(p => `
              <tr>
                <td><strong>${esc(p.name)}</strong></td>
                <td>${esc(p.headline)}${p.current_or_past ? `<div class="hint" style="margin:2px 0 0; font-size:11.5px;">${esc(p.current_or_past)}</div>` : ''}</td>
                <td>${esc(p.location || '—')}</td>
                <td>${p.is_masked ? '<span class="status-pill status-warn">Masked (Out of Network)</span>' : '<span class="status-pill status-ok">Open Profile</span>'}</td>
                <td>${p.profile_url ? `<div class="row"><a class="btn sec sm" href="${esc(p.profile_url)}" target="_blank" rel="noopener">Open</a><button class="btn sec sm" onclick="enrichFromFreeLab(${esc(JSON.stringify(p.profile_url))})">Enrich</button></div>` : '<span class="hint" style="margin:0;">No URL</span>'}</td>
              </tr>
            `).join('') + '</tbody></table></div>';
      } else if (peopleBox) {
        peopleMeta.textContent = '';
        peopleRaw.textContent = '';
        peopleBox.innerHTML = '<div class="empty">No Free People Search run yet. Click <strong>Run Free People Search</strong> above to compare results &amp; check how many profiles are open vs masked.</div>';
      }

      // Render Profile Enrichment
      const prof = data.profile_result;
      const profBox = document.getElementById('fl-profile-results');
      const profMeta = document.getElementById('fl-profile-meta');
      const profRaw = document.getElementById('fl-profile-raw');
      if (profBox && prof) {
        profMeta.textContent = `· ${prof.full_name || 'Profile'} (${prof.duration_sec}s)`;
        profRaw.textContent = JSON.stringify(prof, null, 2);
        profBox.innerHTML = `
          <div style="border:1px solid var(--border); border-radius:10px; padding:14px;">
            <div class="row" style="justify-content:space-between; margin-bottom:8px;">
              <div>
                <h3 style="margin:0;">${esc(prof.full_name || 'LinkedIn Profile')}</h3>
                <div class="hint" style="margin:2px 0 0;">${esc(prof.headline || '')}</div>
              </div>
              <a class="btn sec sm" href="${esc(prof.profile_url)}" target="_blank" rel="noopener">Open Profile</a>
            </div>
            <div class="grid-2" style="font-size:13px; margin:10px 0;">
              <div><strong>Location:</strong> ${esc(prof.location || '—')}</div>
              <div><strong>Connections:</strong> ${esc(prof.connections || '—')}</div>
              <div><strong>Current Company:</strong> ${prof.current_company_url ? `<a class="link" href="${esc(prof.current_company_url)}" target="_blank" rel="noopener">${esc(prof.current_company)}</a>` : esc(prof.current_company || '—')}</div>
              <div><strong>Emails in Bio:</strong> ${(prof.extracted_emails || []).length ? (prof.extracted_emails || []).map(e => `<code>${esc(e)}</code>`).join(', ') : '<span style="color:var(--muted);">None public (LinkedIn privacy)</span>'}</div>
            </div>
            ${prof.about ? `<div style="margin-top:8px;"><strong>About:</strong><div style="white-space:pre-wrap; font-size:12.5px; color:var(--text-secondary); margin-top:3px;">${esc(prof.about)}</div></div>` : ''}
            ${prof.experience ? `<div style="margin-top:10px;"><strong>Experience:</strong><div style="white-space:pre-wrap; font-size:12.5px; color:var(--text-secondary); margin-top:3px;">${esc(prof.experience)}</div></div>` : ''}
          </div>
        `;
      } else if (profBox) {
        profMeta.textContent = '';
        profRaw.textContent = '';
        profBox.innerHTML = '<div class="empty">No profile enriched yet. Paste any <code>/in/...</code> URL or click <strong>Enrich</strong> on any Post or People card above.</div>';
      }
    }

    function fmtTs(iso) {
      if (!iso) return '—';
      try {
        return new Date(iso).toLocaleString('en-IN', { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
      } catch (_) {
        return String(iso).slice(0, 16).replace('T', ' ');
      }
    }

    async function loadJobAnalytics() {
      try {
        const d = await api('/api/analytics/jobs-dashboard');
        const isAdmin = d.role === 'admin';
        const mm = d.mail_metrics || {};
        const pm = d.post_metrics || {};

        const mailCards = document.getElementById('ja-mail-cards');
        if (mailCards && isAdmin) {
          mailCards.innerHTML = [
            { val: mm.total_received || 0, lbl: 'Total Mail Received', sub: `${mm.non_jd_ignored || 0} non-JD ignored` },
            { val: mm.jd_detected || 0, lbl: 'JD Emails Detected', sub: 'Classified hiring JDs' },
            { val: mm.duplicates_skipped || 0, lbl: 'Duplicates Skipped', sub: '30-day dedupe shield' },
            { val: mm.posted_total || 0, lbl: 'JD Auto-Posted', sub: `${mm.posted_with_image || 0} poster · ${mm.posted_text_fallback || 0} text fallback` },
            { val: (mm.remaining_queue || 0) + ' / ' + (mm.failed_count || 0), lbl: 'Remaining / Failed', sub: 'In queue vs failed' },
          ].map(c => `
            <div class="stat">
              <div class="stat-val">${esc(c.val)}</div>
              <div class="stat-lbl">${esc(c.lbl)}</div>
              <div class="hint" style="margin:3px 0 0; font-size:11px;">${esc(c.sub)}</div>
            </div>
          `).join('');
        }

        const postCards = document.getElementById('ja-post-cards');
        if (postCards) {
          postCards.innerHTML = [
            { val: pm.total_drafts || 0, lbl: isAdmin ? 'Total Job Posts' : 'My Job Posts', sub: `${pm.drafts_pending || 0} awaiting / queued` },
            { val: pm.drafts_published || 0, lbl: 'Published Jobs', sub: `${pm.drafts_text_fallback || 0} published text-fallback` },
            { val: pm.dispatches_published || 0, lbl: 'LinkedIn Dispatches', sub: `${pm.dispatches_queued || 0} queued · ${pm.dispatches_failed || 0} failed` },
          ].map(c => `
            <div class="stat">
              <div class="stat-val">${esc(c.val)}</div>
              <div class="stat-lbl">${esc(c.lbl)}</div>
              <div class="hint" style="margin:3px 0 0; font-size:11px;">${esc(c.sub)}</div>
            </div>
          `).join('');
        }

        const chartEl = document.getElementById('ja-daily-chart');
        const lblEl = document.getElementById('ja-daily-labels');
        const roEl = document.getElementById('ja-chart-readout');
        const days = d.daily_posts || [];
        if (chartEl && lblEl) {
          if (!days.length) {
            chartEl.innerHTML = '<div class="hint" style="margin:auto;">No job posts recorded in database yet.</div>';
            lblEl.innerHTML = '';
          } else {
            const maxVal = Math.max(1, ...days.map(x => Number(x.total_posts || 0)));
            chartEl.innerHTML = days.map((x, idx) => {
              const tot = Number(x.total_posts || 0);
              const pub = Number(x.published_posts || 0);
              const fb = Number(x.fallback_posts || 0);
              const h = tot > 0 ? Math.max(14, Math.round((tot / maxVal) * 100)) : 8;
              const col = pub > 0 ? 'var(--accent)' : 'var(--accent2)';
              return `<button type="button" data-idx="${idx}" class="bento-bar" style="flex:1; min-width:14px; height:${h}%; background:${col}; border:0; border-radius:6px 6px 2px 2px; cursor:pointer;" aria-label="${esc(x.day)}: ${pub} published of ${tot}"></button>`;
            }).join('');
            lblEl.innerHTML = `<span>${esc(days[0].day)}</span><span>${esc(days[days.length - 1].day)}</span>`;
            chartEl.querySelectorAll('.bento-bar').forEach(btn => {
              const row = days[Number(btn.dataset.idx)];
              const show = () => {
                if (roEl) roEl.textContent = `${row.day} · ${row.published_posts} published (${row.fallback_posts} text fallback) / ${row.total_posts} created`;
              };
              btn.addEventListener('pointerenter', show);
              btn.addEventListener('focus', show);
            });
          }
        }

        const tlTbl = document.getElementById('ja-tl-table');
        if (tlTbl && isAdmin) {
          const rows = d.tl_summary || [];
          tlTbl.innerHTML = !rows.length
            ? '<div class="empty">No users found.</div>'
            : '<div class="table-wrap"><table class="ds-table"><thead><tr><th>Member</th><th>Role</th><th>LinkedIn Session</th><th>Posts Created</th><th>Published</th><th>Failed</th><th>Last Posted</th></tr></thead><tbody>' +
              rows.map(u => `
                <tr>
                  <td><strong>${esc(u.full_name)}</strong><div class="hint" style="margin:2px 0 0;">${esc(u.email)}</div></td>
                  <td><span class="status-pill ${u.role === 'admin' ? 'status-ok' : 'status-neutral'}">${esc(u.role)}</span></td>
                  <td><span class="status-pill ${u.cookie_connected ? 'status-ok' : 'status-warn'}">${u.cookie_connected ? esc(u.linkedin_identity_name) : 'Not Connected'}</span></td>
                  <td>${u.drafts_created || 0}</td>
                  <td><strong>${u.published_count || 0}</strong></td>
                  <td>${u.failed_count || 0}</td>
                  <td>${esc(fmtTs(u.last_posted_at))}</td>
                </tr>
              `).join('') + '</tbody></table></div>';
        }

        const mailTbl = document.getElementById('ja-mail-table');
        if (mailTbl && isAdmin) {
          const emails = d.recent_emails || [];
          mailTbl.innerHTML = !emails.length
            ? '<div class="empty">No emails scanned yet. Configure IMAP in <strong>Team &amp; Mail Config</strong> or run an ingest test.</div>'
            : '<div class="table-wrap"><table class="ds-table"><thead><tr><th>Received</th><th>Sender</th><th>Subject</th><th>JD Check</th><th>Duplicate</th><th>Outcome</th><th>LinkedIn Link</th></tr></thead><tbody>' +
              emails.map(e => `
                <tr>
                  <td>${esc(fmtTs(e.received_at || e.created_at))}</td>
                  <td><strong>${esc(e.sender_name || 'Unknown')}</strong><div class="hint" style="margin:2px 0 0;">${esc(e.sender_email || '')}</div></td>
                  <td>${esc(e.subject || '(No Subject)')}</td>
                  <td><span class="status-pill ${e.is_jd ? 'status-ok' : 'status-neutral'}">${e.is_jd ? 'JD' : 'Non-JD'}</span><div class="hint" style="margin:2px 0 0;">${esc(e.classification_reason || '')}</div></td>
                  <td>${e.is_duplicate ? `<span class="status-pill status-warn">Duplicate of #${e.duplicate_of_email_id || '?'}</span>` : '<span class="status-pill status-ok">Unique</span>'}</td>
                  <td><span class="status-pill ${String(e.pipeline_status || '').startsWith('posted') ? 'status-ok' : (e.pipeline_status === 'failed' ? 'status-err' : 'status-neutral')}">${esc(e.pipeline_status)}</span>${e.error_message ? `<div class="hint" style="margin:2px 0 0;color:var(--err-text);">${esc(e.error_message)}</div>` : ''}</td>
                  <td>${e.linkedin_post_url ? `<a class="link" href="${esc(e.linkedin_post_url)}" target="_blank" rel="noopener">Open Post</a>` : (e.post_draft_id ? `Draft #${e.post_draft_id}` : '—')}</td>
                </tr>
              `).join('') + '</tbody></table></div>';
        }

        const timeTbl = document.getElementById('ja-timeline-table');
        if (timeTbl) {
          const items = d.timeline || [];
          timeTbl.innerHTML = !items.length
            ? '<div class="empty">No LinkedIn dispatches recorded yet.</div>'
            : '<div class="table-wrap"><table class="ds-table"><thead><tr><th>When</th><th>Actor / Mail Sender</th><th>Target Account</th><th>Brief / Subject</th><th>Mode</th><th>Status</th><th>Post Link</th></tr></thead><tbody>' +
              items.map(t => `
                <tr>
                  <td>${esc(fmtTs(t.published_at || t.created_at))}</td>
                  <td><strong>${esc(t.actor_name || 'System')}</strong>${t.mail_sender_email ? `<div class="hint" style="margin:2px 0 0;">${esc(t.mail_sender_email)}</div>` : ''}</td>
                  <td><span class="status-pill ${t.is_central_mirror ? 'status-neutral' : 'status-ok'}">${t.is_central_mirror ? 'Central Mirror' : 'Personal'}: ${esc(t.target_identity_name)}</span></td>
                  <td>${esc((t.mail_subject || t.user_prompt || '').slice(0, 90))}</td>
                  <td>${t.used_text_fallback ? '<span class="status-pill status-warn">Text Fallback</span>' : esc(t.image_status || 'text')}</td>
                  <td><span class="status-pill ${t.status === 'published' ? 'status-ok' : (t.status === 'failed' ? 'status-err' : 'status-neutral')}">${esc(t.status)}</span>${t.error_message ? `<div class="hint" style="margin:2px 0 0;color:var(--err-text);">${esc(t.error_message)}</div>` : ''}</td>
                  <td>${t.linkedin_post_url ? `<a class="link" href="${esc(t.linkedin_post_url)}" target="_blank" rel="noopener">View</a>` : '—'}</td>
                </tr>
              `).join('') + '</tbody></table></div>';
        }
      } catch (e) {
        notify('Analytics load error: ' + e.message);
      }
    }

    async function loadTeamAndMail() {
      try {
        const [uRes, mRes] = await Promise.all([api('/api/users'), api('/api/mail/config')]);
        const users = uRes.users || [];
        const tbl = document.getElementById('tm-users-table');
        if (tbl) {
          tbl.innerHTML = !users.length
            ? '<div class="empty">No users yet.</div>'
            : '<div class="table-wrap"><table class="ds-table"><thead><tr><th>Name</th><th>Role</th><th>LinkedIn ID</th><th>Status</th><th></th></tr></thead><tbody>' +
              users.map(u => `
                <tr>
                  <td><strong>${esc(u.full_name)}</strong><div class="hint" style="margin:2px 0 0;">${esc(u.email)}</div></td>
                  <td>${esc(u.role)}</td>
                  <td><code>${esc(u.linkedin_identity_name || 'bd-bot-1')}</code> ${u.cookie_connected ? '<span class="status-pill status-ok">Connected</span>' : '<span class="status-pill status-neutral">No Session</span>'}</td>
                  <td><span class="status-pill ${u.is_active ? 'status-ok' : 'status-err'}">${u.is_active ? 'Active' : 'Disabled'}</span></td>
                  <td>${u.id === 1 ? '<span class="hint" style="margin:0;">Primary Admin</span>' : `<button type="button" class="btn sec sm" onclick="toggleUserActive(${u.id}, ${!u.is_active})">${u.is_active ? 'Disable' : 'Enable'}</button>`}</td>
                </tr>
              `).join('') + '</tbody></table></div>';
        }

        const cfg = mRes.config || {};
        const badge = document.getElementById('tm-mail-badge');
        const hasPw = Boolean(cfg.imap_password_set);
        if (badge) {
          badge.textContent = cfg.enabled ? (hasPw ? 'Auto-Polling ON' : 'Missing Password') : 'Polling OFF';
          badge.className = 'status-pill ' + (cfg.enabled && hasPw ? 'status-ok' : 'status-warn');
        }
        if (document.getElementById('tm-imap-host')) document.getElementById('tm-imap-host').value = cfg.imap_host || '';
        if (document.getElementById('tm-imap-port')) document.getElementById('tm-imap-port').value = cfg.imap_port || 993;
        if (document.getElementById('tm-imap-user')) document.getElementById('tm-imap-user').value = cfg.imap_user || '';
        if (document.getElementById('tm-imap-folder')) document.getElementById('tm-imap-folder').value = cfg.imap_folder || 'INBOX';
        if (document.getElementById('tm-mail-enabled')) document.getElementById('tm-mail-enabled').checked = Boolean(cfg.enabled);
        if (document.getElementById('tm-mail-autopublish')) document.getElementById('tm-mail-autopublish').checked = cfg.auto_publish !== false;
        if (document.getElementById('tm-mail-withimg')) document.getElementById('tm-mail-withimg').checked = cfg.auto_image !== false;
      } catch (e) {
        notify('Could not load Team & Mail settings: ' + e.message);
      }
    }

    async function createTeamLeadUser() {
      const full_name = document.getElementById('tm-user-name').value.trim();
      const email = document.getElementById('tm-user-email').value.trim();
      const password = document.getElementById('tm-user-pass').value;
      const role = document.getElementById('tm-user-role').value || 'tl';
      if (!full_name || !email || password.length < 6) {
        notify('Enter full name, email, and a password of at least 6 characters.');
        return;
      }
      try {
        const res = await api('/api/users', { method: 'POST', body: JSON.stringify({ full_name, email, password, role }) });
        document.getElementById('tm-user-name').value = '';
        document.getElementById('tm-user-email').value = '';
        document.getElementById('tm-user-pass').value = '';
        notify(`Created ${res.user.role} account for ${res.user.full_name} (${res.user.linkedin_identity_name}).`);
        await loadTeamAndMail();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function toggleUserActive(uid, isActive) {
      try {
        await api(`/api/users/${uid}`, { method: 'PATCH', body: JSON.stringify({ is_active: isActive }) });
        notify(isActive ? 'Account enabled.' : 'Account disabled.');
        await loadTeamAndMail();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function saveMailConfig() {
      const payload = {
        imap_host: document.getElementById('tm-imap-host').value.trim(),
        imap_port: Number(document.getElementById('tm-imap-port').value || 993),
        imap_user: document.getElementById('tm-imap-user').value.trim(),
        imap_folder: document.getElementById('tm-imap-folder').value.trim() || 'INBOX',
        enabled: document.getElementById('tm-mail-enabled').checked,
        auto_publish: document.getElementById('tm-mail-autopublish').checked,
        auto_image: document.getElementById('tm-mail-withimg').checked,
        allow_text_fallback: true,
      };
      const pw = document.getElementById('tm-imap-pass').value;
      if (pw) payload.imap_password = pw;
      try {
        await api('/api/mail/config', { method: 'PUT', body: JSON.stringify(payload) });
        document.getElementById('tm-imap-pass').value = '';
        notify('Saved JD IMAP mailbox configuration.');
        await loadTeamAndMail();
      } catch (e) { notify('Error: ' + e.message); }
    }

    async function testMailConnection() {
      const msg = document.getElementById('tm-mail-msg');
      if (msg) msg.textContent = 'Testing IMAP connection...';
      try {
        const res = await api('/api/mail/test-connection', { method: 'POST' });
        if (msg) msg.textContent = res.ok ? `${res.detail || 'Connected'} (total: ${res.total || 0}, unseen: ${res.unseen || 0})` : `Failed: ${res.detail || 'Error'}`;
        notify(res.ok ? 'IMAP connection OK!' : ('IMAP failed: ' + (res.detail || 'check credentials')));
      } catch (e) {
        if (msg) msg.textContent = 'Error: ' + e.message;
        notify('Error: ' + e.message);
      }
    }

    async function pollMailNow() {
      try {
        const res = await api('/api/mail/poll-now', { method: 'POST' });
        notify(res.status === 'queued' ? `Mail poll queued (task ${res.task_id})` : `Mail poll done: ${JSON.stringify(res)}`);
        if (activeTab === 'job-analytics') loadJobAnalytics();
      } catch (e) { notify('Poll error: ' + e.message); }
    }

    async function runIngestMailTest() {
      const msg = document.getElementById('tm-test-result');
      const payload = {
        sender_name: document.getElementById('tm-test-sname').value.trim(),
        sender_email: document.getElementById('tm-test-semail').value.trim(),
        subject: document.getElementById('tm-test-subject').value.trim(),
        body: document.getElementById('tm-test-body').value.trim(),
      };
      if (!payload.sender_email || !payload.subject || payload.body.length < 10) {
        notify('Enter sender email, subject, and at least 10 characters of JD email body.');
        return;
      }
      if (msg) msg.textContent = 'Analyzing & checking 30-day deduplication...';
      try {
        const res = await api('/api/mail/ingest-test', { method: 'POST', body: JSON.stringify(payload) });
        if (msg) {
          msg.textContent = `Status: ${res.status}${res.draft_id ? ' (Draft #' + res.draft_id + ')' : ''}${res.duplicate_of_email_id ? ' (Duplicate of Email #' + res.duplicate_of_email_id + ')' : ''} ${res.reason || ''}`;
        }
        notify(`Email ingest result: ${res.status}`);
        await refreshState();
      } catch (e) {
        if (msg) msg.textContent = 'Error: ' + e.message;
        notify('Error: ' + e.message);
      }
    }

    syncThemeToggleLabel();
    refreshState().then(() => {
      if (state && state.user && state.user.role === 'admin') {
        refreshWaBot();
        refreshChatGPTStatus();
      }
    });
    setInterval(refreshState, 8000);
    setInterval(() => {
      if (activeTab === 'setup' && (!state || !state.user || state.user.role === 'admin')) {
        refreshWaBot(); refreshChatGPTStatus();
      }
      if (activeTab === 'free-lab' && freeLabState && freeLabState.job && (freeLabState.job.status === 'queued' || freeLabState.job.status === 'running')) {
        loadFreeLabState();
      }
    }, 3000);
  </script>
</body>
</html>
"""
