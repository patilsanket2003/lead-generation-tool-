"""Publisher task: humanoid LinkedIn text-post publishing with selector memory."""

from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import time
from pathlib import Path
from typing import Any, Optional

import httpx
import redis
from dotenv import load_dotenv
from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_active_identity_name, get_sync_session, is_feature_enabled, write_audit_log_sync
from app.services.post_studio import get_memory_root
from app.services.stealth_browser import BlockDetected, StealthBrowser
from app.services.telegram_client import send_text_alert_sync
from app.tasks.actor import (
    CircuitBreakerOpen,
    _get_redis_client,
    _increment_account_health,
    _mark_identity_restricted,
)
from skills_linkedin.lib import memory

load_dotenv()

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
MEDIA_DIR = PROJECT_ROOT / ".sessions" / "post_media"

_START_POST_SELECTORS = [
    "[aria-label='Start a post']",
    "[role='button']:has-text('Start a post')",
    "div:text-is('Start a post')",
    "button:has-text('Start a post')",
    "button.share-box-feed-entry__trigger",
    "div.share-box-feed-entry__top-bar button",
    "button[aria-label*='Start a post' i]",
]

_EDITOR_SELECTORS = [
    "div.ProseMirror[contenteditable='true']",
    "div[role='textbox'][contenteditable='true']",
    "div[role='dialog'] div.ql-editor[contenteditable='true']",
    "div[role='dialog'] div[role='textbox'][contenteditable='true']",
    "[role='dialog'] [contenteditable='true']",
]

_SUBMIT_POST_SELECTORS = [
    "button:not([disabled]):not([aria-disabled='true']):has(span:text-is('Post'))",
    "div[role='dialog'] button.share-actions__primary-action:not([disabled]):not([aria-disabled='true'])",
    "div[role='dialog'] button:not([disabled]):not([aria-disabled='true']):has(span:text-is('Post'))",
    "button[aria-label='Post']:not([disabled]):not([aria-disabled='true'])",
]


def _notify_sync(draft: dict[str, Any], message: str) -> None:
    """Send publish results/errors to Telegram and (for WhatsApp-originated or connected bot) WhatsApp."""
    try:
        send_text_alert_sync(message)
    except Exception:
        pass

    wa_url = os.getenv("WHATSAPP_SERVICE_URL", "http://whatsapp:4000").strip().rstrip("/")
    if not wa_url:
        return
    try:
        targets: list[str] = []
        raw_wl = os.getenv("ALLOWED_WHATSAPP_PHONES", "")
        if not raw_wl:
            redis_url = os.getenv("REDIS_URL", "").strip()
            if redis_url:
                try:
                    raw_wl = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1).get(
                        "bd_agent:whatsapp:allowed_phones"
                    ) or ""
                except Exception:
                    pass
        for part in str(raw_wl).split(","):
            digits = "".join(ch for ch in part if ch.isdigit())
            if len(digits) == 10:
                digits = "91" + digits
            if digits and digits not in targets:
                targets.append(digits)

        if not targets or draft.get("source_channel") == "whatsapp":
            try:
                st = httpx.get(f"{wa_url}/status", timeout=5.0).json()
                conn = str(st.get("connected_phone") or "").strip()
                if conn and conn not in targets:
                    targets.append(conn)
            except Exception:
                pass

        for phone in targets:
            try:
                httpx.post(f"{wa_url}/send", json={"phone": phone, "message": message[:4000]}, timeout=10.0)
            except Exception:
                pass

        if draft.get("source_channel") == "whatsapp":
            redis_url = os.getenv("REDIS_URL", "").strip()
            if redis_url:
                try:
                    last_jid = redis.Redis.from_url(
                        redis_url, decode_responses=True, socket_connect_timeout=1
                    ).get("bd_agent:whatsapp:last_jid")
                    if last_jid and not targets:
                        httpx.post(
                            f"{wa_url}/send",
                            json={"jid": last_jid, "message": message[:4000]},
                            timeout=10.0,
                        )
                except Exception:
                    pass
    except Exception as exc:
        logger.debug("WhatsApp notification skipped: %s", exc)


async def _find_cached_or_first(
    page: Any,
    redis_client: redis.Redis,
    cache_key: str,
    candidates: list[str],
    timeout_ms: int = 12000,
) -> tuple[Any, str]:
    """Try cached working selector first; fall back to candidates and cache fastest match."""
    ordered = list(candidates)
    try:
        cached = redis_client.get(cache_key)
        if cached and cached in ordered:
            ordered.remove(cached)
            ordered.insert(0, cached)
    except Exception:
        pass

    deadline = time.monotonic() + (timeout_ms / 1000.0)
    while True:
        for sel in ordered:
            try:
                loc = page.locator(sel).locator("visible=true").first
                if await loc.count() > 0:
                    await loc.wait_for(state="visible", timeout=1500)
                    try:
                        redis_client.set(cache_key, sel, ex=86400 * 7)
                    except Exception:
                        pass
                    return loc, sel
            except Exception:
                continue
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(0.35)

    # Final explicit wait on primary selector for a clear error log if nothing matched
    loc = page.locator(ordered[0]).locator("visible=true").first
    await loc.wait_for(state="visible", timeout=min(timeout_ms, 3000))
    return loc, ordered[0]


async def _type_human_multiline(page: Any, editor: Any, full_text: str) -> None:
    """Click editor and type paragraphs at realistic human speed without instant paste."""
    await editor.click()
    await asyncio.sleep(random.uniform(0.5, 1.1))
    paragraphs = full_text.replace("\r\n", "\n").split("\n")
    for idx, line in enumerate(paragraphs):
        if line:
            delay_ms = random.randint(22, 42)
            await page.keyboard.type(line, delay=delay_ms)
        if idx < len(paragraphs) - 1:
            await page.keyboard.press("Enter")
            await asyncio.sleep(random.uniform(0.18, 0.55) if line else random.uniform(0.35, 0.85))


async def _publish_text_via_browser(
    identity_name: str,
    draft_id: int,
    approved_text: str,
    redis_client: redis.Redis,
) -> str:
    """Open feed, scroll like a human, open composer, type approved text, and click Post."""
    MEDIA_DIR.mkdir(parents=True, exist_ok=True)

    async with StealthBrowser() as sb:
        await sb.launch_session(session_name=identity_name)
        page = sb.browser.page

        await sb.navigate_to("https://www.linkedin.com/feed/")
        await asyncio.sleep(random.uniform(2.8, 4.8))

        logged_out = await page.query_selector(
            "a[data-tracking-control-name='public_post_nav-header-signin'], form.login__form"
        )
        if logged_out is not None or "/login" in (page.url or "").lower():
            raise RuntimeError(
                "LinkedIn session is signed out. Reconnect in Setup -> Your LinkedIn Account."
            )

        # Warm feed scroll before opening post composer
        try:
            await page.mouse.wheel(0, random.randint(240, 480))
            await asyncio.sleep(random.uniform(1.8, 3.2))
            await page.mouse.wheel(0, -random.randint(180, 360))
            await asyncio.sleep(random.uniform(1.0, 2.0))
        except Exception:
            pass

        start_btn, _ = await _find_cached_or_first(
            page, redis_client, "bd_agent:selector:start_post", _START_POST_SELECTORS, timeout_ms=15000
        )
        await start_btn.click()
        await asyncio.sleep(random.uniform(1.4, 2.5))

        editor, _ = await _find_cached_or_first(
            page, redis_client, "bd_agent:selector:post_editor", _EDITOR_SELECTORS, timeout_ms=15000
        )
        await _type_human_multiline(page, editor, approved_text)

        # Natural proofreading pause before clicking Post
        await asyncio.sleep(random.uniform(2.5, 4.5))

        try:
            submit_btn, _ = await _find_cached_or_first(
                page, redis_client, "bd_agent:selector:post_submit", _SUBMIT_POST_SELECTORS, timeout_ms=10000
            )
        except Exception:
            submit_btn = (
                page.locator("button:not([disabled]):not([aria-disabled='true'])")
                .filter(has_text=re.compile(r"^\s*Post\s*$"))
                .locator("visible=true")
                .first
            )
            await submit_btn.wait_for(state="visible", timeout=10000)
        await submit_btn.click()
        await asyncio.sleep(4.5)

        cur_url = (page.url or "").lower()
        if any(tok in cur_url for tok in ("checkpoint", "challenge", "captcha")):
            raise BlockDetected(
                block_type="challenge_redirect",
                platform="linkedin",
                details={"url": cur_url, "draft_id": draft_id},
            )

        proof_path = MEDIA_DIR / f"published_{draft_id}.png"
        try:
            await page.screenshot(path=str(proof_path))
        except Exception:
            pass

        return f"https://www.linkedin.com/feed/ (draft #{draft_id})"


def _assert_not_restricted(identity_name: str) -> None:
    with get_sync_session() as session:
        row = session.execute(
            text(
                "SELECT restricted_at FROM account_health "
                "WHERE identity_name = :identity_name AND restricted_at IS NOT NULL "
                "ORDER BY date DESC LIMIT 1"
            ),
            {"identity_name": identity_name},
        ).mappings().first()
        if row and row.get("restricted_at") is not None:
            raise CircuitBreakerOpen(
                f"Circuit breaker open for '{identity_name}' since {row['restricted_at']}."
            )


@celery_app.task(
    name="app.tasks.publisher.publish_linkedin_post",
    autoretry_for=(),
)
def publish_linkedin_post(draft_id: int) -> dict[str, Any]:
    """Publish an explicitly human-approved LinkedIn text post via StealthBrowser."""
    identity_name = get_active_identity_name()

    with get_sync_session() as session:
        draft = session.execute(
            text("SELECT * FROM post_drafts WHERE id = :id"),
            {"id": draft_id},
        ).mappings().first()
        if draft is None:
            return {"status": "not_found", "draft_id": draft_id}
        draft = dict(draft)

    if draft.get("status") not in {"approved", "failed"} or not draft.get("approved_at"):
        msg = "Blocked: post must be explicitly approved by a human before publishing."
        write_audit_log_sync("WARNING", "publisher", msg, {"draft_id": draft_id})
        return {"status": "blocked_unapproved", "draft_id": draft_id, "detail": msg}

    approved_text = str(draft.get("approved_text") or "").strip()
    if not approved_text:
        return {"status": "blocked_empty", "draft_id": draft_id}

    if not is_feature_enabled("ENABLE_LINKEDIN_POSTING", default=False):
        msg = "Safe Mode: ENABLE_LINKEDIN_POSTING=false — approved post parked safely without uploading."
        with get_sync_session() as session:
            session.execute(
                text(
                    "UPDATE post_drafts SET error = :err, updated_at = NOW() WHERE id = :id"
                ),
                {"id": draft_id, "err": msg},
            )
        write_audit_log_sync("INFO", "publisher", msg, {"draft_id": draft_id})
        return {"status": "safe_mode", "draft_id": draft_id, "detail": msg}

    try:
        _assert_not_restricted(identity_name)
        redis_client = _get_redis_client()
    except CircuitBreakerOpen as guard_exc:
        err = str(guard_exc)
        with get_sync_session() as session:
            session.execute(
                text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id"),
                {"id": draft_id, "err": err},
            )
        write_audit_log_sync("WARNING", "publisher", f"Post #{draft_id} blocked by safety guard: {err}")
        _notify_sync(draft, f"⚠️ LinkedIn Post #{draft_id} was paused by safety guard:\n{err}")
        return {"status": "blocked_guard", "draft_id": draft_id, "detail": err}

    with get_sync_session() as session:
        session.execute(
            text("UPDATE post_drafts SET status = 'publishing', error = NULL, updated_at = NOW() WHERE id = :id"),
            {"id": draft_id},
        )

    try:
        published_url = asyncio.run(
            _publish_text_via_browser(identity_name, draft_id, approved_text, redis_client)
        )
        _increment_account_health(identity_name, "posts_sent")
        with get_sync_session() as session:
            session.execute(
                text(
                    "UPDATE post_drafts SET status = 'published', published_at = NOW(), "
                    "published_url = :url, error = NULL, updated_at = NOW() WHERE id = :id"
                ),
                {"id": draft_id, "url": published_url},
            )
        try:
            memory.add_gold(get_memory_root(), approved_text, source="published", post_id=f"post-{draft_id}")
        except Exception:
            pass
        write_audit_log_sync("INFO", "publisher", f"Published LinkedIn post #{draft_id}", {"draft_id": draft_id})
        _notify_sync(draft, f"✅ LinkedIn Post #{draft_id} is LIVE on LinkedIn!\n\n{approved_text[:300]}")
        return {"status": "published", "draft_id": draft_id, "published_url": published_url}

    except BlockDetected as blk:
        _mark_identity_restricted(identity_name, f"BlockDetected during post #{draft_id}: {blk}")
        with get_sync_session() as session:
            session.execute(
                text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id"),
                {"id": draft_id, "err": str(blk)},
            )
        _notify_sync(draft, f"🚨 LinkedIn challenge/block detected during Post #{draft_id}. Automation paused.")
        return {"status": "blocked_detected", "draft_id": draft_id, "detail": str(blk)}

    except Exception as exc:
        err = str(exc)
        with get_sync_session() as session:
            session.execute(
                text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id"),
                {"id": draft_id, "err": err[:1000]},
            )
        write_audit_log_sync("ERROR", "publisher", f"Post #{draft_id} failed: {err}", {"draft_id": draft_id})
        _notify_sync(draft, f"❌ LinkedIn Post #{draft_id} failed:\n{err[:300]}")
        return {"status": "failed", "draft_id": draft_id, "detail": err}

