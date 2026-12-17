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

_MEDIA_BUTTON_SELECTORS = [
    "button[aria-label='Media']",
    "button[aria-label*='Add media' i]",
    "button[aria-label*='Add a photo' i]",
    "button[aria-label*='media' i]",
    "div[role='dialog'] button[aria-label*='media' i]",
]

_MEDIA_DONE_SELECTORS = [
    "button:not([disabled]):not([aria-disabled='true']):has-text('Next')",
    "button:not([disabled]):not([aria-disabled='true']):has-text('Done')",
    "button[aria-label='Next']:not([disabled])",
    "button[aria-label='Done']:not([disabled])",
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

        sent_any = False
        if draft.get("source_channel") == "whatsapp":
            redis_url = os.getenv("REDIS_URL", "").strip()
            if redis_url:
                try:
                    last_jid = redis.Redis.from_url(
                        redis_url, decode_responses=True, socket_connect_timeout=1
                    ).get("bd_agent:whatsapp:last_jid")
                    if last_jid:
                        resp = httpx.post(
                            f"{wa_url}/send",
                            json={"jid": last_jid, "message": message[:4000]},
                            timeout=10.0,
                        )
                        if resp.status_code < 400:
                            sent_any = True
                except Exception:
                    pass

        for phone in targets:
            try:
                resp = httpx.post(f"{wa_url}/send", json={"phone": phone, "message": message[:4000]}, timeout=10.0)
                if resp.status_code < 400:
                    sent_any = True
            except Exception:
                pass

        if not sent_any:
            logger.debug("No WhatsApp target accepted notification.")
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


async def _attach_media_to_composer(page: Any, image_path: str) -> None:
    """Upload the approved poster image inside LinkedIn's post composer."""
    file_input = page.locator("div[role='dialog'] input[type='file'], input[type='file'][accept*='image']").first
    attached = False

    if await file_input.count() > 0:
        await file_input.set_input_files(image_path)
        attached = True
    else:
        for sel in _MEDIA_BUTTON_SELECTORS:
            btn = page.locator(sel).locator("visible=true").first
            if await btn.count() > 0:
                try:
                    async with page.expect_file_chooser(timeout=6000) as fc_info:
                        await btn.click()
                    fc = await fc_info.value
                    await fc.set_files(image_path)
                    attached = True
                    break
                except Exception:
                    await asyncio.sleep(1.0)
                    file_input = page.locator("input[type='file'][accept*='image'], input[type='file']").first
                    if await file_input.count() > 0:
                        await file_input.set_input_files(image_path)
                        attached = True
                        break

    if not attached:
        raise RuntimeError("Could not locate LinkedIn composer media upload input.")

    # Wait for LinkedIn media preview modal Next / Done button to finish uploading & become enabled
    deadline = time.monotonic() + 15.0
    clicked_done = False
    while time.monotonic() < deadline and not clicked_done:
        for sel in _MEDIA_DONE_SELECTORS:
            try:
                done_btn = page.locator(sel).locator("visible=true").first
                if await done_btn.count() > 0:
                    await done_btn.click()
                    await asyncio.sleep(random.uniform(1.4, 2.4))
                    clicked_done = True
                    break
            except Exception:
                continue
        if not clicked_done:
            await asyncio.sleep(0.6)


async def _publish_text_via_browser(
    identity_name: str,
    draft_id: int,
    approved_text: str,
    redis_client: redis.Redis,
    image_path: Optional[str] = None,
) -> str:
    """Open feed, scroll like a human, open composer, attach optional poster, type approved text, and click Post."""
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

        if image_path:
            await _attach_media_to_composer(page, image_path)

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

        # Wait for LinkedIn to finish uploading the image & close the /sharing/compose modal (up to 45s)
        submit_deadline = time.monotonic() + 45.0
        submitted_ok = False
        while time.monotonic() < submit_deadline:
            await asyncio.sleep(1.2)
            cur_url = (page.url or "").lower()
            if any(tok in cur_url for tok in ("checkpoint", "challenge", "captcha")):
                raise BlockDetected(
                    block_type="challenge_redirect",
                    platform="linkedin",
                    details={"url": cur_url, "draft_id": draft_id},
                )

            # Check if LinkedIn rendered an inline rejection / error alert inside the composer
            err_loc = page.locator(
                "[role='alert'], .artdeco-toast-item--error, .share-creation-state__error"
            ).locator("visible=true").first
            if await err_loc.count() > 0:
                err_txt = (await err_loc.inner_text()).strip()
                if err_txt and any(
                    tok in err_txt.lower()
                    for tok in ("error", "failed", "wrong", "couldn't", "could not", "limit", "try again")
                ):
                    raise RuntimeError(f"LinkedIn rejected the post: {err_txt[:400]}")

            editor_open = await page.locator(
                "div.ProseMirror[contenteditable='true'], div[role='textbox'][contenteditable='true']"
            ).locator("visible=true").count()
            if "/sharing/compose" not in cur_url and editor_open == 0:
                submitted_ok = True
                break

        if not submitted_ok:
            fail_path = MEDIA_DIR / f"failed_{draft_id}.png"
            try:
                await page.screenshot(path=str(fail_path))
            except Exception:
                pass
            raise RuntimeError(
                "LinkedIn composer stayed open after clicking Post for 45s (media upload timed out before completing)."
            )

        await asyncio.sleep(2.5)

        # Check feed toast for an error or the direct "View post" permalink
        post_link = f"https://www.linkedin.com/feed/ (draft #{draft_id})"
        try:
            view_link = page.locator("a[href*='/feed/update/']").first
            if await view_link.count() > 0:
                href = await view_link.get_attribute("href")
                if href:
                    post_link = href if href.startswith("http") else f"https://www.linkedin.com{href}"
        except Exception:
            pass

        proof_path = MEDIA_DIR / f"published_{draft_id}.png"
        try:
            await page.screenshot(path=str(proof_path))
        except Exception:
            pass

        return post_link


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


def _update_publication_row(
    publication_id: Optional[int],
    draft_id: int,
    identity_name: str,
    *,
    status: str,
    published_url: Optional[str] = None,
    used_text_fallback: Optional[bool] = None,
    error: Optional[str] = None,
) -> None:
    """Keep post_publications and linked jd_emails synchronized with publish outcomes."""
    with get_sync_session() as session:
        if publication_id is not None:
            session.execute(
                text(
                    "UPDATE post_publications SET "
                    "status = :st, "
                    "published_url = COALESCE(:url, published_url), "
                    "used_text_fallback = COALESCE(:fb, used_text_fallback), "
                    "error = :err, "
                    "published_at = CASE WHEN :st = 'published' THEN COALESCE(published_at, NOW()) ELSE published_at END, "
                    "updated_at = NOW() "
                    "WHERE id = :pid"
                ),
                {
                    "pid": publication_id,
                    "st": status,
                    "url": published_url,
                    "fb": used_text_fallback,
                    "err": error[:1000] if error else None,
                },
            )
        else:
            existing = session.execute(
                text(
                    "SELECT id FROM post_publications WHERE draft_id = :did AND target_identity = :ident"
                ),
                {"did": draft_id, "ident": identity_name},
            ).mappings().first()
            if existing:
                session.execute(
                    text(
                        "UPDATE post_publications SET "
                        "status = :st, "
                        "published_url = COALESCE(:url, published_url), "
                        "used_text_fallback = COALESCE(:fb, used_text_fallback), "
                        "error = :err, "
                        "published_at = CASE WHEN :st = 'published' THEN COALESCE(published_at, NOW()) ELSE published_at END, "
                        "updated_at = NOW() "
                        "WHERE id = :pid"
                    ),
                    {
                        "pid": int(existing["id"]),
                        "st": status,
                        "url": published_url,
                        "fb": used_text_fallback,
                        "err": error[:1000] if error else None,
                    },
                )
            else:
                session.execute(
                    text(
                        "INSERT INTO post_publications "
                        "(draft_id, target_identity, status, published_url, used_text_fallback, error, published_at) "
                        "VALUES (:did, :ident, :st, :url, COALESCE(:fb, FALSE), :err, "
                        "CASE WHEN :st = 'published' THEN NOW() ELSE NULL END)"
                    ),
                    {
                        "did": draft_id,
                        "ident": identity_name,
                        "st": status,
                        "url": published_url,
                        "fb": used_text_fallback,
                        "err": error[:1000] if error else None,
                    },
                )

        if status == "published":
            is_fb = bool(used_text_fallback)
            session.execute(
                text(
                    "UPDATE jd_emails SET pipeline_status = :pstat, error = NULL, processed_at = NOW() "
                    "WHERE draft_id = :did AND pipeline_status != 'posted'"
                ),
                {"did": draft_id, "pstat": "posted_text_fallback" if is_fb else "posted"},
            )
        elif status == "failed":
            session.execute(
                text(
                    "UPDATE jd_emails SET pipeline_status = 'failed', error = :err, processed_at = NOW() "
                    "WHERE draft_id = :did AND pipeline_status NOT IN ('posted', 'posted_text_fallback')"
                ),
                {"did": draft_id, "err": (error or "Publish failed")[:500]},
            )


@celery_app.task(
    name="app.tasks.publisher.publish_linkedin_post",
    autoretry_for=(),
)
def publish_linkedin_post(
    draft_id: int,
    target_identity: Optional[str] = None,
    publication_id: Optional[int] = None,
) -> dict[str, Any]:
    """Publish an approved canonical LinkedIn post to a specific identity with text-only fallback."""
    identity_name = (target_identity or "").strip() or get_active_identity_name()

    with get_sync_session() as session:
        draft = session.execute(
            text("SELECT * FROM post_drafts WHERE id = :id"),
            {"id": draft_id},
        ).mappings().first()
        if draft is None:
            return {"status": "not_found", "draft_id": draft_id}
        draft = dict(draft)

    if draft.get("status") not in {"approved", "publishing", "published", "failed"} or not draft.get("approved_at"):
        msg = "Blocked: post must be explicitly approved before publishing."
        write_audit_log_sync("WARNING", "publisher", msg, {"draft_id": draft_id, "identity": identity_name})
        return {"status": "blocked_unapproved", "draft_id": draft_id, "detail": msg}

    approved_text = str(draft.get("approved_text") or "").strip()
    if not approved_text:
        return {"status": "blocked_empty", "draft_id": draft_id}

    allow_fallback = bool(draft.get("allow_text_fallback", True))
    used_text_fallback = str(draft.get("image_status") or "") == "fallback_text"
    image_path: Optional[str] = None
    if draft.get("with_image"):
        candidate_path = str(draft.get("image_path") or "").strip()
        if not candidate_path or not Path(candidate_path).exists():
            if allow_fallback:
                used_text_fallback = True
                logger.warning("Draft #%s missing poster image; falling back to text-only upload.", draft_id)
            else:
                msg = "Blocked: draft requires an approved poster image, but image_path is missing."
                with get_sync_session() as session:
                    session.execute(
                        text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id"),
                        {"id": draft_id, "err": msg},
                    )
                _update_publication_row(publication_id, draft_id, identity_name, status="failed", error=msg)
                write_audit_log_sync("ERROR", "publisher", msg, {"draft_id": draft_id})
                _notify_sync(draft, f"❌ LinkedIn Post #{draft_id} was NOT uploaded:\nReason: {msg}")
                return {"status": "blocked_missing_image", "draft_id": draft_id, "detail": msg}
        elif Path(candidate_path).stat().st_size > 5 * 1024 * 1024:
            if allow_fallback:
                used_text_fallback = True
                logger.warning("Draft #%s poster image >5MB; falling back to text-only upload.", draft_id)
            else:
                msg = "Blocked: poster image exceeds LinkedIn 5MB upload limit."
                with get_sync_session() as session:
                    session.execute(
                        text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id"),
                        {"id": draft_id, "err": msg},
                    )
                _update_publication_row(publication_id, draft_id, identity_name, status="failed", error=msg)
                write_audit_log_sync("ERROR", "publisher", msg, {"draft_id": draft_id})
                _notify_sync(draft, f"❌ LinkedIn Post #{draft_id} was NOT uploaded:\nReason: {msg}")
                return {"status": "blocked_image_too_large", "draft_id": draft_id, "detail": msg}
        else:
            image_path = candidate_path

    if not is_feature_enabled("ENABLE_LINKEDIN_POSTING", default=False):
        msg = "Safe Mode: ENABLE_LINKEDIN_POSTING=false — approved post parked safely without uploading."
        with get_sync_session() as session:
            session.execute(
                text(
                    "UPDATE post_drafts SET error = :err, updated_at = NOW() WHERE id = :id AND status != 'published'"
                ),
                {"id": draft_id, "err": msg},
            )
        _update_publication_row(publication_id, draft_id, identity_name, status="queued", error=msg)
        write_audit_log_sync("INFO", "publisher", msg, {"draft_id": draft_id, "identity": identity_name})
        _notify_sync(draft, f"⏸️ LinkedIn Post #{draft_id} ({identity_name}) was NOT uploaded:\nReason: {msg}")
        return {"status": "safe_mode", "draft_id": draft_id, "identity": identity_name, "detail": msg}

    cookie_file = PROJECT_ROOT / ".sessions" / f"{identity_name}.cookies.json"
    if not cookie_file.exists():
        msg = f"LinkedIn account '{identity_name}' is not connected (missing session cookie)."
        _update_publication_row(publication_id, draft_id, identity_name, status="skipped_disconnected", error=msg)
        write_audit_log_sync("WARNING", "publisher", msg, {"draft_id": draft_id, "identity": identity_name})
        return {"status": "skipped_disconnected", "draft_id": draft_id, "identity": identity_name, "detail": msg}

    try:
        _assert_not_restricted(identity_name)
        redis_client = _get_redis_client()
    except CircuitBreakerOpen as guard_exc:
        err = str(guard_exc)
        with get_sync_session() as session:
            session.execute(
                text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id AND status != 'published'"),
                {"id": draft_id, "err": err},
            )
        _update_publication_row(publication_id, draft_id, identity_name, status="failed", error=err)
        write_audit_log_sync("WARNING", "publisher", f"Post #{draft_id} ({identity_name}) blocked by safety guard: {err}")
        _notify_sync(draft, f"⚠️ LinkedIn Post #{draft_id} ({identity_name}) was paused by safety guard:\n{err}")
        return {"status": "blocked_guard", "draft_id": draft_id, "detail": err}

    with get_sync_session() as session:
        session.execute(
            text("UPDATE post_drafts SET status = 'publishing', error = NULL, updated_at = NOW() WHERE id = :id AND status != 'published'"),
            {"id": draft_id},
        )
    _update_publication_row(publication_id, draft_id, identity_name, status="publishing")

    try:
        try:
            published_url = asyncio.run(
                _publish_text_via_browser(
                    identity_name,
                    draft_id,
                    approved_text,
                    redis_client,
                    image_path=image_path,
                )
            )
        except Exception as upload_exc:
            if image_path and allow_fallback and not isinstance(upload_exc, BlockDetected):
                logger.warning(
                    "Draft #%s (%s) media upload failed (%s); retrying cleanly text-only.",
                    draft_id,
                    identity_name,
                    upload_exc,
                )
                used_text_fallback = True
                image_path = None
                published_url = asyncio.run(
                    _publish_text_via_browser(
                        identity_name,
                        draft_id,
                        approved_text,
                        redis_client,
                        image_path=None,
                    )
                )
            else:
                raise

        _increment_account_health(identity_name, "posts_sent")
        _update_publication_row(
            publication_id,
            draft_id,
            identity_name,
            status="published",
            published_url=published_url,
            used_text_fallback=used_text_fallback,
            error=None,
        )
        with get_sync_session() as session:
            session.execute(
                text(
                    "UPDATE post_drafts SET status = 'published', published_at = COALESCE(published_at, NOW()), "
                    "published_url = :url, error = NULL, updated_at = NOW() WHERE id = :id"
                ),
                {"id": draft_id, "url": published_url},
            )
            if draft.get("image_job_id") and image_path:
                session.execute(
                    text("UPDATE image_generation_jobs SET status = 'PUBLISHED', updated_at = NOW() WHERE id = :jid"),
                    {"jid": int(draft["image_job_id"])},
                )
        try:
            memory.add_gold(get_memory_root(), approved_text, source="published", post_id=f"post-{draft_id}")
        except Exception:
            pass
        write_audit_log_sync(
            "INFO",
            "publisher",
            f"Published LinkedIn post #{draft_id} on {identity_name}",
            {"draft_id": draft_id, "identity": identity_name, "url": published_url, "text_fallback": used_text_fallback},
        )
        mode_lbl = "with branded poster" if image_path else ("text-only fallback" if used_text_fallback else "text-only")
        _notify_sync(
            draft,
            f"✅ LinkedIn Post #{draft_id} uploaded on {identity_name} ({mode_lbl})!\n"
            f"Link: {published_url}\n\n{approved_text[:280]}",
        )
        return {
            "status": "published",
            "draft_id": draft_id,
            "identity": identity_name,
            "published_url": published_url,
            "used_text_fallback": used_text_fallback,
        }

    except BlockDetected as blk:
        _mark_identity_restricted(identity_name, f"BlockDetected during post #{draft_id}: {blk}")
        with get_sync_session() as session:
            session.execute(
                text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id AND status != 'published'"),
                {"id": draft_id, "err": str(blk)},
            )
        _update_publication_row(publication_id, draft_id, identity_name, status="failed", error=str(blk))
        _notify_sync(
            draft,
            f"🚨 LinkedIn Post #{draft_id} ({identity_name}) was NOT uploaded.\nReason: LinkedIn security/challenge block ({blk}). Automation paused.",
        )
        return {"status": "blocked_detected", "draft_id": draft_id, "identity": identity_name, "detail": str(blk)}

    except Exception as exc:
        err = str(exc)
        with get_sync_session() as session:
            session.execute(
                text("UPDATE post_drafts SET status = 'failed', error = :err, updated_at = NOW() WHERE id = :id AND status != 'published'"),
                {"id": draft_id, "err": err[:1000]},
            )
        _update_publication_row(publication_id, draft_id, identity_name, status="failed", error=err)
        write_audit_log_sync("ERROR", "publisher", f"Post #{draft_id} ({identity_name}) failed: {err}", {"draft_id": draft_id, "identity": identity_name})
        _notify_sync(
            draft,
            f"❌ LinkedIn Post #{draft_id} ({identity_name}) was NOT uploaded.\nReason: {err[:800]}",
        )
        return {"status": "failed", "draft_id": draft_id, "identity": identity_name, "detail": err}

