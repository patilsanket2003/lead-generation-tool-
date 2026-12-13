"""Actor task: executes LinkedIn comment, connect, and DM outreach via stealth browser."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Optional

import numpy as np
import redis
import yaml
from dotenv import load_dotenv
from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, is_feature_enabled, write_audit_log_sync
from app.services.llm_client import call_llm, load_prompt
from app.services.stealth_browser import BlockDetected, StealthBrowser, WarmupIncomplete, check_warmup
from app.services.telegram_client import send_html_alert, send_text_alert_sync

load_dotenv()

logger = logging.getLogger(__name__)

RATE_LIMITS_PATH = Path(__file__).resolve().parent.parent.parent / "config" / "rate_limits.yaml"


class CircuitBreakerOpen(RuntimeError):
    """Raised when an identity is marked restricted in account_health."""


class RateLimitExceeded(RuntimeError):
    """Raised when the daily Redis rate limit for an action is exceeded."""


def load_rate_limits(path: Path = RATE_LIMITS_PATH) -> dict[str, Any]:
    """Load daily caps and delay settings from config/rate_limits.yaml."""
    if not path.exists():
        return {"daily_caps": {"comment": 10, "connect": 10, "dm": 10}}
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def _seconds_until_local_midnight() -> int:
    now = datetime.now()
    tomorrow = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return max(1, int((tomorrow - now).total_seconds()))


def enforce_rate_limit(
    redis_client: Any,
    identity_name: str,
    action_type: str,
    rate_limits: Optional[dict[str, Any]] = None,
) -> int:
    """Increment the daily counter in Redis with TTL until local midnight; raise RateLimitExceeded if over cap."""
    config = rate_limits if rate_limits is not None else load_rate_limits()
    daily_caps = config.get("daily_caps", {})
    cap = int(daily_caps.get(action_type, 10))

    today_str = date.today().isoformat()
    key = f"rate_limit:{identity_name}:{action_type}:{today_str}"
    current_count = int(redis_client.incr(key))
    if current_count == 1:
        redis_client.expire(key, _seconds_until_local_midnight())

    if current_count > cap:
        raise RateLimitExceeded(
            f"Daily cap exceeded for identity='{identity_name}' action='{action_type}' ({current_count}/{cap})."
        )
    return current_count


def _get_redis_client() -> redis.Redis:
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        raise RuntimeError("MISSING_CREDENTIAL_REDIS_URL")
    return redis.Redis.from_url(redis_url, decode_responses=True)


def _human_between_actions_delay() -> float:
    """Return a delay in [60, 180] seconds drawn from numpy.random.normal clipped to range."""
    delay = float(np.clip(np.random.normal(loc=120.0, scale=25.0), 60.0, 180.0))
    return delay


def _resolve_post_url(post: dict[str, Any]) -> str:
    source_post_id = str(post.get("source_post_id") or "").strip()
    if source_post_id.startswith("http://") or source_post_id.startswith("https://"):
        return source_post_id
    if source_post_id.startswith("urn:li:"):
        return f"https://www.linkedin.com/feed/update/{source_post_id}/"
    return source_post_id


def _record_action(
    post_id: int,
    action_type: str,
    status: str,
    external_id: Optional[str] = None,
    error: Optional[str] = None,
) -> None:
    with get_sync_session() as session:
        session.execute(
            text(
                "INSERT INTO actions (post_id, action_type, status, external_id, error) "
                "VALUES (:post_id, :action_type, :status, :external_id, :error)"
            ),
            {
                "post_id": post_id,
                "action_type": action_type,
                "status": status,
                "external_id": external_id,
                "error": error,
            },
        )


def _increment_account_health(identity_name: str, column: str) -> None:
    if column not in {"comments_sent", "connects_sent", "dms_sent"}:
        raise ValueError(f"Invalid counter column: {column}")
    today = date.today()
    with get_sync_session() as session:
        session.execute(
            text(
                f"INSERT INTO account_health (identity_name, date, {column}, warmup_day) "
                f"VALUES (:identity_name, :today, 1, 1) "
                f"ON CONFLICT (identity_name, date) DO UPDATE SET "
                f"{column} = account_health.{column} + 1"
            ),
            {"identity_name": identity_name, "today": today},
        )


def _mark_identity_restricted(identity_name: str, reason: str) -> None:
    today = date.today()
    with get_sync_session() as session:
        session.execute(
            text(
                "INSERT INTO account_health (identity_name, date, restricted_at, warmup_day) "
                "VALUES (:identity_name, :today, NOW(), 1) "
                "ON CONFLICT (identity_name, date) DO UPDATE SET restricted_at = NOW()"
            ),
            {"identity_name": identity_name, "today": today},
        )
    write_audit_log_sync(
        level="CRITICAL",
        service="actor",
        message=f"Circuit breaker tripped for identity='{identity_name}': {reason}",
        meta={"identity_name": identity_name},
    )
    try:
        send_text_alert_sync(
            f"CRITICAL: Circuit breaker tripped for LinkedIn identity '{identity_name}'. "
            f"All outbound actions halted. Reason: {reason}"
        )
    except Exception as exc:
        logger.error("Failed to send Telegram circuit-breaker alert: %s", exc)


async def _run_browser_outreach(
    identity_name: str,
    post_url: str,
    author_url: Optional[str],
    comment_text: str,
    dm_text: str,
    post_id: int,
    redis_client: Any,
    rate_limits: dict[str, Any],
    enable_connect: bool = False,
) -> dict[str, str]:
    results = {
        "comment": "failed",
        "connect": "skipped" if enable_connect else "disabled",
        "dm": "skipped",
    }

    async with StealthBrowser() as sb:
        await sb.launch_session(session_name=identity_name)
        page = sb.browser.page

        # 1. Comment on the post
        await sb.navigate_to(post_url)
        logged_out_cta = await page.query_selector("a[data-tracking-control-name='public_post_nav-header-signin'], a.nav__button-secondary[href*='login']")
        if logged_out_cta is not None:
            raise RuntimeError(
                "LinkedIn session is signed out. Open Setup -> Your LinkedIn Account -> Connect / Switch Account to sign in again."
            )
        comment_toggle = await page.query_selector(
            "button[aria-label*='Comment' i], button.comment-button, button:text-is('Comment')"
        )
        if comment_toggle is not None:
            await comment_toggle.click()
            await asyncio.sleep(1.2)

        comment_box_selector = (
            "div[role='textbox'][aria-label*='comment' i], "
            "div.comments-comment-box__form div[contenteditable='true'], "
            "form.comments-comment-box__form div[contenteditable='true']"
        )
        box_loc = page.locator(comment_box_selector).locator("visible=true").first
        await box_loc.wait_for(state="visible", timeout=15000)
        await box_loc.click()
        await box_loc.press_sequentially(comment_text, delay=25)
        await asyncio.sleep(1.0)

        submit_loc = page.locator(
            "xpath=//div[@role='textbox' and contains(translate(@aria-label,'COMMENT','comment'),'comment')]"
            "/ancestor::div[.//button[@aria-label='Show Emoji Picker']][1]//button[normalize-space()='Comment']"
        ).locator("visible=true").first
        if await submit_loc.count() == 0:
            submit_loc = page.locator(
                "button.comments-comment-box__submit-button--cr, "
                "button.comments-comment-box__submit-button, "
                "form.comments-comment-box__form button[type='submit'], "
                "form.comments-comment-box__form button:text-is('Comment'), "
                "button[type='submit']:has-text('Post')"
            ).locator("visible=true").first

        await submit_loc.wait_for(state="visible", timeout=15000)
        await submit_loc.click()
        await asyncio.sleep(2.0)
        _record_action(post_id, "comment", "sent")
        _increment_account_health(identity_name, "comments_sent")
        results["comment"] = "sent"

        if not author_url:
            if not enable_connect:
                _record_action(post_id, "connect", "skipped", error="Connection requests disabled")
            return results

        # Randomized delay (60-180s) via clipped normal distribution
        await asyncio.sleep(_human_between_actions_delay())

        # 2. Check existing connection and optionally send connection request
        if enable_connect:
            enforce_rate_limit(redis_client, identity_name, "connect", rate_limits)
        await sb.navigate_to(author_url)
        await asyncio.sleep(2.0)

        top_card = page.locator("main section:first-of-type").first
        connect_loc = top_card.locator(
            "button[aria-label*='Invite' i], button:text-is('Connect')"
        ).locator("visible=true").first
        pending_loc = top_card.locator(
            "button[aria-label*='Pending' i], button:text-is('Pending')"
        ).locator("visible=true").first
        already_connected = False

        if await connect_loc.count() == 0 and await pending_loc.count() == 0:
            more_btn = top_card.locator(
                "button:text-is('More'), button[aria-label*='More actions' i]"
            ).locator("visible=true").first
            if await more_btn.count() > 0:
                await more_btn.click()
                await asyncio.sleep(0.8)
                remove_conn = page.locator(
                    "[role='menuitem']:has-text('Remove connection'), div:text-is('Remove connection')"
                ).locator("visible=true").first
                if await remove_conn.count() > 0:
                    already_connected = True
                elif enable_connect:
                    menu_connect = page.locator(
                        "[role='menuitem']:has-text('Connect')"
                    ).locator("visible=true").first
                    if await menu_connect.count() > 0:
                        connect_loc = menu_connect

        if not enable_connect:
            _record_action(post_id, "connect", "skipped", error="Connection requests disabled")
            results["connect"] = "disabled"
        elif await connect_loc.count() > 0 and not already_connected:
            try:
                await connect_loc.click()
                await asyncio.sleep(1.2)
                send_without_note = page.locator(
                    "div[role='dialog'] button[aria-label*='Send without a note' i], "
                    "div[role='dialog'] button[aria-label*='Send now' i], "
                    "div[role='dialog'] button:text-is('Send without a note'), "
                    "div[role='dialog'] button:text-is('Send')"
                ).locator("visible=true").first
                if await send_without_note.count() > 0:
                    await send_without_note.click()
                    await asyncio.sleep(1.5)
                else:
                    await asyncio.sleep(1.0)

                confirmed_pending = await top_card.locator(
                    "button[aria-label*='Pending' i], button:text-is('Pending')"
                ).locator("visible=true").count() > 0
                dialog_open = await page.locator("div[role='dialog']").locator("visible=true").count() > 0

                if confirmed_pending and not dialog_open:
                    _record_action(post_id, "connect", "sent")
                    _increment_account_health(identity_name, "connects_sent")
                    results["connect"] = "sent"
                else:
                    dismiss_btn = page.locator(
                        "div[role='dialog'] button[aria-label*='Dismiss' i], div[role='dialog'] button[aria-label*='Close' i]"
                    ).locator("visible=true").first
                    if await dismiss_btn.count() > 0:
                        await dismiss_btn.click()
                    _record_action(
                        post_id,
                        "connect",
                        "failed",
                        error="Connection request could not be verified (Pending state not confirmed)",
                    )
                    results["connect"] = "failed"
            except Exception as exc:
                _record_action(post_id, "connect", "failed", error=str(exc))
                results["connect"] = "failed"
        else:
            _record_action(post_id, "connect", "skipped", error="Already connected or Connect unavailable")
            results["connect"] = "skipped"

        # Wait another 60-180s only when checking DM after an attempted connect or when already connected
        if enable_connect or already_connected:
            await asyncio.sleep(_human_between_actions_delay())

        # 3. Send DM only if connection is already accepted
        if already_connected:
            enforce_rate_limit(redis_client, identity_name, "dm", rate_limits)
            try:
                msg_loc = top_card.locator(
                    "button[aria-label*='Message' i], a:text-is('Message'), button:text-is('Message')"
                ).locator("visible=true").first
                await msg_loc.click()
                await asyncio.sleep(1.0)
                dm_input = "div.msg-form__contenteditable[contenteditable='true'], div[role='textbox'][aria-label*='Write a message' i]"
                await sb.type_text(dm_input, dm_text[:400])
                await sb.click_element("button.msg-form__send-button, button:text-is('Send')")
                _record_action(post_id, "dm", "sent")
                _increment_account_health(identity_name, "dms_sent")
                results["dm"] = "sent"
            except Exception as exc:
                _record_action(post_id, "dm", "failed", error=str(exc))
                results["dm"] = "failed"
        else:
            dm_reason = "Connection not accepted yet" if enable_connect else "Not connected (connection requests disabled)"
            _record_action(post_id, "dm", "skipped", error=dm_reason)
            results["dm"] = "skipped"

    return results


@celery_app.task(name="app.tasks.actor.execute_outreach")
def execute_outreach(
    post_id: int,
    comment_override: Optional[str] = None,
    dm_override: Optional[str] = None,
) -> dict[str, Any]:
    """Execute LinkedIn comment, connection request, and optional DM for an analysed post."""
    if not is_feature_enabled("ENABLE_LINKEDIN_ACTIONS", default=False):
        write_audit_log_sync(
            "INFO",
            "actor",
            "LinkedIn automated actions disabled (ENABLE_LINKEDIN_ACTIONS!=true).",
            {"post_id": post_id},
        )
        return {"post_id": post_id, "status": "disabled"}

    identity_name = os.getenv("STEALTH_IDENTITY_NAME", "default").strip() or "default"

    with get_sync_session() as session:
        restricted = session.execute(
            text(
                "SELECT restricted_at FROM account_health "
                "WHERE identity_name = :identity_name AND restricted_at IS NOT NULL "
                "ORDER BY restricted_at DESC LIMIT 1"
            ),
            {"identity_name": identity_name},
        ).first()
    if restricted is not None:
        raise CircuitBreakerOpen(
            f"Identity '{identity_name}' has restricted_at={restricted[0]}; outreach halted."
        )

    rate_limits = load_rate_limits()
    redis_client = _get_redis_client()
    try:
        enforce_rate_limit(redis_client, identity_name, "comment", rate_limits)
    except RateLimitExceeded as exc:
        write_audit_log_sync("WARNING", "actor", str(exc), {"post_id": post_id})
        raise

    try:
        check_warmup(identity_name, "comment")
    except WarmupIncomplete as exc:
        write_audit_log_sync("WARNING", "actor", str(exc), {"post_id": post_id})
        try:
            send_text_alert_sync(f"Warm-up limit reached for post #{post_id}: {exc}")
        except Exception:
            pass
        return {"post_id": post_id, "status": "warmup_incomplete", "detail": str(exc)}

    with get_sync_session() as session:
        row = session.execute(
            text(
                "SELECT p.id, p.source_post_id, p.author_name, p.post_text, p.author_url, "
                "a.llm_raw, c.client_name, c.anonymised "
                "FROM posts p "
                "LEFT JOIN analyses a ON a.post_id = p.id "
                "LEFT JOIN clients_experience c ON c.id = a.matched_client_id "
                "WHERE p.id = :post_id "
                "ORDER BY a.id DESC LIMIT 1"
            ),
            {"post_id": post_id},
        ).mappings().first()

    if row is None:
        return {"post_id": post_id, "status": "not_found"}

    client_name = "a similar client"
    if row.get("client_name") and not row.get("anonymised"):
        client_name = str(row["client_name"])

    llm_raw = row.get("llm_raw") or {}
    match_json = json.dumps(llm_raw.get("match") or {})

    raw_comment = comment_override if comment_override is not None else llm_raw.get("drafted_comment")
    comment_text = (raw_comment or "").strip()
    if not comment_text:
        comment_prompt = load_prompt(
            "draft_comment.md",
            client_name=client_name,
            post_text=row["post_text"],
            match_json=match_json,
        )
        comment_text = asyncio.run(call_llm(comment_prompt, temperature=0.4, max_tokens=220))

    raw_dm = dm_override if dm_override is not None else llm_raw.get("drafted_dm")
    dm_text = (raw_dm or "").strip()[:400]
    if not dm_text and raw_dm is None:
        dm_prompt = load_prompt(
            "draft_dm.md",
            post_text=row["post_text"],
            match_json=match_json,
            comment_text=comment_text,
        )
        dm_text = asyncio.run(call_llm(dm_prompt, temperature=0.4, max_tokens=180))[:400]

    post_url = _resolve_post_url(dict(row))
    enable_connect = is_feature_enabled("ENABLE_LINKEDIN_CONNECT", default=False)

    try:
        results = asyncio.run(
            _run_browser_outreach(
                identity_name=identity_name,
                post_url=post_url,
                author_url=row.get("author_url"),
                comment_text=comment_text,
                dm_text=dm_text,
                post_id=post_id,
                redis_client=redis_client,
                rate_limits=rate_limits,
                enable_connect=enable_connect,
            )
        )
    except BlockDetected as exc:
        _record_action(post_id, "comment", "failed", error=str(exc))
        _mark_identity_restricted(identity_name, str(exc))
        raise CircuitBreakerOpen(str(exc)) from exc
    except RateLimitExceeded:
        raise
    except Exception as exc:
        _record_action(post_id, "comment", "failed", error=str(exc))
        write_audit_log_sync(
            "ERROR",
            "actor",
            f"Outreach failed for post_id={post_id}: {exc}",
            {"post_id": post_id},
        )
        raise

    with get_sync_session() as session:
        session.execute(
            text("UPDATE posts SET status = 'actioned' WHERE id = :post_id"),
            {"post_id": post_id},
        )

    try:
        author_label = html.escape(str(row.get("author_name") or "LinkedIn User"))
        link_html = f'\n<a href="{html.escape(post_url, quote=True)}">View Post</a>' if post_url.startswith("http") else ""
        asyncio.run(
            send_html_alert(
                f"<b>LinkedIn Outreach Complete (#{post_id})</b>\n"
                f"<b>Author:</b> {author_label}\n"
                f"<b>Comment:</b> {html.escape(results['comment'])}\n"
                f"<b>Connect:</b> {html.escape(results['connect'])}\n"
                f"<b>DM:</b> {html.escape(results['dm'])}"
                f"{link_html}"
            )
        )
    except Exception as tg_exc:
        logger.warning("Failed to send Telegram outreach summary for post_id=%s: %s", post_id, tg_exc)

    return {"post_id": post_id, "status": "actioned", "actions": results}


@celery_app.task(name="app.tasks.actor.poll_account_health")
def poll_account_health() -> dict[str, Any]:
    """Periodic 6-hour check to verify LinkedIn session health and circuit breaker state."""
    if not is_feature_enabled("ENABLE_LINKEDIN_ACTIONS", default=False):
        return {"status": "disabled"}

    identity_name = os.getenv("STEALTH_IDENTITY_NAME", "default").strip() or "default"
    with get_sync_session() as session:
        row = session.execute(
            text(
                "SELECT restricted_at, warmup_day, comments_sent, connects_sent, dms_sent "
                "FROM account_health WHERE identity_name = :identity_name "
                "ORDER BY date DESC LIMIT 1"
            ),
            {"identity_name": identity_name},
        ).mappings().first()

    if row and row["restricted_at"] is not None:
        write_audit_log_sync(
            "WARNING",
            "account_health",
            f"Identity '{identity_name}' remains restricted since {row['restricted_at']}.",
        )
        return {"identity": identity_name, "healthy": False, "restricted_at": str(row["restricted_at"])}

    async def _probe_linkedin() -> bool:
        async with StealthBrowser() as sb:
            await sb.launch_session(session_name=identity_name)
            return await sb.navigate_to("https://www.linkedin.com/feed/")

    try:
        ok = asyncio.run(_probe_linkedin())
    except BlockDetected as exc:
        _mark_identity_restricted(identity_name, str(exc))
        return {"identity": identity_name, "healthy": False, "error": str(exc)}
    except Exception as exc:
        write_audit_log_sync(
            "WARNING",
            "account_health",
            f"Health poll failed for '{identity_name}': {exc}",
        )
        return {"identity": identity_name, "healthy": False, "error": str(exc)}

    write_audit_log_sync(
        "INFO",
        "account_health",
        f"Health poll ok={ok} for '{identity_name}'.",
        {"warmup_day": row["warmup_day"] if row else 1},
    )
    return {"identity": identity_name, "healthy": bool(ok)}

