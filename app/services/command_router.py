"""Shared remote command & human-approval router for Telegram and WhatsApp bots."""

from __future__ import annotations

import logging
import os
import re
from datetime import date
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

from sqlalchemy import text

from app.models import (
    get_active_identity_name,
    get_async_session,
    get_connected_linkedin_profile,
    is_feature_enabled,
    set_feature_flag,
    write_audit_log_async,
)
from app.services.image_providers import get_active_image_provider, is_image_provider_enabled
from app.services.post_studio import (
    approve_post_draft,
    get_post_draft,
    plan_and_humanize_post,
    regenerate_draft_image,
    update_post_draft,
)
from app.tasks.enrichment import find_b2b_leads
from app.tasks.publisher import publish_linkedin_post
from app.tasks.watcher import watch_for_posts

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
SESSIONS_COOKIE_DIR = PROJECT_ROOT / ".sessions"

# Callback signature: await respond(text, draft_id_for_actions_or_None)
BotResponder = Callable[[str, Optional[int]], Awaitable[None]]


def format_draft_preview(draft: dict[str, Any], include_text_actions: bool = False) -> str:
    """Format a Post Studio draft cleanly for chat channels."""
    qa = draft.get("judge_json") or {}
    blockers = qa.get("blockers") or []
    warnings = qa.get("warnings") or []
    posting_on = is_feature_enabled("ENABLE_LINKEDIN_POSTING", default=False)

    lines = [
        f"Post Draft #{draft['id']} ({draft.get('pillar', 'job_opening')}, {draft.get('chosen_formula', '')})",
        f"Status: {draft.get('status')} | Chars: {qa.get('char_count', len(draft.get('draft_text') or ''))}",
    ]
    if draft.get("with_image"):
        img_st = draft.get("image_status") or "none"
        arch = (draft.get("poster_spec_json") or {}).get("archetype") or ""
        arch_part = f" ({arch})" if arch else ""
        lines.append(f"Poster Image: {img_st}{arch_part}")
    if blockers:
        lines.append("Blockers: " + "; ".join(blockers))
    if warnings:
        lines.append("Notes: " + "; ".join(warnings))
    if not posting_on:
        lines.append("Safe Mode: ENABLE_LINKEDIN_POSTING is OFF (approving parks draft until /resume).")

    lines.append("")
    lines.append(draft.get("draft_text") or "")
    lines.append("")
    if include_text_actions:
        did = draft["id"]
        lines.append("Reply with:")
        lines.append(f"• /approve {did} — Approve & Publish on LinkedIn")
        if draft.get("with_image"):
            lines.append(f"• /regen-image {did} — Regenerate poster image")
        lines.append(f"• /regen {did} — Generate a fresh variation")
        lines.append(f"• /edit {did} <full text> — Edit text")
        lines.append(f"• /cancel {did} — Discard")
    else:
        lines.append(f"To tweak text manually: /edit {draft['id']} <your full text>")
    return "\n".join(lines)


async def build_status_message() -> str:
    """Return live LinkedIn session, feature gates, and daily action counts."""
    identity = get_active_identity_name()
    cookie_ok = (SESSIONS_COOKIE_DIR / f"{identity}.cookies.json").exists()
    profile = get_connected_linkedin_profile(identity)
    profile_line = ""
    if profile.get("name"):
        hl = f" ({profile['headline']})" if profile.get("headline") else ""
        profile_line = f"• LinkedIn Account: {profile['name']}{hl}\n"
    today = date.today()
    counts = {"posts_sent": 0, "comments_sent": 0, "connects_sent": 0, "dms_sent": 0}
    pending_posts = 0
    try:
        async with get_async_session() as session:
            row = (
                await session.execute(
                    text(
                        "SELECT posts_sent, comments_sent, connects_sent, dms_sent "
                        "FROM account_health WHERE identity_name = :id AND date = :today"
                    ),
                    {"id": identity, "today": today},
                )
            ).mappings().first()
            if row:
                counts = {k: int(row.get(k) or 0) for k in counts}
            pending_posts = int(
                (
                    await session.execute(
                        text("SELECT COUNT(*) FROM post_drafts WHERE status = 'awaiting_approval'")
                    )
                ).scalar_one()
            )
    except Exception:
        pass

    return (
        f"Zodiac LinkedIn Automation Status ({identity})\n"
        f"• LinkedIn Session: {'Connected' if cookie_ok else 'Missing cookies'}\n"
        f"{profile_line}"
        f"• Posting Gate: {'ON' if is_feature_enabled('ENABLE_LINKEDIN_POSTING', False) else 'OFF (Safe Mode)'}\n"
        f"• Post Images Gate: {'ON (Poster)' if is_feature_enabled('ENABLE_POST_IMAGES', False) else 'OFF (Text Only)'} "
        f"[provider: {get_active_image_provider()}, {'enabled' if is_image_provider_enabled() else 'paused'}]\n"
        f"• Outreach Gate: {'ON' if is_feature_enabled('ENABLE_LINKEDIN_ACTIONS', False) else 'OFF (Safe Mode)'}\n"
        f"• Scraping Gate: {'ON' if is_feature_enabled('ENABLE_LINKEDIN_SCRAPING', False) else 'OFF'}\n"
        f"• Today: {counts['posts_sent']} posts | {counts['comments_sent']} comments | "
        f"{counts['connects_sent']} connects | {counts['dms_sent']} DMs\n"
        f"• Drafts awaiting approval: {pending_posts}"
    )


async def approve_and_enqueue_draft(draft_id: int) -> str:
    """Approve a draft in Postgres + Harness Memory and queue upload if Posting Gate is ON."""
    existing = await get_post_draft(draft_id)
    if not existing:
        return f"Cannot approve draft #{draft_id}: Post draft #{draft_id} not found"
    if existing.get("with_image"):
        img_st = existing.get("image_status")
        img_path = str(existing.get("image_path") or "").strip()
        if existing.get("status") == "generating_image" or img_st in {"queued", "generating"}:
            return f"Draft #{draft_id} poster image is still generating. Wait for preview before approving."
        if img_st != "ready" or not img_path or not Path(img_path).exists():
            return (
                f"Cannot approve draft #{draft_id}: poster image is missing/failed ({img_st}). "
                f"Run /regen-image {draft_id} first."
            )

    try:
        approved = await approve_post_draft(draft_id)
    except ValueError as exc:
        return f"Cannot approve draft #{draft_id}: {exc}"

    if not is_feature_enabled("ENABLE_LINKEDIN_POSTING", default=False):
        return (
            f"Draft #{draft_id} approved & saved to Harness Memory.\n"
            "Safe Mode is ON (ENABLE_LINKEDIN_POSTING=false), so nothing was uploaded yet.\n"
            f"Send /resume then /approve {draft_id} to publish live."
        )

    identity = get_active_identity_name()
    if not (SESSIONS_COOKIE_DIR / f"{identity}.cookies.json").exists():
        return "LinkedIn cookies are missing. Connect your LinkedIn account in Setup first."

    task = publish_linkedin_post.delay(draft_id)
    prop_id = (approved.get("judge_json") or {}).get("proposed_rule_id") or "none"
    return (
        f"Approved! Queued humanoid upload for LinkedIn Post #{draft_id} (task {task.id}).\n"
        f"Harness rule proposal: {prop_id}"
    )


async def cancel_draft(draft_id: int) -> str:
    async with get_async_session() as session:
        await session.execute(
            text("UPDATE post_drafts SET status = 'cancelled', updated_at = NOW() WHERE id = :id"),
            {"id": draft_id},
        )
    return f"Cancelled post draft #{draft_id}."


async def regenerate_draft(
    draft_id: int,
    source_channel: str,
    include_text_actions: bool = False,
) -> tuple[str, Optional[int]]:
    old = await get_post_draft(draft_id)
    if not old:
        return f"Draft #{draft_id} not found.", None
    new_draft = await plan_and_humanize_post(
        prompt=old["user_prompt"],
        pillar=old.get("pillar") or "job_opening",
        goal=old.get("goal") or "comments",
        source_channel=source_channel,
    )
    if new_draft.get("status") == "generating_image":
        return (
            f"Draft #{new_draft['id']} planned! Generating your Zodiac branded poster via "
            f"{get_active_image_provider()} — preview will arrive shortly.",
            None,
        )
    return format_draft_preview(new_draft, include_text_actions=include_text_actions), new_draft["id"]


async def route_bot_command(
    raw_text: str,
    *,
    channel: str,
    respond: BotResponder,
    include_text_actions: bool = False,
) -> None:
    """Parse and execute a LinkedIn automation command across Telegram or WhatsApp."""
    text_in = (raw_text or "").strip()
    if not text_in:
        return

    # Normalize '!' prefix or bare known command words (e.g. "approve 2") to '/'
    if text_in.startswith("!"):
        normalized = "/" + text_in[1:]
    elif not text_in.startswith("/") and re.match(
        r"^(?:approve|edit|regen-image|regen|cancel|post|images|find|contacts|status|pause|resume|help|start)(?=\s|$)",
        text_in,
        re.IGNORECASE,
    ):
        normalized = "/" + text_in
    else:
        normalized = text_in
    lower = normalized.lower()

    await write_audit_log_async("INFO", f"{channel}_bot", f"Command: {text_in[:120]}")

    if lower in {"/start", "/help", "help"}:
        await respond(
            "Zodiac LinkedIn Automation Bot Commands:\n"
            "• /post <job or post brief> — Plan, humanize & preview a LinkedIn post\n"
            "• /images on | off — Toggle poster image generation for all posts\n"
            "• /approve <id> — Approve & queue humanoid LinkedIn upload\n"
            "• /regen-image <id> — Regenerate poster image for a draft\n"
            "• /regen <id> — Generate a fresh variation\n"
            "• /edit <id> <new text> — Update draft text before approving\n"
            "• /cancel <id> — Cancel draft\n"
            "• /find — Trigger LinkedIn Watcher to find new hiring posts\n"
            "• /contacts <titles comma-separated> — Run B2B lead finder\n"
            "• /status — Daily post/outreach counters & Safe Mode state\n"
            "• /pause | /resume — Pause or enable LinkedIn posting & outreach gates",
            None,
        )
        return

    if lower in {"/status", "status"}:
        await respond(await build_status_message(), None)
        return

    if lower == "/pause":
        set_feature_flag("ENABLE_LINKEDIN_POSTING", False)
        set_feature_flag("ENABLE_LINKEDIN_ACTIONS", False)
        await respond("Paused: LinkedIn Posting & Outreach Safe Mode turned OFF.", None)
        return

    if lower == "/resume":
        set_feature_flag("ENABLE_LINKEDIN_POSTING", True)
        set_feature_flag("ENABLE_LINKEDIN_ACTIONS", True)
        await respond("Enabled: LinkedIn Posting & Outreach gates are now ON.", None)
        return

    if lower.startswith("/find"):
        set_feature_flag("ENABLE_LINKEDIN_SCRAPING", True)
        t = watch_for_posts.delay()
        await respond(f"Started LinkedIn post watcher (task {t.id}). Qualified leads will appear in Leads tab.", None)
        return

    if lower.startswith("/contacts"):
        arg = normalized[len("/contacts") :].strip()
        titles = [x.strip() for x in arg.split(",") if x.strip()] or ["HR Manager", "Talent Acquisition"]
        t = find_b2b_leads.delay(titles=titles, industries=[], countries=["India"], has_email=True, total_results=10)
        await respond(f"Finding B2B contacts for {', '.join(titles)} (task {t.id}).", None)
        return

    if lower.startswith("/approve"):
        arg = normalized[len("/approve") :].strip()
        if not arg.isdigit():
            await respond("Usage: /approve <draft_id>", None)
            return
        await respond(await approve_and_enqueue_draft(int(arg)), None)
        return

    if lower.startswith("/cancel"):
        arg = normalized[len("/cancel") :].strip()
        if not arg.isdigit():
            await respond("Usage: /cancel <draft_id>", None)
            return
        await respond(await cancel_draft(int(arg)), None)
        return

    if lower.startswith("/images"):
        arg = normalized[len("/images") :].strip().lower()
        if arg in {"on", "true", "1", "yes"}:
            set_feature_flag("ENABLE_POST_IMAGES", True)
            await respond(
                f"Post Images Gate is now ON (provider: {get_active_image_provider()}). "
                "Every /post request will now generate a Zodiac branded poster.",
                None,
            )
            return
        if arg in {"off", "false", "0", "no"}:
            set_feature_flag("ENABLE_POST_IMAGES", False)
            await respond("Post Images Gate is now OFF (Text Only mode).", None)
            return
        cur = is_feature_enabled("ENABLE_POST_IMAGES", False)
        await respond(
            f"Post Images Gate is currently {'ON (Poster)' if cur else 'OFF (Text Only)'}.\n"
            "Usage: /images on | /images off",
            None,
        )
        return

    if lower.startswith("/regen-image"):
        arg = normalized[len("/regen-image") :].strip()
        if not arg.isdigit():
            await respond("Usage: /regen-image <draft_id>", None)
            return
        did = int(arg)
        try:
            await regenerate_draft_image(did)
            await respond(
                f"Queued a fresh poster image for Draft #{did} via {get_active_image_provider()}. "
                "Preview will arrive as soon as it finishes.",
                None,
            )
        except Exception as exc:
            await respond(f"Image regeneration failed: {exc}", None)
        return

    if lower.startswith("/regen"):
        arg = normalized[len("/regen") :].strip()
        if not arg.isdigit():
            await respond("Usage: /regen <draft_id>", None)
            return
        did = int(arg)
        await respond(f"Planning a fresh variation for draft #{did}...", None)
        try:
            msg_out, new_id = await regenerate_draft(
                did, source_channel=channel, include_text_actions=include_text_actions
            )
            await respond(msg_out, new_id)
        except Exception as exc:
            await respond(f"Regeneration failed: {exc}", None)
        return

    if lower.startswith("/edit"):
        rest = normalized[len("/edit") :].strip()
        parts = rest.split(None, 1)
        if len(parts) < 2 or not parts[0].isdigit():
            await respond("Usage: /edit <draft_id> <full replacement text>", None)
            return
        did = int(parts[0])
        try:
            updated = await update_post_draft(did, parts[1])
            await respond(
                format_draft_preview(updated, include_text_actions=include_text_actions),
                did,
            )
        except Exception as exc:
            await respond(f"Edit failed: {exc}", None)
        return

    if lower.startswith("/post"):
        brief = normalized[len("/post") :].strip()
    elif lower.startswith("post:") or lower.startswith("job:"):
        brief = normalized.split(":", 1)[1].strip()
    else:
        brief = normalized

    if len(brief) < 5:
        await respond(
            "Please describe the job opening or post idea (at least 5 chars), e.g.:\n"
            "/post Urgent Senior React Developer in Pune, 4-6 yrs exp, hybrid",
            None,
        )
        return

    use_images = is_feature_enabled("ENABLE_POST_IMAGES", False)
    await respond(
        "Planning & humanizing your LinkedIn post (with branded poster generation)..."
        if use_images
        else "Planning & humanizing your LinkedIn post (Harness Memory + QA gate)...",
        None,
    )
    try:
        draft = await plan_and_humanize_post(
            prompt=brief, pillar="job_opening", goal="comments", source_channel=channel
        )
        if draft.get("status") == "generating_image":
            await respond(
                f"Draft #{draft['id']} caption is ready! Generating your Zodiac branded poster via "
                f"{get_active_image_provider()} — your image + text preview will arrive shortly.",
                None,
            )
        else:
            await respond(
                format_draft_preview(draft, include_text_actions=include_text_actions),
                draft["id"],
            )
    except Exception as exc:
        await respond(f"Failed planning post: {exc}", None)

