"""Notifier task: checks actioned posts for author replies and sends Telegram HTML alerts."""

from __future__ import annotations

import asyncio
import html
import logging
import os
from typing import Any, Optional

from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, is_feature_enabled, write_audit_log_sync
from app.services.stealth_browser import BlockDetected, StealthBrowser
from app.services.telegram_client import send_html_alert

logger = logging.getLogger(__name__)


def _resolve_post_url(source_post_id: str) -> str:
    if source_post_id.startswith("http://") or source_post_id.startswith("https://"):
        return source_post_id
    if source_post_id.startswith("urn:li:"):
        return f"https://www.linkedin.com/feed/update/{source_post_id}/"
    return source_post_id


async def _fetch_author_reply(
    identity_name: str,
    post_url: str,
    author_name: Optional[str],
) -> Optional[str]:
    async with StealthBrowser() as sb:
        await sb.launch_session(session_name=identity_name)
        await sb.navigate_to(post_url)
        page = sb.browser.page
        comments = await page.evaluate(
            """
            (targetAuthor) => {
                const items = Array.from(document.querySelectorAll('.comments-comment-item'));
                for (const item of items) {
                    const authorEl = item.querySelector('.comments-post-meta__name-text');
                    const textEl = item.querySelector('.comments-comment-item__main-content');
                    const author = (authorEl?.innerText || '').trim();
                    const body = (textEl?.innerText || '').trim();
                    if (!body) continue;
                    if (!targetAuthor || author.toLowerCase().includes(targetAuthor.toLowerCase())) {
                        return body;
                    }
                }
                return null;
            }
            """,
            author_name or "",
        )
        return str(comments).strip() if comments else None


def _format_reply_html(
    author_name: str,
    author_url: str,
    post_url: str,
    reply_text: str,
    matched_client_name: str,
) -> str:
    safe_author = html.escape(author_name or "Unknown Author")
    safe_reply = html.escape(reply_text)
    safe_client = html.escape(matched_client_name or "None")
    safe_author_url = html.escape(author_url or post_url, quote=True)
    safe_post_url = html.escape(post_url, quote=True)

    return (
        f"<b>New LinkedIn Reply Detected</b>\n"
        f"<b>Author:</b> {safe_author}\n"
        f"<b>Matched Client:</b> {safe_client}\n"
        f"<b>Reply:</b> {safe_reply}\n"
        f'<a href="{safe_author_url}">View Profile</a> | '
        f'<a href="{safe_post_url}">View Post</a>'
    )


@celery_app.task(name="app.tasks.notifier.check_for_replies")
def check_for_replies() -> dict[str, Any]:
    """Check actioned posts with no recorded reply and alert Telegram when a reply is detected."""
    if not is_feature_enabled("ENABLE_LINKEDIN_ACTIONS", default=False):
        return {"status": "disabled", "checked": 0, "notified": 0}

    identity_name = os.getenv("STEALTH_IDENTITY_NAME", "default").strip() or "default"

    with get_sync_session() as session:
        rows = session.execute(
            text(
                "SELECT p.id, p.source_post_id, p.author_name, p.author_url, "
                "c.client_name, c.anonymised "
                "FROM posts p "
                "LEFT JOIN analyses a ON a.post_id = p.id "
                "LEFT JOIN clients_experience c ON c.id = a.matched_client_id "
                "WHERE p.status = 'actioned' "
                "AND NOT EXISTS (SELECT 1 FROM replies r WHERE r.post_id = p.id)"
            )
        ).mappings().all()

    notified_count = 0
    for row in rows:
        post_id = int(row["id"])
        post_url = _resolve_post_url(str(row["source_post_id"]))
        try:
            reply_text = asyncio.run(
                _fetch_author_reply(identity_name, post_url, row.get("author_name"))
            )
        except BlockDetected as exc:
            write_audit_log_sync(
                "CRITICAL",
                "notifier",
                f"BlockDetected while checking replies for post_id={post_id}: {exc}",
                {"post_id": post_id},
            )
            break
        except Exception as exc:
            write_audit_log_sync(
                "WARNING",
                "notifier",
                f"Failed to check replies for post_id={post_id}: {exc}",
                {"post_id": post_id},
            )
            continue

        if not reply_text:
            continue

        matched_client = "a similar client" if row.get("anonymised") else (row.get("client_name") or "Unmatched")

        with get_sync_session() as session:
            inserted = session.execute(
                text(
                    "INSERT INTO replies (post_id, reply_text, notified) "
                    "VALUES (:post_id, :reply_text, FALSE) RETURNING id"
                ),
                {"post_id": post_id, "reply_text": reply_text},
            ).first()
            reply_id = int(inserted[0])

        html_message = _format_reply_html(
            author_name=str(row.get("author_name") or "Unknown"),
            author_url=str(row.get("author_url") or ""),
            post_url=post_url,
            reply_text=reply_text,
            matched_client_name=str(matched_client),
        )
        asyncio.run(send_html_alert(html_message))

        with get_sync_session() as session:
            session.execute(
                text("UPDATE replies SET notified = TRUE WHERE id = :reply_id"),
                {"reply_id": reply_id},
            )
        notified_count += 1

    return {"checked": len(rows), "notified": notified_count}

