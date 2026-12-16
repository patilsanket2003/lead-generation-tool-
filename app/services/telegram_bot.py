"""Telegram Bot remote command & human-approval controller using shared command_router."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from typing import Any, Optional

import httpx
from dotenv import load_dotenv

from app.models import is_feature_enabled
from app.services.command_router import (
    approve_and_enqueue_draft,
    cancel_draft,
    regenerate_draft,
    route_bot_command,
)
from app.services.image_providers import get_active_image_provider
from app.services.post_studio import regenerate_draft_image

load_dotenv()

logger = logging.getLogger(__name__)


def _tg_creds() -> tuple[str, str]:
    return (
        os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
        os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    )


async def _tg_api(method: str, payload: dict[str, Any]) -> Optional[dict[str, Any]]:
    token, _ = _tg_creds()
    if not token:
        return None
    url = f"https://api.telegram.org/bot{token}/{method}"
    try:
        async with httpx.AsyncClient(timeout=35.0) as client:
            resp = await client.post(url, json=payload)
            if resp.status_code >= 400:
                logger.warning("Telegram %s HTTP %s: %s", method, resp.status_code, resp.text[:250])
                return None
            return resp.json()
    except Exception as exc:
        logger.warning("Telegram %s error: %s", method, exc)
        return None


async def send_reply(
    chat_id: str,
    text_body: str,
    reply_markup: Optional[dict[str, Any]] = None,
) -> None:
    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "text": text_body[:4000],
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    await _tg_api("sendMessage", payload)


async def send_photo_reply(
    chat_id: str,
    image_path: str,
    caption: str,
    reply_markup: Optional[dict[str, Any]] = None,
) -> None:
    """Send a composed poster PNG to Telegram; if caption exceeds 1024 chars, send full text right after."""
    token, _ = _tg_creds()
    if not token:
        return
    path_obj = Path(image_path)
    if not path_obj.exists():
        await send_reply(chat_id, caption, reply_markup=reply_markup)
        return

    import json as _json

    url = f"https://api.telegram.org/bot{token}/sendPhoto"
    short_cap = caption[:1000] if len(caption) > 1000 else caption
    data: dict[str, Any] = {"chat_id": chat_id, "caption": short_cap}
    if reply_markup and len(caption) <= 1000:
        data["reply_markup"] = _json.dumps(reply_markup)

    try:
        async with httpx.AsyncClient(timeout=45.0) as client:
            with path_obj.open("rb") as fh:
                resp = await client.post(
                    url,
                    data=data,
                    files={"photo": (path_obj.name, fh, "image/png")},
                )
            if resp.status_code >= 400:
                logger.warning("Telegram sendPhoto HTTP %s: %s", resp.status_code, resp.text[:250])
                await send_reply(chat_id, caption, reply_markup=reply_markup)
                return
    except Exception as exc:
        logger.warning("Telegram sendPhoto error: %s", exc)
        await send_reply(chat_id, caption, reply_markup=reply_markup)
        return

    if len(caption) > 1000:
        await send_reply(chat_id, caption, reply_markup=reply_markup)


def _post_approval_keyboard(draft_id: int, with_image: bool = False) -> dict[str, Any]:
    rows = [
        [
            {"text": "✅ Approve & Post", "callback_data": f"post_approve:{draft_id}"},
            {"text": "🔄 Regen Text", "callback_data": f"post_regen:{draft_id}"},
        ]
    ]
    if with_image:
        rows.append(
            [
                {"text": "🖼 Regen Image", "callback_data": f"post_regen_img:{draft_id}"},
                {"text": "❌ Cancel", "callback_data": f"post_cancel:{draft_id}"},
            ]
        )
    else:
        rows.append([{"text": "❌ Cancel", "callback_data": f"post_cancel:{draft_id}"}])
    return {"inline_keyboard": rows}


async def _handle_callback(chat_id: str, cb: dict[str, Any]) -> None:
    cb_id = cb.get("id")
    data = str(cb.get("data") or "")
    if cb_id:
        await _tg_api("answerCallbackQuery", {"callback_query_id": cb_id})

    action, _, raw_id = data.partition(":")
    if not raw_id.isdigit():
        return
    draft_id = int(raw_id)

    if action == "post_approve":
        await send_reply(chat_id, await approve_and_enqueue_draft(draft_id))
    elif action == "post_cancel":
        await send_reply(chat_id, await cancel_draft(draft_id))
    elif action == "post_regen_img":
        try:
            await regenerate_draft_image(draft_id)
            await send_reply(
                chat_id,
                f"Queued a fresh poster image for Draft #{draft_id} via {get_active_image_provider()}. "
                "Preview will arrive shortly.",
            )
        except Exception as exc:
            await send_reply(chat_id, f"Image regeneration failed: {exc}")
    elif action == "post_regen":
        await send_reply(chat_id, f"Planning a fresh variation for draft #{draft_id}...")
        try:
            msg_out, new_id = await regenerate_draft(
                draft_id, source_channel="telegram", include_text_actions=False
            )
            if new_id and "generating_image" in msg_out.lower():
                await send_reply(chat_id, msg_out)
            else:
                await send_reply(
                    chat_id,
                    msg_out,
                    reply_markup=_post_approval_keyboard(new_id) if new_id else None,
                )
        except Exception as exc:
            await send_reply(chat_id, f"Regeneration failed: {exc}")


async def handle_telegram_update(update: dict[str, Any]) -> None:
    """Process one incoming Telegram update strictly from the configured TELEGRAM_CHAT_ID."""
    _, allowed_chat = _tg_creds()
    if not allowed_chat:
        return

    if update.get("callback_query"):
        cb = update["callback_query"]
        chat_id = str(((cb.get("message") or {}).get("chat") or {}).get("id") or "")
        if chat_id != allowed_chat:
            logger.warning("Ignored unauthorized Telegram callback from chat_id=%s", chat_id)
            return
        await _handle_callback(chat_id, cb)
        return

    msg = update.get("message") or {}
    chat_id = str((msg.get("chat") or {}).get("id") or "")
    if chat_id != allowed_chat:
        if chat_id:
            logger.warning("Ignored unauthorized Telegram message from chat_id=%s", chat_id)
        return

    raw_text = str(msg.get("text") or "").strip()
    if not raw_text:
        return

    async def _respond(txt: str, draft_id: Optional[int]) -> None:
        markup = _post_approval_keyboard(draft_id) if draft_id else None
        await send_reply(chat_id, txt, reply_markup=markup)

    await route_bot_command(raw_text, channel="telegram", respond=_respond, include_text_actions=False)


async def telegram_polling_loop() -> None:
    """Long-poll Telegram getUpdates cleanly when bot token, chat_id, and polling flag are enabled."""
    offset = 0
    logger.info("Telegram command bot polling loop started.")
    while True:
        try:
            token, chat_id = _tg_creds()
            if not token or not chat_id or not is_feature_enabled("ENABLE_TELEGRAM_BOT_POLLING", default=True):
                await asyncio.sleep(10)
                continue

            res = await _tg_api(
                "getUpdates",
                {"offset": offset, "timeout": 25, "allowed_updates": ["message", "callback_query"]},
            )
            if res and res.get("ok"):
                for upd in res.get("result") or []:
                    uid = int(upd.get("update_id") or 0)
                    if uid >= offset:
                        offset = uid + 1
                    try:
                        await handle_telegram_update(upd)
                    except Exception as exc:
                        logger.error("Error handling Telegram update %s: %s", uid, exc)
            else:
                await asyncio.sleep(5)
        except asyncio.CancelledError:
            logger.info("Telegram polling loop stopped.")
            raise
        except Exception as exc:
            logger.warning("Telegram polling error: %s", exc)
            await asyncio.sleep(6)
