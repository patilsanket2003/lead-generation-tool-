"""Telegram Bot API client for alerts and human-in-the-loop notifications."""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Optional

import httpx
from dotenv import load_dotenv

from app.models import write_audit_log_async

load_dotenv()

logger = logging.getLogger(__name__)


class MissingCredentialError(RuntimeError):
    """Raised when a required service credential is missing from environment."""


def _require_telegram_credentials(chat_id: Optional[str] = None) -> tuple[str, str]:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        raise MissingCredentialError("MISSING_CREDENTIAL_TELEGRAM_BOT_TOKEN")

    resolved_chat_id = (chat_id or os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not resolved_chat_id:
        raise MissingCredentialError("MISSING_CREDENTIAL_TELEGRAM_CHAT_ID")

    return token, resolved_chat_id


async def send_telegram_message(
    text: str,
    chat_id: Optional[str] = None,
    parse_mode: Optional[str] = None,
    disable_web_page_preview: bool = True,
) -> dict:
    """Send a Telegram message via the Bot API."""
    try:
        token, resolved_chat_id = _require_telegram_credentials(chat_id)
    except MissingCredentialError as exc:
        await write_audit_log_async(
            level="ERROR",
            service="telegram_client",
            message=str(exc),
            meta={},
        )
        raise

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload: dict[str, object] = {
        "chat_id": resolved_chat_id,
        "text": text,
        "disable_web_page_preview": disable_web_page_preview,
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode

    async with httpx.AsyncClient(timeout=20.0) as client:
        response = await client.post(url, json=payload)
        response.raise_for_status()
        return response.json()


async def send_text_alert(text: str, chat_id: Optional[str] = None) -> dict:
    """Send a plain-text alert to the configured BD executive Telegram chat."""
    return await send_telegram_message(text=text, chat_id=chat_id, parse_mode=None)


async def send_html_alert(html_text: str, chat_id: Optional[str] = None) -> dict:
    """Send an HTML-formatted notification to the configured Telegram chat."""
    return await send_telegram_message(text=html_text, chat_id=chat_id, parse_mode="HTML")


def send_text_alert_sync(text: str, chat_id: Optional[str] = None) -> dict:
    """Synchronous convenience helper for Celery tasks or non-async contexts."""
    return asyncio.run(send_text_alert(text=text, chat_id=chat_id))

