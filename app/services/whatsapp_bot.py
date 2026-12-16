"""Internal WhatsApp Bot service bridge and incoming command handler for LinkedIn automation."""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import re
from pathlib import Path
from typing import Any, Optional

import httpx
import redis
from dotenv import load_dotenv

from app.models import write_audit_log_async
from app.services.command_router import route_bot_command

load_dotenv()

logger = logging.getLogger(__name__)

_WHITELIST_REDIS_KEY = "bd_agent:whatsapp:allowed_phones"


def whatsapp_base_url() -> str:
    return os.getenv("WHATSAPP_SERVICE_URL", "http://whatsapp:4000").strip().rstrip("/")


def whatsapp_webhook_secret() -> str:
    return os.getenv("WHATSAPP_WEBHOOK_SECRET", "bd-agent-wa-secret").strip() or "bd-agent-wa-secret"


def normalize_wa_phone(raw: str) -> str:
    digits = re.sub(r"\D", "", str(raw or ""))
    if len(digits) == 10:
        return "91" + digits
    return digits


def get_allowed_whatsapp_phones() -> list[str]:
    """Read whitelisted admin WhatsApp phone numbers (Redis override, else env)."""
    raw = os.getenv("ALLOWED_WHATSAPP_PHONES", "")
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            r = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            cached = r.get(_WHITELIST_REDIS_KEY)
            if cached is not None:
                raw = cached
        except Exception:
            pass
    out: list[str] = []
    for part in str(raw).split(","):
        norm = normalize_wa_phone(part)
        if norm and norm not in out:
            out.append(norm)
    return out


def set_allowed_whatsapp_phones(raw_csv: str) -> list[str]:
    """Normalize and store whitelisted admin WhatsApp phone numbers in Redis & env."""
    phones: list[str] = []
    for part in str(raw_csv or "").split(","):
        norm = normalize_wa_phone(part)
        if norm and norm not in phones:
            phones.append(norm)
    joined = ",".join(phones)
    os.environ["ALLOWED_WHATSAPP_PHONES"] = joined
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            r = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            r.set(_WHITELIST_REDIS_KEY, joined)
        except Exception as exc:
            logger.warning("Failed storing WhatsApp whitelist in Redis: %s", exc)
    return phones


async def wa_proxy_get(path: str) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(f"{whatsapp_base_url()}{path}")
            resp.raise_for_status()
            return resp.json()
    except Exception as exc:
        return {"status": "unreachable", "ready": False, "error": str(exc)}


async def wa_proxy_post(path: str, payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(f"{whatsapp_base_url()}{path}", json=payload or {})
        data = resp.json() if resp.content else {}
        if resp.status_code >= 400:
            raise RuntimeError(data.get("error") or f"HTTP {resp.status_code}")
        return data


async def send_whatsapp_reply(
    text_body: str,
    *,
    phone: Optional[str] = None,
    jid: Optional[str] = None,
    image_path: Optional[str] = None,
) -> bool:
    try:
        payload: dict[str, Any] = {"phone": phone, "jid": jid, "message": text_body[:4000]}
        if image_path:
            p = Path(image_path)
            if p.exists() and p.is_file():
                payload["imageBase64"] = base64.b64encode(p.read_bytes()).decode("ascii")
                payload["imageMime"] = "image/jpeg" if p.suffix.lower() in {".jpg", ".jpeg"} else "image/png"
        await wa_proxy_post("/send", payload)
        return True
    except Exception as exc:
        logger.warning("Failed sending WhatsApp bot reply: %s", exc)
        return False


def is_authorized_whatsapp_sender(sender_phone: str, from_me: bool) -> bool:
    """Allow self-chat commands from the linked account or explicitly whitelisted numbers."""
    if from_me:
        return True
    norm = normalize_wa_phone(sender_phone)
    allowed = set(get_allowed_whatsapp_phones())
    return bool(norm and norm in allowed)


async def handle_whatsapp_incoming(payload: dict[str, Any]) -> dict[str, Any]:
    """Verify sender authorization and run LinkedIn automation command asynchronously."""
    sender_phone = normalize_wa_phone(str(payload.get("sender_phone") or ""))
    remote_jid = str(payload.get("remote_jid") or "").strip()
    raw_text = str(payload.get("text") or "").strip()
    from_me = bool(payload.get("from_me", False))

    if not raw_text or (not sender_phone and not remote_jid):
        return {"status": "ignored", "reason": "empty"}

    if not is_authorized_whatsapp_sender(sender_phone, from_me=from_me):
        await write_audit_log_async(
            "WARNING",
            "whatsapp_bot",
            f"Ignored unauthorized WhatsApp message from {sender_phone or remote_jid}",
        )
        return {"status": "ignored", "reason": "unauthorized"}

    if remote_jid:
        redis_url = os.getenv("REDIS_URL", "").strip()
        if redis_url:
            try:
                redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1).set(
                    "bd_agent:whatsapp:last_jid", remote_jid, ex=86400 * 7
                )
            except Exception:
                pass

    async def _run() -> None:
        async def _respond(txt: str, _draft_id: Optional[int]) -> None:
            await send_whatsapp_reply(txt, phone=sender_phone, jid=remote_jid or None)

        await route_bot_command(
            raw_text,
            channel="whatsapp",
            respond=_respond,
            include_text_actions=True,
        )

    asyncio.create_task(_run())
    return {"status": "accepted"}

