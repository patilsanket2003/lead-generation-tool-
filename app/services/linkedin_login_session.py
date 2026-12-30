"""Interactive remote browser login session streamed over WebSocket (CDP screencast).

Supports both LinkedIn and ChatGPT so any authenticated dashboard user (Admin or
Team Lead, across 25-30 employees) can sign in normally inside a compact modal popup
right in the web app — handling email, password, 2FA, and CAPTCHAs without manual
cookie copying.

Uses a single shared browser slot with a lightweight FIFO queue to keep RAM usage
safe on small servers (e.g. 2 GB Lightsail).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import unquote, urlparse

from fastapi import WebSocket, WebSocketDisconnect
from playwright.async_api import async_playwright

logger = logging.getLogger(__name__)

VIEWPORT_W = 520
VIEWPORT_H = 660
LOGIN_TIMEOUT_SECONDS = 180

_LOGIN_SLOT = asyncio.Lock()
_WAITING_COUNT = 0

PLATFORM_CONFIG: dict[str, dict[str, Any]] = {
    "linkedin": {
        "label": "LinkedIn",
        "start_url": "https://www.linkedin.com/login",
        "cookie_urls": ["https://www.linkedin.com"],
        "allowed_prefix": "https://www.linkedin.com/",
        "filename_fmt": "{identity}.cookies.json",
    },
    "chatgpt": {
        "label": "ChatGPT",
        "start_url": "https://chatgpt.com/auth/login",
        "cookie_urls": ["https://chatgpt.com", "https://chat.openai.com"],
        "allowed_prefix": "https://chatgpt.com/",
        "filename_fmt": "chatgpt-{identity}.cookies.json",
    },
}


def _parse_proxy(proxy_url: str) -> Optional[dict[str, str]]:
    raw = (proxy_url or "").strip()
    if not raw:
        return None
    parsed = urlparse(raw)
    if not parsed.hostname or not parsed.port:
        return None
    scheme = parsed.scheme or "http"
    cfg: dict[str, str] = {"server": f"{scheme}://{parsed.hostname}:{parsed.port}"}
    if parsed.username:
        cfg["username"] = unquote(parsed.username)
    if parsed.password:
        cfg["password"] = unquote(parsed.password)
    return cfg


def _has_auth_cookie(platform: str, cookies: list[dict[str, Any]]) -> bool:
    if platform == "chatgpt":
        return any(
            isinstance(c, dict)
            and str(c.get("name") or "").startswith("__Secure-next-auth.session-token")
            and bool(c.get("value"))
            for c in cookies
        )
    return any(
        isinstance(c, dict) and c.get("name") == "li_at" and bool(c.get("value"))
        for c in cookies
    )


async def run_interactive_login_ws(
    websocket: WebSocket,
    *,
    identity_name: str,
    sessions_dir: Path,
    platform: str = "linkedin",
    on_saved: Optional[Callable[[str, list[dict[str, Any]]], Awaitable[None] | None]] = None,
    timeout_seconds: int = LOGIN_TIMEOUT_SECONDS,
) -> None:
    """Drive a single Playwright Chromium window streamed over a FastAPI WebSocket."""
    global _WAITING_COUNT
    cfg = PLATFORM_CONFIG.get(platform)
    if cfg is None:
        await websocket.send_json({"type": "error", "message": f"Unsupported platform: {platform}"})
        await websocket.close(code=1008)
        return

    label = cfg["label"]
    queued = False
    if _LOGIN_SLOT.locked():
        queued = True
        _WAITING_COUNT += 1
        pos = _WAITING_COUNT
        await websocket.send_json({
            "type": "status",
            "message": f"Waiting in login queue (position {pos}). Window opens automatically when free...",
            "width": VIEWPORT_W,
            "height": VIEWPORT_H,
        })

    try:
        async with _LOGIN_SLOT:
            if queued:
                _WAITING_COUNT = max(0, _WAITING_COUNT - 1)
                queued = False

            await websocket.send_json({
                "type": "status",
                "message": f"Starting {label} login browser for '{identity_name}'...",
                "width": VIEWPORT_W,
                "height": VIEWPORT_H,
            })

            proxy_cfg = _parse_proxy(os.getenv("PROXY_URL", ""))
            pw = None
            browser = None
            done = asyncio.Event()
            saved = False

            try:
                pw = await async_playwright().start()
                launch_kwargs: dict[str, Any] = {
                    "headless": True,
                    "args": [
                        "--no-sandbox",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                        "--disable-blink-features=AutomationControlled",
                    ],
                }
                if proxy_cfg:
                    launch_kwargs["proxy"] = proxy_cfg

                browser = await pw.chromium.launch(**launch_kwargs)
                context = await browser.new_context(
                    viewport={"width": VIEWPORT_W, "height": VIEWPORT_H},
                    user_agent=(
                        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/124.0.0.0 Safari/537.36"
                    ),
                )
                page = await context.new_page()
                cdp = await context.new_cdp_session(page)

                async def _send_frame(params: dict[str, Any]) -> None:
                    session_id = params.get("sessionId")
                    data = params.get("data")
                    try:
                        if data and not done.is_set():
                            await websocket.send_json({"type": "frame", "data": data})
                    except Exception:
                        done.set()
                    finally:
                        if session_id is not None:
                            try:
                                await cdp.send("Page.screencastFrameAck", {"sessionId": session_id})
                            except Exception:
                                pass

                cdp.on("Page.screencastFrame", lambda params: asyncio.create_task(_send_frame(params)))
                await cdp.send(
                    "Page.startScreencast",
                    {
                        "format": "jpeg",
                        "quality": 60,
                        "maxWidth": VIEWPORT_W,
                        "maxHeight": VIEWPORT_H,
                        "everyNthFrame": 2,
                    },
                )

                await page.goto(cfg["start_url"], wait_until="domcontentloaded", timeout=35000)
                await websocket.send_json({
                    "type": "ready",
                    "message": f"Log into {label} normally below (email, password, 2FA/CAPTCHA). Window closes automatically when signed in.",
                    "url": page.url,
                })

                async def _input_loop() -> None:
                    try:
                        while not done.is_set():
                            msg = await websocket.receive_json()
                            kind = msg.get("type")
                            if kind == "click":
                                await page.mouse.click(float(msg.get("x", 0)), float(msg.get("y", 0)))
                            elif kind == "wheel":
                                await page.mouse.wheel(float(msg.get("dx", 0)), float(msg.get("dy", 0)))
                            elif kind == "text":
                                text = str(msg.get("text", ""))
                                if text:
                                    await page.keyboard.insert_text(text)
                            elif kind == "key":
                                key = str(msg.get("key", ""))
                                if key:
                                    await page.keyboard.press(key)
                            elif kind == "goto":
                                target = str(msg.get("url", "")).strip()
                                if target.startswith(cfg["allowed_prefix"]):
                                    await page.goto(target, wait_until="domcontentloaded", timeout=20000)
                            elif kind == "close":
                                done.set()
                                return
                    except WebSocketDisconnect:
                        done.set()
                    except Exception:
                        done.set()

                async def _cookie_watch() -> None:
                    nonlocal saved
                    deadline = time.time() + timeout_seconds
                    while not done.is_set() and time.time() < deadline:
                        await asyncio.sleep(1.5)
                        try:
                            cookies = await context.cookies(cfg["cookie_urls"])
                        except Exception:
                            continue
                        if _has_auth_cookie(platform, cookies):
                            await asyncio.sleep(1.5)
                            try:
                                cookies = await context.cookies(cfg["cookie_urls"])
                            except Exception:
                                pass
                            sessions_dir.mkdir(parents=True, exist_ok=True)
                            cookie_path = sessions_dir / cfg["filename_fmt"].format(identity=identity_name)
                            cookie_path.write_text(json.dumps(cookies, indent=2), encoding="utf-8")
                            os.chmod(cookie_path, 0o600)
                            saved = True
                            if on_saved is not None:
                                maybe_coro = on_saved(identity_name, cookies)
                                if asyncio.iscoroutine(maybe_coro):
                                    await maybe_coro
                            try:
                                await websocket.send_json({
                                    "type": "connected",
                                    "platform": platform,
                                    "identity_name": identity_name,
                                    "cookie_count": len(cookies),
                                    "message": f"{label} connected for '{identity_name}' ({len(cookies)} cookies saved).",
                                })
                            except Exception:
                                pass
                            done.set()
                            return
                    if not done.is_set():
                        try:
                            await websocket.send_json({
                                "type": "error",
                                "message": f"{label} login window timed out. Please try again.",
                            })
                        except Exception:
                            pass
                        done.set()

                tasks = [
                    asyncio.create_task(_input_loop()),
                    asyncio.create_task(_cookie_watch()),
                ]
                await done.wait()
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

                try:
                    await cdp.send("Page.stopScreencast")
                except Exception:
                    pass
            except Exception as exc:
                logger.exception("Interactive %s login failed for %s", label, identity_name)
                try:
                    await websocket.send_json({"type": "error", "message": f"Browser error: {exc}"})
                except Exception:
                    pass
            finally:
                if browser is not None:
                    try:
                        await browser.close()
                    except Exception:
                        pass
                if pw is not None:
                    try:
                        await pw.stop()
                    except Exception:
                        pass
                try:
                    await websocket.close(code=1000 if saved else 1001)
                except Exception:
                    pass
    finally:
        if queued:
            _WAITING_COUNT = max(0, _WAITING_COUNT - 1)
