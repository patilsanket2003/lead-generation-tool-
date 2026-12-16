"""Persistent Chromium daemon for generating text-free poster artwork via ChatGPT web UI."""

from __future__ import annotations

import asyncio
import base64
import io
import json
import logging
import os
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from PIL import Image
from playwright.async_api import BrowserContext, Page, async_playwright
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s [chatgpt_worker] %(levelname)s: %(message)s")
logger = logging.getLogger("chatgpt_worker")

PROFILE_DIR = Path(os.getenv("CHATGPT_PROFILE_DIR", "/app/.chatgpt_session"))
HEADLESS = os.getenv("CHATGPT_HEADLESS", "true").strip().lower() not in {"0", "false", "no"}
BROWSER_CHANNEL = os.getenv("CHATGPT_CHANNEL", "").strip()
PROXY_URL = os.getenv("CHATGPT_PROXY_URL", "").strip()
CHATGPT_BASE_URL = os.getenv("CHATGPT_BASE_URL", "https://chatgpt.com").strip().rstrip("/")
USER_AGENT = os.getenv(
    "CHATGPT_USER_AGENT",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
)


class GenerateRequest(BaseModel):
    prompt: str = Field(..., min_length=10, max_length=4000)
    out_path: str = Field(..., min_length=3)
    job_id: Optional[int] = None
    idempotency_key: Optional[str] = None
    archetype: Optional[str] = None
    return_base64: bool = True


class CookiesRequest(BaseModel):
    cookies_json: str = Field(..., min_length=2)


class LoginCredentialsRequest(BaseModel):
    email: str = Field(..., min_length=3)
    password: str = Field(..., min_length=1)


class LoginCodeRequest(BaseModel):
    code: str = Field(..., min_length=3, max_length=20)


class PersistentChatGPTBrowser:
    """Maintains one warm Chromium persistent profile dedicated exclusively to ChatGPT."""

    def __init__(self) -> None:
        self._pw = None
        self._context: Optional[BrowserContext] = None
        self._page: Optional[Page] = None
        self._lock = asyncio.Lock()
        self._busy = False
        self._last_error: Optional[str] = None
        self._session_state: str = "uninitialized"
        self._last_checked_at: Optional[float] = None

    async def start(self) -> None:
        PROFILE_DIR.mkdir(parents=True, exist_ok=True)
        self._pw = await async_playwright().start()
        launch_args = [
            "--disable-blink-features=AutomationControlled",
            "--no-sandbox",
            "--disable-dev-shm-usage",
        ]
        kwargs: dict[str, Any] = {
            "user_data_dir": str(PROFILE_DIR),
            "headless": HEADLESS,
            "viewport": {"width": 1366, "height": 900},
            "args": launch_args,
            "accept_downloads": True,
        }
        if BROWSER_CHANNEL:
            kwargs["channel"] = BROWSER_CHANNEL
        else:
            kwargs["user_agent"] = USER_AGENT
        if PROXY_URL:
            kwargs["proxy"] = {"server": PROXY_URL}

        self._context = await self._pw.chromium.launch_persistent_context(**kwargs)
        await self._context.add_init_script(
            "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
        )
        pages = self._context.pages
        self._page = pages[0] if pages else await self._context.new_page()
        self._session_state = "ready_unchecked"
        if not HEADLESS:
            try:
                await self._page.goto(CHATGPT_BASE_URL, wait_until="domcontentloaded", timeout=35000)
                ok, state = await self._detect_auth_or_block(self._page)
                self._session_state = state
                self._last_checked_at = time.time()
            except Exception as exc:
                logger.warning("Initial navigation in visible mode skipped: %s", exc)
        logger.info("Persistent ChatGPT browser started (headless=%s, channel=%s, profile=%s)", HEADLESS, BROWSER_CHANNEL or "chromium", PROFILE_DIR)

    async def stop(self) -> None:
        try:
            if self._context is not None:
                await self._context.close()
        except Exception:
            pass
        try:
            if self._pw is not None:
                await self._pw.stop()
        except Exception:
            pass
        self._context = None
        self._page = None
        self._pw = None

    def _is_alive(self) -> bool:
        return self._context is not None and self._page is not None and not self._page.is_closed()

    async def _ensure_page(self) -> Page:
        if not self._is_alive():
            await self.stop()
            await self.start()
        assert self._page is not None
        return self._page

    async def _detect_auth_or_block(self, page: Page, wait_ms: int = 0) -> tuple[bool, str]:
        if wait_ms > 0:
            try:
                await page.wait_for_selector(
                    "#prompt-textarea, div[contenteditable='true'], button[data-testid='login-button'], a[href*='/auth/login']",
                    timeout=wait_ms,
                )
            except Exception:
                pass

        url = (page.url or "").lower()
        try:
            title = (await page.title() or "").lower()
        except Exception:
            title = ""
        if any(tok in url for tok in ("auth.openai.com", "/auth/login", "login.openai.com")):
            return False, "login_required"
        try:
            body_text = (await page.inner_text("body"))[:2500].lower()
        except Exception:
            body_text = ""

        if "verify you are human" in body_text or "just a moment" in title or "just a moment" in body_text:
            logger.warning("ChatGPT page hit Cloudflare challenge (title=%r)", title)
            return False, "cloudflare_challenge"

        login_btn = await page.query_selector(
            "button[data-testid='login-button'], a[href*='/auth/login'], button:has-text('Log in')"
        )
        if login_btn is not None:
            return False, "login_required"

        composer = await page.query_selector(
            "#prompt-textarea, div[contenteditable='true'][id='prompt-textarea'], "
            "textarea[name='prompt-textarea'], div[contenteditable='true']"
        )
        if composer is not None:
            return True, "authenticated"

        logger.info("ChatGPT session check state=unknown (url=%s, title=%r)", url, title)
        return True, "unknown"

    async def health(self) -> dict[str, Any]:
        alive = self._is_alive()
        state = self._session_state
        if alive and not self._busy and self._page is not None:
            url = (self._page.url or "").lower()
            if "auth.openai.com" in url or "/auth/login" in url:
                state = "login_required"
        return {
            "ok": alive and state not in {"login_required", "cloudflare_challenge"},
            "browser_alive": alive,
            "busy": self._busy,
            "session_state": state,
            "current_url": self._page.url if alive and self._page else None,
            "last_error": self._last_error,
            "last_checked_at": self._last_checked_at,
        }

    async def check_session(self) -> dict[str, Any]:
        async with self._lock:
            self._busy = True
            try:
                page = await self._ensure_page()
                await page.goto(CHATGPT_BASE_URL, wait_until="domcontentloaded", timeout=35000)
                await asyncio.sleep(2.5)
                ok, state = await self._detect_auth_or_block(page, wait_ms=5000)
                self._session_state = state
                self._last_checked_at = time.time()
            finally:
                self._busy = False
            return await self.health()

    @staticmethod
    def _parse_cookie_input(raw_input: str) -> list[dict[str, Any]]:
        txt = (raw_input or "").strip()
        if not txt:
            raise ValueError("cookies_json cannot be empty")
        if txt.startswith("[") or txt.startswith("{"):
            parsed = json.loads(txt, strict=False)
            if isinstance(parsed, dict) and isinstance(parsed.get("cookies"), list):
                parsed = parsed["cookies"]
            if not isinstance(parsed, list) or not parsed:
                raise ValueError("cookies_json must be a non-empty JSON array of cookie objects")
            return parsed

        # Support direct copy-paste of Chrome/Brave DevTools Application -> Cookies table rows (TSV)
        tsv_cookies: list[dict[str, Any]] = []
        for line in txt.splitlines():
            parts = line.split("\t")
            if len(parts) >= 2 and parts[0].strip() and parts[1].strip():
                tsv_cookies.append(
                    {
                        "name": parts[0].strip(),
                        "value": parts[1].strip(),
                        "domain": parts[2].strip() if len(parts) > 2 and parts[2].strip() else ".chatgpt.com",
                        "path": parts[3].strip() if len(parts) > 3 and parts[3].strip() else "/",
                        "httpOnly": True,
                        "secure": True,
                    }
                )
        if tsv_cookies:
            return tsv_cookies
        raise ValueError("Paste a valid JSON array from Cookie-Editor or rows copied from DevTools Cookies table")

    async def import_cookies(self, raw_cookies_json: str) -> dict[str, Any]:
        parsed = self._parse_cookie_input(raw_cookies_json)

        normalized: list[dict[str, Any]] = []
        same_site_map = {"unspecified": "Lax", "no_restriction": "None", "lax": "Lax", "strict": "Strict", "none": "None"}
        for c in parsed:
            if not isinstance(c, dict) or not c.get("name") or c.get("value") is None:
                continue
            clean_val = re.sub(r"[\r\n]+", "", str(c["value"]).strip())
            item: dict[str, Any] = {
                "name": str(c["name"]).strip(),
                "value": clean_val,
                "domain": str(c.get("domain") or ".chatgpt.com").strip(),
                "path": str(c.get("path") or "/").strip(),
                "secure": bool(c.get("secure", True)),
                "httpOnly": bool(c.get("httpOnly", False)),
            }
            ss = str(c.get("sameSite") or "").lower()
            if ss in same_site_map:
                item["sameSite"] = same_site_map[ss]
            if c.get("expirationDate"):
                try:
                    item["expires"] = float(c["expirationDate"])
                except Exception:
                    pass
            normalized.append(item)

        if not normalized:
            raise ValueError("No valid cookies found in cookies_json")

        async with self._lock:
            self._busy = True
            try:
                page = await self._ensure_page()
                assert self._context is not None
                await self._context.add_cookies(normalized)
                await page.goto(CHATGPT_BASE_URL, wait_until="domcontentloaded", timeout=35000)
                await asyncio.sleep(3.0)
                ok, state = await self._detect_auth_or_block(page)
                self._session_state = state
                self._last_checked_at = time.time()
                return {
                    "ok": ok,
                    "imported_count": len(normalized),
                    "session_state": state,
                }
            finally:
                self._busy = False

    async def reset_session(self) -> dict[str, Any]:
        async with self._lock:
            self._busy = True
            try:
                if self._context is not None:
                    await self._context.clear_cookies()
                self._session_state = "login_required"
                return {"ok": True, "session_state": self._session_state}
            finally:
                self._busy = False

    async def open_browser_window(self) -> dict[str, Any]:
        if self._lock.locked():
            if self._page is not None:
                try:
                    await self._page.bring_to_front()
                except Exception:
                    pass
            return await self.health()
        async with self._lock:
            self._busy = True
            try:
                page = await self._ensure_page()
                try:
                    await page.bring_to_front()
                except Exception:
                    pass
                cur = (page.url or "").lower()
                if not cur or cur == "about:blank" or ("chatgpt.com" not in cur and "openai.com" not in cur):
                    await page.goto(CHATGPT_BASE_URL, wait_until="domcontentloaded", timeout=35000)
                    await asyncio.sleep(1.5)
                _, state = await self._detect_auth_or_block(page, wait_ms=3000)
                self._session_state = state
                self._last_checked_at = time.time()
            finally:
                self._busy = False
            return await self.health()

    async def login_with_credentials(self, email: str, password: str) -> dict[str, Any]:
        if self._lock.locked():
            raise RuntimeError("Another ChatGPT browser action is already running. Wait a moment or sign in inside the Chrome window.")
        async with self._lock:
            self._busy = True
            self._last_error = None
            try:
                page = await self._ensure_page()
                try:
                    await page.bring_to_front()
                except Exception:
                    pass
                logger.info("ChatGPT login: navigating to %s", CHATGPT_BASE_URL)
                await page.goto(CHATGPT_BASE_URL, wait_until="domcontentloaded", timeout=35000)
                await asyncio.sleep(1.5)

                _, state = await self._detect_auth_or_block(page, wait_ms=4000)
                if state == "authenticated":
                    self._session_state = "authenticated"
                    self._last_checked_at = time.time()
                    return {"status": "connected", "detail": "Already signed in to ChatGPT!"}
                if state == "cloudflare_challenge":
                    self._session_state = "cloudflare_challenge"
                    return {
                        "status": "challenge",
                        "detail": "ChatGPT showed a human check. Complete it in the Chrome window, then click Test ChatGPT Session.",
                    }

                login_btn = page.locator(
                    "button[data-testid='login-button'], a[href*='/auth/login'], button:has-text('Log in')"
                ).locator("visible=true").first
                if await login_btn.count() > 0:
                    logger.info("ChatGPT login: clicking Log in button")
                    await login_btn.click()
                    await asyncio.sleep(1.5)

                email_loc = page.locator(
                    "input[type='email'], input[name='email'], input[name='username'], input#email-input, input[autocomplete='email']"
                ).locator("visible=true").first
                try:
                    await email_loc.wait_for(state="visible", timeout=12000)
                except Exception:
                    _, st = await self._detect_auth_or_block(page, wait_ms=0)
                    self._session_state = st
                    if st == "cloudflare_challenge":
                        return {
                            "status": "challenge",
                            "detail": "OpenAI showed a human check. Sign in directly in the visible Chrome window, then click Test ChatGPT Session.",
                        }
                    raise RuntimeError("Could not find OpenAI email login field. Use the visible Chrome window to sign in.")

                logger.info("ChatGPT login: filling email")
                await email_loc.click()
                await email_loc.fill(email.strip())
                await asyncio.sleep(0.3)

                cont_btn = page.locator(
                    "button[type='submit'], button:has-text('Continue')"
                ).locator("visible=true").first
                await cont_btn.click()

                # Wait up to ~15s for password field, OTP code field, or challenge (instant checks!)
                entered_pwd = False
                for _ in range(25):
                    await asyncio.sleep(0.6)
                    _, st = await self._detect_auth_or_block(page, wait_ms=0)
                    if st == "cloudflare_challenge":
                        self._session_state = st
                        return {
                            "status": "challenge",
                            "detail": "OpenAI requested human verification. Finish signing in inside the Chrome window, then click Test ChatGPT Session.",
                        }
                    pwd_loc = page.locator("input[type='password'], input[name='password']").locator("visible=true").first
                    if await pwd_loc.count() > 0:
                        logger.info("ChatGPT login: filling password")
                        await pwd_loc.click()
                        await pwd_loc.fill(password)
                        await asyncio.sleep(0.3)
                        sub_btn = page.locator("button[type='submit'], button:has-text('Continue')").locator("visible=true").first
                        await sub_btn.click()
                        entered_pwd = True
                        break
                    otp_loc = page.locator(
                        "input[name='code'], input[autocomplete='one-time-code'], input[inputmode='numeric']"
                    ).locator("visible=true").first
                    if await otp_loc.count() > 0:
                        self._session_state = "needs_code"
                        return {
                            "status": "needs_code",
                            "detail": "OpenAI sent a one-time verification code to your email. Enter it below.",
                        }

                if not entered_pwd:
                    return {
                        "status": "challenge",
                        "detail": "OpenAI moved to an interactive step (e.g. Google/SSO or verification). Finish signing in inside the Chrome window, then click Test ChatGPT Session.",
                    }

                # Poll up to ~20s after submitting password (instant checks!)
                for _ in range(30):
                    await asyncio.sleep(0.7)
                    _, st = await self._detect_auth_or_block(page, wait_ms=0)
                    if st == "authenticated":
                        self._session_state = "authenticated"
                        self._last_checked_at = time.time()
                        return {"status": "connected", "detail": "Signed into ChatGPT and saved your session!"}
                    if st == "cloudflare_challenge":
                        self._session_state = st
                        return {
                            "status": "challenge",
                            "detail": "OpenAI showed a security check. Complete it inside the Chrome window, then click Test ChatGPT Session.",
                        }
                    otp_loc = page.locator(
                        "input[name='code'], input[autocomplete='one-time-code'], input[inputmode='numeric']"
                    ).locator("visible=true").first
                    if await otp_loc.count() > 0:
                        self._session_state = "needs_code"
                        return {
                            "status": "needs_code",
                            "detail": "OpenAI sent a 6-digit verification code to your email. Enter it below.",
                        }
                    err_loc = page.locator("[role='alert'], .ulp-input-error-message, span[data-error-code]").locator("visible=true").first
                    if await err_loc.count() > 0:
                        err_txt = (await err_loc.inner_text()).strip()
                        if err_txt:
                            raise RuntimeError(err_txt)

                return {
                    "status": "challenge",
                    "detail": "Login did not complete automatically. Finish signing in inside the visible Chrome window, then click Test ChatGPT Session.",
                }
            except Exception as exc:
                self._last_error = str(exc)
                raise
            finally:
                self._busy = False

    async def submit_login_code(self, code: str) -> dict[str, Any]:
        async with self._lock:
            self._busy = True
            try:
                page = await self._ensure_page()
                otp_loc = page.locator(
                    "input[name='code'], input[autocomplete='one-time-code'], input[inputmode='numeric'], input[type='text']"
                ).locator("visible=true").first
                await otp_loc.wait_for(state="visible", timeout=10000)
                await otp_loc.click()
                await otp_loc.fill(code.strip())
                await asyncio.sleep(0.4)
                sub_btn = page.locator("button[type='submit'], button:has-text('Continue'), button:has-text('Verify')").locator("visible=true").first
                if await sub_btn.count() > 0:
                    await sub_btn.click()
                else:
                    await otp_loc.press("Enter")

                for _ in range(30):
                    await asyncio.sleep(0.7)
                    _, st = await self._detect_auth_or_block(page, wait_ms=0)
                    if st == "authenticated":
                        self._session_state = "authenticated"
                        self._last_checked_at = time.time()
                        return {"status": "connected", "detail": "Signed into ChatGPT and saved your session!"}
                    if st == "cloudflare_challenge":
                        self._session_state = st
                        return {
                            "status": "challenge",
                            "detail": "OpenAI showed a security check. Complete it in the Chrome window, then click Test ChatGPT Session.",
                        }
                raise RuntimeError("Verification code did not complete sign-in. Try again or use the visible Chrome window.")
            finally:
                self._busy = False

    async def _extract_image_bytes(self, page: Page, img_locator: Any) -> Optional[bytes]:
        src = await img_locator.get_attribute("src")
        if not src:
            return None
        if src.startswith("data:image/"):
            _, b64 = src.split(",", 1)
            return base64.b64decode(b64)

        if src.startswith("blob:"):
            try:
                data_url = await page.evaluate(
                    """async (blobUrl) => {
                        const res = await fetch(blobUrl);
                        const blob = await res.blob();
                        return await new Promise((resolve, reject) => {
                            const reader = new FileReader();
                            reader.onloadend = () => resolve(reader.result);
                            reader.onerror = reject;
                            reader.readAsDataURL(blob);
                        });
                    }""",
                    src,
                )
                if isinstance(data_url, str) and data_url.startswith("data:image/"):
                    _, b64 = data_url.split(",", 1)
                    raw = base64.b64decode(b64)
                    if len(raw) > 4096:
                        return raw
            except Exception as exc:
                logger.warning("Blob fetch extraction failed for %s: %s", src[:80], exc)

        try:
            resp = await page.request.get(src, timeout=30000)
            if resp.ok:
                data = await resp.body()
                if len(data) > 4096:
                    return data
        except Exception as exc:
            logger.warning("Direct Playwright request.get failed for %s: %s", src[:80], exc)

        # Canvas fallback for blob: or CORS-restricted images already painted in DOM
        try:
            data_url = await img_locator.evaluate(
                """(img) => {
                    const c = document.createElement('canvas');
                    c.width = img.naturalWidth || img.width;
                    c.height = img.naturalHeight || img.height;
                    const ctx = c.getContext('2d');
                    ctx.drawImage(img, 0, 0);
                    return c.toDataURL('image/png');
                }"""
            )
            if isinstance(data_url, str) and data_url.startswith("data:image/"):
                _, b64 = data_url.split(",", 1)
                return base64.b64decode(b64)
        except Exception as exc:
            logger.warning("Canvas extraction fallback failed: %s", exc)
        return None

    async def generate_image(self, req: GenerateRequest) -> dict[str, Any]:
        async with self._lock:
            self._busy = True
            self._last_error = None
            try:
                page = await self._ensure_page()
                # Open a clean fresh chat so previous prompts don't bleed into the artwork
                await page.goto(f"{CHATGPT_BASE_URL}/", wait_until="domcontentloaded", timeout=40000)
                await asyncio.sleep(2.5)

                ok, state = await self._detect_auth_or_block(page, wait_ms=5000)
                self._session_state = state
                self._last_checked_at = time.time()
                if not ok:
                    raise RuntimeError(f"ChatGPT session unavailable ({state}). Sign in via Setup -> ChatGPT Image Worker.")

                composer = page.locator(
                    "div#prompt-textarea[contenteditable='true'], "
                    "div.ProseMirror[contenteditable='true'], "
                    "[role='textbox'][contenteditable='true'], "
                    "div[contenteditable='true'], "
                    "textarea[name='prompt-textarea']"
                ).locator("visible=true").first
                try:
                    await composer.wait_for(state="visible", timeout=15000)
                except Exception:
                    # Dismiss any first-run onboarding modal if present
                    try:
                        await page.keyboard.press("Escape")
                        await asyncio.sleep(0.5)
                    except Exception:
                        pass
                    await composer.wait_for(state="visible", timeout=10000)

                await composer.click()
                await asyncio.sleep(0.4)

                full_prompt = (
                    "Generate a single high-resolution 4:5 portrait image based strictly on this art direction. "
                    "Do NOT reply with text only; create the image directly.\n\n"
                    f"{req.prompt.strip()}"
                )
                try:
                    await composer.fill(full_prompt)
                except Exception:
                    await page.keyboard.insert_text(full_prompt)
                await asyncio.sleep(0.6)

                send_btn = page.locator(
                    "button[data-testid='send-button'], button[aria-label*='Send' i]"
                ).locator("visible=true").first
                if await send_btn.count() > 0:
                    await send_btn.click()
                else:
                    await page.keyboard.press("Enter")

                timeout_s = float(os.getenv("CHATGPT_GENERATION_WAIT_SECONDS", "180") or "180")
                deadline = time.monotonic() + timeout_s
                img_bytes: Optional[bytes] = None

                while time.monotonic() < deadline:
                    await asyncio.sleep(3.0)
                    # Check for rate limit / error banners
                    try:
                        body_low = (await page.inner_text("main"))[:3000].lower()
                        if any(
                            phrase in body_low
                            for phrase in (
                                "you've reached your image creation limit",
                                "limit for image generation",
                                "too many requests",
                            )
                        ):
                            raise RuntimeError("ChatGPT image generation rate limit reached on dedicated account.")
                    except RuntimeError:
                        raise
                    except Exception:
                        pass

                    # Wait until ChatGPT finishes streaming before grabbing final image
                    stop_btn = page.locator("button[data-testid='stop-button'], button[aria-label*='Stop' i]").locator("visible=true")
                    if await stop_btn.count() > 0:
                        continue

                    # Look for large generated images anywhere in main (current UI puts them under generated-image-preview)
                    candidates = page.locator(
                        "button[data-testid='generated-image-preview'] img, "
                        "main img[alt*='Generated image' i], "
                        "article[data-testid^='conversation-turn-'] img, "
                        "div[data-message-author-role='assistant'] img, "
                        "main img"
                    )
                    count = await candidates.count()
                    for idx in range(count - 1, -1, -1):
                        cand = candidates.nth(idx)
                        try:
                            box = await cand.bounding_box()
                            src = (await cand.get_attribute("src")) or ""
                            nat_w = await cand.evaluate("(im) => im.naturalWidth || 0")
                            if not box or box["width"] < 200 or box["height"] < 200 or nat_w < 256:
                                continue
                            if any(bad in src.lower() for bad in ("favicon", "avatar", "cdn.auth0.com")):
                                continue
                            extracted = await self._extract_image_bytes(page, cand)
                            if extracted and len(extracted) > 10000:
                                img_bytes = extracted
                                break
                        except Exception:
                            continue
                    if img_bytes is not None:
                        break

                if img_bytes is None:
                    raise RuntimeError("Timed out waiting for ChatGPT to render a downloadable image.")

                raw_out = Path(req.out_path)
                try:
                    raw_out.parent.mkdir(parents=True, exist_ok=True)
                    out_file = raw_out
                except OSError:
                    fallback_dir = PROFILE_DIR / "generated"
                    fallback_dir.mkdir(parents=True, exist_ok=True)
                    out_file = fallback_dir / raw_out.name

                buf = io.BytesIO()
                with Image.open(io.BytesIO(img_bytes)) as pil_img:
                    pil_img.convert("RGB").save(buf, format="PNG")
                png_bytes = buf.getvalue()
                out_file.write_bytes(png_bytes)

                conv_id = None
                m = re.search(r"/c/([a-zA-Z0-9-]+)", page.url or "")
                if m:
                    conv_id = m.group(1)

                self._session_state = "authenticated"
                self._last_checked_at = time.time()
                resp_payload: dict[str, Any] = {
                    "ok": True,
                    "out_path": str(out_file),
                    "bytes": len(png_bytes),
                    "provider_request_id": conv_id or page.url,
                }
                if req.return_base64:
                    resp_payload["image_base64"] = base64.b64encode(png_bytes).decode("ascii")
                return resp_payload
            except Exception as exc:
                self._last_error = str(exc)
                logger.error("ChatGPT image generation failed: %s", exc)
                raise
            finally:
                self._busy = False


browser_daemon = PersistentChatGPTBrowser()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await browser_daemon.start()
    try:
        yield
    finally:
        await browser_daemon.stop()


app = FastAPI(title="Zodiac ChatGPT Image Worker", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, Any]:
    return await browser_daemon.health()


@app.post("/session/check")
async def session_check() -> dict[str, Any]:
    return await browser_daemon.check_session()


@app.post("/session/cookies")
async def session_cookies(payload: CookiesRequest) -> dict[str, Any]:
    try:
        return await browser_daemon.import_cookies(payload.cookies_json)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/session/reset")
async def session_reset() -> dict[str, Any]:
    return await browser_daemon.reset_session()


@app.post("/session/open")
async def session_open() -> dict[str, Any]:
    return await browser_daemon.open_browser_window()


@app.post("/session/login")
async def session_login(payload: LoginCredentialsRequest) -> dict[str, Any]:
    try:
        return await browser_daemon.login_with_credentials(payload.email, payload.password)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/session/login-code")
async def session_login_code(payload: LoginCodeRequest) -> dict[str, Any]:
    try:
        return await browser_daemon.submit_login_code(payload.code)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/generate")
async def generate(payload: GenerateRequest) -> dict[str, Any]:
    try:
        return await browser_daemon.generate_image(payload)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

