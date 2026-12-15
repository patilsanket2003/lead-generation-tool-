"""Wrapper around agentic-stealth-browser with warm-up checks and block alerting."""

from __future__ import annotations

import logging
import os
import sys
from datetime import date
from pathlib import Path
from typing import Any, Optional
from urllib.parse import unquote, urlparse

import yaml
from dotenv import load_dotenv
from sqlalchemy import text

from app.models import get_sync_session, write_audit_log_async
from app.services.telegram_client import send_text_alert

load_dotenv()

logger = logging.getLogger(__name__)

# Support local workspace copy of agentic-stealth-browser when running outside Docker
# without a global pip install.
_LOCAL_LIB_DIR = (
    Path(__file__).resolve().parent.parent.parent.parent
    / "linkedin"
    / "linkedin automation"
    / "agentic-stealth-browser-master"
)
if _LOCAL_LIB_DIR.exists() and str(_LOCAL_LIB_DIR) not in sys.path:
    try:
        import core as _core_check  # noqa: F401
    except ImportError:
        sys.path.insert(0, str(_LOCAL_LIB_DIR))

from core import AgentBrowser, BlockDetectedError  # noqa: E402
from proxy.proxy_manager import ProxyConfig  # noqa: E402

BlockDetected = BlockDetectedError

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
RATE_LIMITS_PATH = PROJECT_ROOT / "config" / "rate_limits.yaml"
SESSIONS_COOKIE_DIR = PROJECT_ROOT / ".sessions"


class WarmupIncomplete(RuntimeError):
    """Raised when an account exceeds the allowed daily limit for its warm-up day."""


def _load_warmup_schedule() -> dict[int, dict[str, int]]:
    if not RATE_LIMITS_PATH.exists():
        return {}
    data = yaml.safe_load(RATE_LIMITS_PATH.read_text(encoding="utf-8")) or {}
    raw_schedule = data.get("warmup_schedule", {})
    return {int(day): {str(k): int(v) for k, v in limits.items()} for day, limits in raw_schedule.items()}


def check_warmup(identity_name: str, action_type: str) -> dict[str, Any]:
    """Query account_health.warmup_day and raise WarmupIncomplete if daily limit is exceeded."""
    action_column_map = {
        "comment": "comments_sent",
        "connect": "connects_sent",
        "dm": "dms_sent",
        "post": "posts_sent",
    }
    if action_type not in action_column_map:
        raise ValueError(f"Unsupported action_type for warm-up check: {action_type}")

    today = date.today()
    with get_sync_session() as session:
        row = session.execute(
            text(
                "SELECT warmup_day, comments_sent, connects_sent, dms_sent "
                "FROM account_health "
                "WHERE identity_name = :identity_name AND date = :today"
            ),
            {"identity_name": identity_name, "today": today},
        ).mappings().first()

        if row is None:
            latest = session.execute(
                text(
                    "SELECT warmup_day FROM account_health "
                    "WHERE identity_name = :identity_name "
                    "ORDER BY date DESC LIMIT 1"
                ),
                {"identity_name": identity_name},
            ).mappings().first()
            warmup_day = int(latest["warmup_day"]) if latest else 1
            sent_count = 0
        else:
            warmup_day = int(row["warmup_day"])
            sent_count = int(row[action_column_map[action_type]])

    schedule = _load_warmup_schedule()
    effective_day = min(max(1, warmup_day), 14)
    day_limits = schedule.get(effective_day)
    if day_limits is None:
        # Fallback 14-day graduated ramp-up if rate_limits.yaml lacks an entry
        default_limit = max(1, effective_day) if action_type != "dm" else max(0, effective_day - 2)
    else:
        default_limit = day_limits.get(action_type, 0)

    if warmup_day < 14 and sent_count >= default_limit:
        raise WarmupIncomplete(
            f"Identity '{identity_name}' on warmup_day={warmup_day} reached "
            f"{action_type} limit ({sent_count}/{default_limit})."
        )

    return {
        "identity_name": identity_name,
        "warmup_day": warmup_day,
        "action_type": action_type,
        "sent_today": sent_count,
        "limit": default_limit,
    }


def _parse_proxy_url(proxy_url: str) -> dict[str, str]:
    parsed = urlparse(proxy_url)
    if not parsed.hostname or not parsed.port:
        raise ValueError(f"Invalid PROXY_URL format: {proxy_url!r}")
    scheme = parsed.scheme or "http"
    proxy_dict: dict[str, str] = {"server": f"{scheme}://{parsed.hostname}:{parsed.port}"}
    if parsed.username:
        proxy_dict["username"] = unquote(parsed.username)
    if parsed.password:
        proxy_dict["password"] = unquote(parsed.password)
    return proxy_dict


class StealthBrowser:
    """Async wrapper around AgentBrowser for session management, navigation, and actions."""

    def __init__(self) -> None:
        self.browser: Optional[AgentBrowser] = None
        self.session_name: Optional[str] = None

    async def __aenter__(self) -> "StealthBrowser":
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close_session()

    async def launch_session(
        self,
        session_name: str,
        proxy_url: Optional[str] = None,
        load_saved_cookies: bool = True,
    ) -> AgentBrowser:
        """Create an AgentBrowser session, wire PROXY_URL if set, and launch headless Chromium."""
        self.session_name = session_name
        resolved_proxy = (proxy_url if proxy_url is not None else os.getenv("PROXY_URL", "")).strip()

        browser = AgentBrowser(session_name=session_name)
        launch_options: dict[str, Any] = {}

        if resolved_proxy:
            proxy_dict = _parse_proxy_url(resolved_proxy)
            parsed = urlparse(resolved_proxy)
            browser.proxy_manager.current_config = ProxyConfig(
                provider="selfhosted",
                host=parsed.hostname or "",
                port=parsed.port or 80,
                username=unquote(parsed.username or ""),
                password=unquote(parsed.password or ""),
                session_name=session_name,
            )
            launch_options["proxy"] = proxy_dict
        else:
            logger.warning(
                "PROXY_URL is empty; launching stealth browser without a residential proxy "
                "(acceptable for local testing only; do not run from a datacenter IP in production)."
            )

        headless_env = os.getenv("STEALTH_HEADLESS", "true").strip().lower()
        headless = headless_env not in {"0", "false", "no"}

        await browser.launch(
            headless=headless,
            launch_options=launch_options or None,
        )
        cookie_file = SESSIONS_COOKIE_DIR / f"{session_name}.cookies.json"
        if load_saved_cookies and cookie_file.exists():
            await browser.load_cookies_from_file(str(cookie_file))
            logger.info("Loaded saved cookies for session '%s' from %s", session_name, cookie_file)
        self.browser = browser
        return browser

    async def _handle_block_detected(self, url: str, error: Exception) -> None:
        logger.critical("BlockDetected during navigation to %s: %s", url, error)
        await write_audit_log_async(
            level="CRITICAL",
            service="stealth_browser",
            message=f"BlockDetected navigating to {url}: {error}",
            meta={"url": url, "session_name": self.session_name},
        )
        try:
            await send_text_alert(
                f"CRITICAL: LinkedIn/browser block detected on session '{self.session_name}' "
                f"at {url}. Automation paused; human intervention required."
            )
        except Exception as tg_exc:
            logger.error("Failed to send Telegram block alert: %s", tg_exc)

    async def navigate_to(self, url: str) -> bool:
        """Navigate via browser.safe_goto(url). Never retries on BlockDetected."""
        if self.browser is None:
            raise RuntimeError("StealthBrowser session not launched; call launch_session() first.")

        try:
            ok = await self.browser.safe_goto(url)
        except (BlockDetectedError, BlockDetected) as exc:
            await self._handle_block_detected(url, exc)
            raise BlockDetected(
                block_type=getattr(exc, "block_type", "detected"),
                platform=getattr(exc, "platform", "linkedin"),
                details={"url": url, "error": str(exc)},
            ) from exc

        if not ok:
            current_url = getattr(self.browser.page, "url", "") if self.browser.page else ""
            if any(token in current_url.lower() for token in ("checkpoint", "challenge", "captcha")):
                exc = BlockDetected(
                    block_type="challenge_redirect",
                    platform="linkedin",
                    details={"url": url, "landed_url": current_url},
                )
                await self._handle_block_detected(url, exc)
                raise exc
            raise RuntimeError(
                f"Navigation failed for {url} (current_url={current_url!r}). "
                "Your LinkedIn session may have expired — please sign in again under Setup."
            )

        return bool(ok)

    async def click_element(self, selector: str) -> None:
        """Click an element on the current page. Caller enforces the 60-180s inter-action delay."""
        if self.browser is None or self.browser.page is None:
            raise RuntimeError("StealthBrowser page is not active.")
        await self.browser.page.click(selector)

    async def type_text(self, selector: str, text: str) -> None:
        """Fill text into an input/editor element on the current page."""
        if self.browser is None or self.browser.page is None:
            raise RuntimeError("StealthBrowser page is not active.")
        await self.browser.page.fill(selector, text)

    async def close_session(self) -> None:
        """Close the active AgentBrowser session."""
        if self.browser is not None:
            await self.browser.close()
            self.browser = None


_default_wrapper = StealthBrowser()


async def launch_session(session_name: str, proxy_url: Optional[str] = None) -> AgentBrowser:
    return await _default_wrapper.launch_session(session_name=session_name, proxy_url=proxy_url)


async def navigate_to(url: str) -> bool:
    return await _default_wrapper.navigate_to(url)


async def click_element(selector: str) -> None:
    await _default_wrapper.click_element(selector)


async def type_text(selector: str, text: str) -> None:
    await _default_wrapper.type_text(selector, text)


async def close_session() -> None:
    await _default_wrapper.close_session()


async def interactive_login(session_name: str, timeout_seconds: int = 300) -> Path:
    """Open a visible Chromium window so the operator can sign into LinkedIn and persist cookies."""
    import asyncio

    SESSIONS_COOKIE_DIR.mkdir(parents=True, exist_ok=True)
    cookie_file = SESSIONS_COOKIE_DIR / f"{session_name}.cookies.json"

    browser = AgentBrowser(session_name=session_name)
    launch_opts: dict[str, Any] = {}
    default_chrome = Path("/Applications/Google Chrome.app")
    if default_chrome.exists():
        launch_opts["channel"] = "chrome"
    await browser.launch(headless=False, headed=True, launch_options=launch_opts or None)
    try:
        await browser.page.goto("https://www.linkedin.com/login", wait_until="domcontentloaded")
        deadline = asyncio.get_event_loop().time() + timeout_seconds
        while asyncio.get_event_loop().time() < deadline:
            current_url = (browser.page.url or "").lower()
            if any(path in current_url for path in ("/feed", "/mynetwork", "/in/", "/messaging")):
                break
            await asyncio.sleep(2)
        else:
            raise TimeoutError(f"Timed out after {timeout_seconds}s waiting for LinkedIn login.")

        await browser.save_cookies_to_file(str(cookie_file))
        return cookie_file
    finally:
        await browser.close()


if __name__ == "__main__":
    import argparse
    import asyncio

    parser = argparse.ArgumentParser(description="Stealth browser session utility")
    parser.add_argument("--login", action="store_true", help="Open headed LinkedIn login and save cookies")
    parser.add_argument(
        "--identity",
        default=os.getenv("STEALTH_IDENTITY_NAME", "bd-bot-1").strip() or "bd-bot-1",
        help="Identity/session name",
    )
    parser.add_argument("--timeout", type=int, default=300, help="Login wait timeout in seconds")
    args = parser.parse_args()

    if args.login:
        saved = asyncio.run(interactive_login(args.identity, timeout_seconds=args.timeout))
        print(f"Saved LinkedIn session cookies to: {saved}")

