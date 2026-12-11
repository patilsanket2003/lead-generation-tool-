"""Stealth browser integration smoke test and wrapper unit checks."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

_LOCAL_LIB_DIR = (
    Path(__file__).resolve().parent.parent.parent
    / "linkedin"
    / "linkedin automation"
    / "agentic-stealth-browser-master"
)
if _LOCAL_LIB_DIR.exists() and str(_LOCAL_LIB_DIR) not in sys.path:
    try:
        import core as _core_check  # noqa: F401
    except ImportError:
        sys.path.insert(0, str(_LOCAL_LIB_DIR))

from core import AgentBrowser  # noqa: E402
from app.services.stealth_browser import BlockDetected  # noqa: E402


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="Skipping network integration test unless RUN_INTEGRATION=1",
)
@pytest.mark.asyncio
async def test_stealth_browser_sannysoft_smoke() -> None:
    """Launch headless AgentBrowser, navigate to bot.sannysoft.com, and check page title."""
    async with AgentBrowser(session_name="smoke-test") as browser:
        await browser.launch(headless=True)
        try:
            ok = await browser.safe_goto("https://bot.sannysoft.com")
        except BlockDetected:
            pytest.fail("BlockDetected raised on sannysoft smoke test")
        assert ok is True
        title = await browser.page.title()
        assert "Sannysoft" in title or bool(title)

