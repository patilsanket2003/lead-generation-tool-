"""Tests for HR Post Studio QA gate, Harness Memory, Telegram command auth, and publisher safety."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.services import post_studio, telegram_bot
from app.tasks import publisher
from skills_linkedin.lib import grounding, memory


def test_harness_memory_explicit_yes_invariant(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mem_root = tmp_path / "linkedin-memory"
    monkeypatch.setenv("LINKEDIN_MEMORY_DIR", str(mem_root))

    root = post_studio.get_memory_root()
    pid = memory.propose(
        root,
        rule="Keep opening hook under 18 words with location first.",
        severity="mild",
        source="edit",
        observed="Author shortened hook.",
    )
    assert any(p["id"] == pid for p in memory.pending(root))

    with pytest.raises(ValueError):
        memory.approve(root, [pid], "maybe later")

    written = memory.approve(root, [pid], "yes")
    assert len(written) == 1
    assert any(r["id"] == written[0] for r in memory.rubric_rules(root, status="active"))

    saved_path = memory.add_gold(root, "Pune Java role: 4-7 yrs Spring Boot.\n\nComment JAVA to apply.", source="approved")
    assert saved_path is not None
    assert len(memory.gold_posts(root)) == 1


def test_qa_gate_catches_blockers_and_ai_tells(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LINKEDIN_MEMORY_DIR", str(tmp_path / "mem"))
    monkeypatch.setenv("OPENAI_API_KEY", "")

    bad_text = (
        "Are you looking for a game-changer role?\n\n"
        "Apply at https://example.com/apply [MY TAKE]\n\n"
        "#hiring #jobs #java #pune"
    )
    res = asyncio.run(post_studio.run_qa_gate(bad_text, pillar="job_opening", source_brief="Java role Pune"))
    assert res["ready_for_approval"] is False
    assert any("[MY TAKE]" in b for b in res["blockers"])
    assert any("external URL" in w for w in res["warnings"])
    assert any("hashtags" in w for w in res["warnings"])
    assert any("game-changer" in w for w in res["warnings"])
    assert grounding.hooks_distinct(["Pune needs 3 Java devs", "Mumbai BPO hiring 20"])[0] is True


def test_telegram_bot_rejects_unauthorized_chat(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "dummy-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "999111")

    with patch.object(telegram_bot, "send_reply", new_callable=AsyncMock) as mock_send:
        asyncio.run(
            telegram_bot.handle_telegram_update(
                {"update_id": 1, "message": {"chat": {"id": 123456}, "text": "/pause"}}
            )
        )
        mock_send.assert_not_called()

        with patch.object(telegram_bot, "set_feature_flag") as mock_flag, patch.object(
            telegram_bot, "write_audit_log_async", new_callable=AsyncMock
        ):
            asyncio.run(
                telegram_bot.handle_telegram_update(
                    {"update_id": 2, "message": {"chat": {"id": 999111}, "text": "/pause"}}
                )
            )
            mock_flag.assert_any_call("ENABLE_LINKEDIN_POSTING", False)
            mock_send.assert_called_once()


def test_publisher_blocks_unapproved_and_respects_safe_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_session = MagicMock()
    fake_session.__enter__.return_value = fake_session
    fake_session.__exit__.return_value = None
    fake_session.execute.return_value.mappings.return_value.first.return_value = {
        "id": 7,
        "status": "awaiting_approval",
        "approved_at": None,
        "approved_text": "Test post",
    }

    with patch.object(publisher, "get_sync_session", return_value=fake_session), patch.object(
        publisher, "write_audit_log_sync"
    ):
        out = publisher.publish_linkedin_post(7)
        assert out["status"] == "blocked_unapproved"

    fake_session.execute.return_value.mappings.return_value.first.return_value = {
        "id": 8,
        "status": "approved",
        "approved_at": "2026-12-15T10:00:00Z",
        "approved_text": "Hiring Senior Java Developer in Pune.",
    }
    monkeypatch.setenv("ENABLE_LINKEDIN_POSTING", "false")
    with patch.object(publisher, "get_sync_session", return_value=fake_session), patch.object(
        publisher, "is_feature_enabled", return_value=False
    ), patch.object(publisher, "write_audit_log_sync"):
        out2 = publisher.publish_linkedin_post(8)
        assert out2["status"] == "safe_mode"

