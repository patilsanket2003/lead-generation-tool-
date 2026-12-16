"""Tests for Zodiac poster skill composition, sticky image gate, ChatGPT provider abstraction, and publisher guards."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from PIL import Image

from app.services import command_router, image_providers
from app.tasks import image_gen, publisher
from skills_poster import poster_builder


def test_archetype_rotation_and_prompt_guardrails() -> None:
    chosen = poster_builder.choose_next_archetype(
        preferred="ink_smoke",
        recent_archetypes=["ink_smoke", "duotone_night"],
    )
    assert chosen != "ink_smoke"
    assert chosen != "duotone_night"

    prompt = poster_builder.build_art_prompt("duotone_night", "hands dissolving into glowing code")
    lower = prompt.lower()
    assert "absolutely no text, letters, numbers, logos" in lower
    assert "zero typography" in lower
    assert "lower 45%" in lower


def test_poster_spec_normalizes_and_never_invents_facts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEFAULT_JOB_APPLY_CTA", raising=False)
    spec = poster_builder.build_poster_spec(
        {
            "kicker": "WE ARE HIRING NOW TODAY",
            "title": "Senior Java Spring Boot Microservices Developer",
            "tagline": "Build resilient distributed systems that outlive every sprint cycle easily",
            "details": [
                ["EXPERIENCE", "4-7 YEARS"],
                ["LOCATION", "PUNE HYBRID"],
                ["OPENINGS", "03 POSITIONS"],
                ["SHIFT", "DAY SHIFT"],
                ["EXTRA", "IGNORED FIFTH"],
            ],
            "apply": "",
        },
        archetype_key="spec_sheet",
        draft_id=42,
    )
    assert len(spec["title"].split()) <= 4
    assert len(spec["tagline"].split()) <= 9
    assert len(spec["details"]) == 4
    assert spec["apply"] == "Comment or DM to apply"
    assert spec["layout"] == "spec"
    assert spec["header_right"].startswith("REQ #42 /")


def test_compose_poster_produces_1080x1350_with_logo(tmp_path: Path) -> None:
    bg_path = tmp_path / "bg.png"
    out_path = tmp_path / "poster.png"
    Image.new("RGB", (1080, 1350), (18, 6, 10)).save(bg_path)

    spec = poster_builder.build_poster_spec(
        {
            "kicker": "WE ARE HIRING",
            "title": "JAVA DEVELOPER",
            "tagline": "Build systems that outlive the sprint.",
            "details": [["EXPERIENCE", "4-7 YRS"], ["LOCATION", "PUNE"], ["OPENINGS", "03"]],
            "apply": "Comment JAVA or DM",
        },
        archetype_key="ink_smoke",
        draft_id=9,
    )
    ok, report = poster_builder.compose_poster_image(spec, bg_path, out_path)
    assert ok is True
    assert report.get("errors") == []
    assert out_path.exists()
    with Image.open(out_path) as im:
        assert im.size == (1080, 1350)
    assert (report.get("logo_box") or [0, 0, 0, 0])[2] > 0


def test_validate_candidate_image_rejects_tiny_file(tmp_path: Path) -> None:
    tiny = tmp_path / "tiny.png"
    tiny.write_bytes(b"abc")
    with pytest.raises(RuntimeError, match="abnormally small"):
        image_providers.validate_candidate_image(tiny)


def test_command_router_images_toggle_and_blocks_pending_image(monkeypatch: pytest.MonkeyPatch) -> None:
    replies: list[str] = []

    async def fake_respond(txt: str, _did) -> None:
        replies.append(txt)

    with patch.object(command_router, "write_audit_log_async", new_callable=AsyncMock), patch.object(
        command_router, "set_feature_flag"
    ) as mock_set_flag, patch.object(
        command_router, "get_active_image_provider", return_value="chatgpt_browser"
    ):
        asyncio.run(command_router.route_bot_command("/images on", channel="telegram", respond=fake_respond))
        mock_set_flag.assert_called_with("ENABLE_POST_IMAGES", True)
        assert "now ON" in replies[-1]

        asyncio.run(command_router.route_bot_command("/images off", channel="whatsapp", respond=fake_respond))
        mock_set_flag.assert_called_with("ENABLE_POST_IMAGES", False)
        assert "now OFF" in replies[-1]

    with patch.object(
        command_router,
        "get_post_draft",
        new_callable=AsyncMock,
        return_value={"id": 12, "with_image": True, "status": "generating_image", "image_status": "queued"},
    ):
        msg = asyncio.run(command_router.approve_and_enqueue_draft(12))
        assert "still generating" in msg


def test_publisher_refuses_to_drop_missing_poster_image() -> None:
    fake_session = MagicMock()
    fake_session.__enter__.return_value = fake_session
    fake_session.__exit__.return_value = None
    fake_session.execute.return_value.mappings.return_value.first.return_value = {
        "id": 15,
        "status": "approved",
        "approved_at": "2026-12-16T10:00:00Z",
        "approved_text": "Hiring Python Engineer in Pune.",
        "with_image": True,
        "image_path": "/nonexistent/poster_15.png",
    }

    with patch.object(publisher, "get_sync_session", return_value=fake_session), patch.object(
        publisher, "write_audit_log_sync"
    ):
        res = publisher.publish_linkedin_post(15)
        assert res["status"] == "blocked_missing_image"


def test_image_gen_task_completes_state_machine_and_composes_poster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(image_gen, "CANDIDATES_DIR", tmp_path / "candidates")
    fake_session = MagicMock()
    fake_session.__enter__.return_value = fake_session
    fake_session.__exit__.return_value = None

    spec = poster_builder.build_poster_spec(
        {
            "kicker": "WE ARE HIRING",
            "title": "REACT ENGINEER",
            "tagline": "Craft fast interfaces users love.",
            "details": [["LOCATION", "PUNE"], ["EXP", "3-5 YRS"]],
            "apply": "Comment REACT",
        },
        archetype_key="ink_smoke",
        draft_id=21,
    )
    fake_session.execute.return_value.mappings.return_value.first.return_value = {
        "id": 99,
        "draft_id": 21,
        "provider_name": "chatgpt_browser",
        "idempotency_key": "idem-99",
        "status": "QUEUED",
        "input_snapshot": {
            "archetype": "ink_smoke",
            "role_visual_idea": "glowing cursor and geometric waves",
            "art_prompt": poster_builder.build_art_prompt("ink_smoke", "glowing cursor"),
            "poster_spec": spec,
        },
    }

    class FakeProvider:
        provider_name = "chatgpt_browser"

        def generate(self, art_prompt: str, out_path: Path, **_kw):
            out_path.parent.mkdir(parents=True, exist_ok=True)
            Image.new("RGB", (1080, 1350), (20, 8, 12)).save(out_path)
            return image_providers.ProviderResult(
                provider_name="chatgpt_browser",
                image_path=out_path,
                provider_request_id="conv-abc",
            )

    with patch.object(image_gen, "is_image_provider_enabled", return_value=True), patch.object(
        image_gen, "get_sync_session", return_value=fake_session
    ), patch.object(image_gen, "get_image_provider", return_value=FakeProvider()), patch.object(
        image_gen, "check_and_consume_image_quota"
    ), patch.object(image_gen, "record_provider_outcome"), patch.object(
        image_gen, "write_audit_log_sync"
    ), patch.object(image_gen, "_notify_poster_ready_sync") as mock_notify:
        res = image_gen.generate_poster_for_draft(21, 99)

    assert res["status"] == "reviewing"
    assert Path(res["image_path"]).exists()
    mock_notify.assert_called_once_with(21, ok=True)


def test_image_gen_task_archives_when_provider_disabled(tmp_path: Path) -> None:
    fake_session = MagicMock()
    fake_session.__enter__.return_value = fake_session
    fake_session.__exit__.return_value = None

    with patch.object(image_gen, "is_image_provider_enabled", return_value=False), patch.object(
        image_gen, "get_sync_session", return_value=fake_session
    ), patch.object(image_gen, "write_audit_log_sync"), patch.object(
        image_gen, "_notify_poster_ready_sync"
    ) as mock_notify:
        res = image_gen.generate_poster_for_draft(22, 100)

    assert res["status"] == "provider_disabled"
    mock_notify.assert_called_once()
    assert mock_notify.call_args.kwargs.get("ok") is False
    assert "disabled" in (mock_notify.call_args.kwargs.get("error") or "")


def test_plan_and_humanize_respects_sticky_image_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services import post_studio

    monkeypatch.setenv("LINKEDIN_MEMORY_DIR", str(tmp_path / "mem"))

    plan_json = json.dumps(
        {
            "pillar": "job_opening",
            "hooks": [{"formula_code": "F7", "formula_name": "Direct", "hook_line": "Pune needs 3 Java engineers.", "angle": "Direct"}],
            "recommended_hook_index": 0,
            "draft_post": "Pune needs 3 Java engineers.\n\n4-7 yrs Spring Boot, hybrid.\n\nComment JAVA to apply.",
        }
    )
    spec_json = json.dumps(
        {
            "kicker": "WE ARE HIRING",
            "title": "JAVA DEVELOPER",
            "tagline": "Build resilient services in Pune.",
            "details": [["LOCATION", "PUNE"], ["EXP", "4-7 YRS"]],
            "apply": "Comment JAVA",
            "role_visual_idea": "hands dissolving into glowing code",
            "preferred_archetype": "duotone_night",
        }
    )

    fake_session = MagicMock()
    fake_session.__aenter__ = AsyncMock(return_value=fake_session)
    fake_session.__aexit__ = AsyncMock(return_value=None)
    insert_res = MagicMock()
    insert_res.mappings.return_value.first.return_value = {
        "id": 31,
        "source_channel": "web",
        "user_prompt": "Hiring 3 Java Devs in Pune 4-7 yrs",
        "pillar": "job_opening",
        "goal": "comments",
        "status": "generating_image",
        "with_image": True,
        "image_status": "queued",
        "draft_text": "Pune needs 3 Java engineers.",
    }
    fake_session.execute = AsyncMock(return_value=insert_res)

    with patch.object(post_studio, "is_feature_enabled", return_value=True), patch.object(
        post_studio, "is_image_provider_enabled", return_value=True
    ), patch.object(post_studio, "_load_recent_hooks", return_value=[]), patch.object(
        post_studio, "_load_recent_archetypes", new_callable=AsyncMock, return_value=[]
    ), patch.object(
        post_studio,
        "call_llm",
        new_callable=AsyncMock,
        side_effect=[plan_json, "Pune needs 3 Java engineers.\n\nComment JAVA to apply.", spec_json],
    ), patch.object(
        post_studio, "run_qa_gate", new_callable=AsyncMock, return_value={"ready_for_approval": True, "blockers": [], "warnings": []}
    ), patch.object(
        post_studio, "get_async_session", return_value=fake_session
    ), patch.object(
        post_studio, "_enqueue_image_job_for_draft", new_callable=AsyncMock
    ) as mock_enqueue, patch.object(
        post_studio, "get_post_draft", new_callable=AsyncMock, return_value={"id": 31, "status": "generating_image", "with_image": True}
    ):
        draft = asyncio.run(post_studio.plan_and_humanize_post("Hiring 3 Java Devs in Pune 4-7 yrs"))

    assert draft["status"] == "generating_image"
    mock_enqueue.assert_awaited_once()

