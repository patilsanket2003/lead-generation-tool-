"""AI Post Studio service: HR consultancy planning, Humanizer V3, QA decision gate, and Harness Memory."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import re
from pathlib import Path
from typing import Any, Optional

import httpx
from dotenv import load_dotenv
from sqlalchemy import text

from app.models import (
    get_async_session,
    get_sync_session,
    is_feature_enabled,
    write_audit_log_async,
)
from app.services.image_providers import get_active_image_provider, is_image_provider_enabled
from app.services.llm_client import call_llm, load_prompt
from skills_linkedin.lib import grounding, memory, voice_stats
from skills_poster.poster_builder import build_art_prompt, build_poster_spec, choose_next_archetype

load_dotenv()

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_MEMORY_ROOT = PROJECT_ROOT / ".sessions" / "linkedin-memory"

_AI_TELL_PHRASES = (
    "delve",
    "game-changer",
    "game changer",
    "deep dive",
    "leverage",
    "landscape",
    "streamline",
    "elevate",
    "empower",
    "holistic",
    "comprehensive",
    "let that sink in",
    "in today's fast-paced world",
    "the result?",
    "plot twist:",
    "stop scrolling",
)


def get_memory_root() -> Path:
    """Resolve and initialize persistent Harness Memory outside the code bundle."""
    env_dir = os.getenv("LINKEDIN_MEMORY_DIR", "").strip()
    root = Path(env_dir).expanduser() if env_dir else DEFAULT_MEMORY_ROOT
    if not root.exists() or not any(root.iterdir()):
        root.parent.mkdir(parents=True, exist_ok=True)
        try:
            memory.init(root)
        except FileExistsError:
            pass
    _ensure_default_hr_files(root)
    return root


def _ensure_default_hr_files(root: Path) -> None:
    vp = root / "voice-profile.md"
    if not vp.exists():
        vp.write_text(
            "# Voice & Brand Profile — Zodiac HR Consultants\n"
            "- filled: yes\n"
            "- brand: Zodiac HR Consultants\n"
            "- tone: Direct, practical, trustworthy recruitment partner in India\n"
            "- cta_style: Invite candidates or hiring managers to comment or DM (no external URLs in post body)\n"
            "- formatting: Short 1-2 line paragraphs, blank lines between ideas, max 2 hashtags at end\n",
            encoding="utf-8",
        )
    sb = root / "story-bank.md"
    if not sb.exists():
        sb.write_text(
            "# Story Bank — Zodiac HR Consultants\n"
            "- filled: yes\n"
            "- focus: Daily hiring openings across IT, Engineering, BPO, Operations, Sales & Leadership in India\n"
            "- note: Add real client placement wins, hiring turnaround numbers, and team milestones here.\n",
            encoding="utf-8",
        )


def _extract_json_obj(raw: str) -> dict[str, Any]:
    cleaned = raw.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start >= 0 and end > start:
        cleaned = cleaned[start : end + 1]
    return json.loads(cleaned)


def _load_recent_hooks(limit: int = 7) -> list[str]:
    try:
        with get_sync_session() as session:
            rows = session.execute(
                text(
                    "SELECT COALESCE(chosen_hook, SUBSTRING(COALESCE(approved_text, draft_text, ''), 1, 140)) AS hook "
                    "FROM post_drafts "
                    "WHERE status IN ('awaiting_approval', 'approved', 'published') "
                    "ORDER BY id DESC LIMIT :limit"
                ),
                {"limit": limit},
            ).mappings().all()
            return [str(r["hook"]).strip() for r in rows if r.get("hook")]
    except Exception:
        return []


def _format_memory_context(root: Path) -> tuple[str, str, str]:
    rules = memory.rubric_rules(root, status="active")
    rubric_lines = [
        f"- [{r.get('id')}] ({r.get('severity', 'mild')}): {r.get('rule', '')}"
        for r in rules
    ]
    rubric_str = "\n".join(rubric_lines) if rubric_lines else "(No custom rubric rules approved yet.)"

    golds = memory.gold_posts(root, limit=4)
    gold_blocks = [f"Example {i + 1}:\n{g[:700]}" for i, g in enumerate(golds)]
    memory_ctx = f"Active Rubric Rules:\n{rubric_str}\n\nRecent Approved Gold Posts:\n" + (
        "\n\n".join(gold_blocks) if gold_blocks else "(None saved yet.)"
    )

    vp_path = memory.voice_profile_path(root)
    sb_path = memory.story_bank_path(root)
    vp_txt = vp_path.read_text(encoding="utf-8") if vp_path.is_file() else ""
    sb_txt = sb_path.read_text(encoding="utf-8") if sb_path.is_file() else ""
    author_ctx = f"{vp_txt.strip()}\n\n{sb_txt.strip()}".strip()
    return rubric_str, memory_ctx, author_ctx


async def _run_pplx_decision_gate(draft_text: str, pillar: str) -> Optional[dict[str, Any]]:
    """Run OpenRouter perplexity/pplx-decider-v1.3:free QA gate when using OpenRouter."""
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    base_url = os.getenv("LLM_BASE_URL", "").strip().lower()
    if not api_key or "openrouter.ai" not in base_url:
        return None

    payload = {
        "model": "perplexity/pplx-decider-v1.3:free",
        "state": [
            f"Target pillar: {pillar}\n\nLinkedIn post draft:\n{draft_text}",
        ],
        "questions": {
            "safe_for_linkedin": {
                "type": "noul",
                "instructions": "Is this post free of spammy external links, clickbait caps, and obvious bot repetition?",
                "criteria": {
                    "true": "Clean, professional LinkedIn post safe to publish",
                    "false": "Contains spammy phrasing, excessive hashtags, or suspicious link-dumping",
                },
            },
            "tone": {
                "type": "choice",
                "instructions": "How does this LinkedIn draft read?",
                "criteria": {
                    "human_recruiter": "Sounds like a real HR consultant or founder",
                    "generic_ai": "Reads like template AI marketing copy",
                    "spam": "Reads like automated mass spam",
                },
            },
            "readiness": {
                "type": "score",
                "instructions": "How ready is this draft for human sign-off?",
                "criteria": ["Needs rewrite", "Good with minor edits", "Ready to publish"],
            },
        },
    }
    try:
        async with httpx.AsyncClient(timeout=14.0) as client:
            resp = await client.post(
                "https://openrouter.ai/api/v1/decisions",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                    "HTTP-Referer": "http://localhost:8000",
                    "X-OpenRouter-Title": "BD Agent Post Studio",
                },
                json=payload,
            )
            if resp.status_code != 200:
                logger.info("pplx-decider skipped (HTTP %s)", resp.status_code)
                return None
            return resp.json().get("answers")
    except Exception as exc:
        logger.info("pplx-decider gate skipped: %s", exc)
        return None


async def run_qa_gate(draft_text: str, pillar: str = "job_opening", source_brief: str = "") -> dict[str, Any]:
    """Run deterministic LinkedIn hygiene checks, voice_stats comparison, and optional pplx-decider QA."""
    root = get_memory_root()
    text_clean = (draft_text or "").strip()
    lower = text_clean.lower()

    blockers: list[str] = []
    warnings: list[str] = []

    my_take_count = grounding.my_take_slots(text_clean)
    if my_take_count > 0:
        blockers.append(f"{my_take_count} unresolved [MY TAKE] placeholder(s) remaining.")

    if len(text_clean) > 3000:
        blockers.append(f"Exceeds LinkedIn 3,000-char limit ({len(text_clean)} chars).")

    if re.search(r"https?://\S+", text_clean, re.I):
        warnings.append("Contains an external URL in post body (move links to first comment for better reach).")

    hashtags = re.findall(r"(?<!\w)#[A-Za-z0-9_]+", text_clean)
    if len(hashtags) > 3:
        warnings.append(f"{len(hashtags)} hashtags found (keep 0-2 for 2026 LinkedIn reach).")

    first_line = next((ln.strip() for ln in text_clean.splitlines() if ln.strip()), "")
    if first_line.endswith("?"):
        warnings.append("First line ends with a question (statement or concrete detail hooks stronger).")
    if len(first_line) > 210:
        warnings.append(f"First line is {len(first_line)} chars (may clip before '...see more').")

    ai_hits = [p for p in _AI_TELL_PHRASES if p in lower]
    if ai_hits:
        warnings.append("AI-tell phrases detected: " + ", ".join(ai_hits))

    if source_brief.strip():
        bad_quotes = grounding.unverified_quotes(text_clean, source_brief)
        if bad_quotes:
            warnings.append(f"Quoted text not verbatim from brief: {bad_quotes[0][:60]}")

    metrics = voice_stats.stats(text_clean)
    if metrics.get("em_dash_per_100_words", 0) > 1.5:
        warnings.append("High em-dash density (>1 per 100 words).")

    gold_cmp = voice_stats.compare(memory.gold_posts(root, limit=6), text_clean)
    decider = await _run_pplx_decision_gate(text_clean, pillar)

    if decider:
        safe_prob = float(decider.get("safe_for_linkedin", {}).get("noul", 1.0))
        if safe_prob < 0.6:
            warnings.append(f"Decision QA flagged LinkedIn safety score ({safe_prob:.2f}).")

    return {
        "ready_for_approval": len(blockers) == 0,
        "blockers": blockers,
        "warnings": warnings,
        "char_count": len(text_clean),
        "hashtags_count": len(hashtags),
        "metrics": metrics,
        "gold_comparison_flags": gold_cmp.get("flags", []),
        "decider": decider,
    }


async def _load_recent_archetypes(limit: int = 4) -> list[str]:
    try:
        async with get_async_session() as session:
            rows = (
                await session.execute(
                    text(
                        "SELECT poster_spec_json->>'archetype' AS arch "
                        "FROM post_drafts WHERE with_image = TRUE "
                        "ORDER BY id DESC LIMIT :limit"
                    ),
                    {"limit": limit},
                )
            ).mappings().all()
            return [str(r["arch"]).strip() for r in rows if r.get("arch")]
    except Exception:
        return []


async def _extract_poster_inputs(prompt: str, pillar: str, draft_text: str) -> dict[str, Any]:
    """Use poster_spec.md to extract factual poster fields and a role visual idea from the brief."""
    try:
        spec_prompt = load_prompt(
            "poster_spec.md",
            user_prompt=prompt.strip(),
            pillar=pillar,
            draft_text=draft_text[:1200],
        )
        raw = await call_llm(
            spec_prompt,
            temperature=0.2,
            response_format={"type": "json_object"},
            max_tokens=700,
        )
        parsed = _extract_json_obj(raw)
        if isinstance(parsed, dict) and parsed.get("title"):
            return parsed
    except Exception as exc:
        logger.warning("Poster spec LLM extraction fallback used: %s", exc)

    words = [w for w in re.sub(r"[^A-Za-z0-9\s/-]", " ", prompt).split() if w]
    fallback_title = " ".join(words[:4]).upper() or "WE ARE HIRING"
    return {
        "kicker": "WE ARE HIRING" if pillar == "job_opening" else "ZODIAC HR",
        "title": fallback_title,
        "tagline": "",
        "details": [],
        "apply": "",
        "role_visual_idea": "an anonymous professional silhouette framed by dramatic editorial light",
        "preferred_archetype": "ink_smoke",
    }


async def _enqueue_image_job_for_draft(
    *,
    draft_id: int,
    user_prompt: str,
    raw_spec: dict[str, Any],
    archetype: str,
    attempt: int = 1,
) -> dict[str, Any]:
    """Create an idempotent image_generation_jobs row and dispatch it to the isolated image_gen queue."""
    poster_spec = build_poster_spec(raw_spec, archetype_key=archetype, draft_id=draft_id)
    role_idea = str(raw_spec.get("role_visual_idea") or "").strip()
    art_prompt = build_art_prompt(archetype, role_idea)
    provider_name = get_active_image_provider()
    snapshot = {
        "brief": user_prompt.strip(),
        "archetype": archetype,
        "role_visual_idea": role_idea,
        "art_prompt": art_prompt,
        "raw_spec": raw_spec,
        "poster_spec": poster_spec,
    }
    idem_source = f"draft:{draft_id}:v{attempt}:{archetype}:{art_prompt}"
    idempotency_key = hashlib.sha256(idem_source.encode("utf-8")).hexdigest()

    async with get_async_session() as session:
        res = await session.execute(
            text(
                "INSERT INTO image_generation_jobs "
                "(draft_id, job_type, prompt_version, provider_name, idempotency_key, status, input_snapshot) "
                "VALUES (:draft_id, 'job_poster_bg', 'v1', :provider_name, :idem, 'QUEUED', CAST(:snap AS jsonb)) "
                "ON CONFLICT (job_type, prompt_version, idempotency_key) DO NOTHING "
                "RETURNING *"
            ),
            {
                "draft_id": draft_id,
                "provider_name": provider_name,
                "idem": idempotency_key,
                "snap": json.dumps(snapshot),
            },
        )
        job_row = res.mappings().first()
        if job_row is None:
            existing = await session.execute(
                text(
                    "SELECT * FROM image_generation_jobs "
                    "WHERE job_type = 'job_poster_bg' AND prompt_version = 'v1' AND idempotency_key = :idem"
                ),
                {"idem": idempotency_key},
            )
            job_row = existing.mappings().first()
        job_dict = dict(job_row or {})
        job_id = int(job_dict["id"])

        await session.execute(
            text(
                "UPDATE post_drafts SET with_image = TRUE, image_job_id = :job_id, "
                "image_status = 'queued', status = 'generating_image', "
                "poster_spec_json = CAST(:spec AS jsonb), updated_at = NOW() "
                "WHERE id = :draft_id"
            ),
            {
                "draft_id": draft_id,
                "job_id": job_id,
                "spec": json.dumps(poster_spec),
            },
        )

    from app.tasks.image_gen import generate_poster_for_draft

    generate_poster_for_draft.apply_async(args=[draft_id, job_id], queue="image_gen")
    return job_dict


async def plan_and_humanize_post(
    prompt: str,
    pillar: str = "job_opening",
    goal: str = "comments",
    target_chars: int = 950,
    source_channel: str = "web",
    with_image: Optional[bool] = None,
    created_by_user_id: Optional[int] = None,
    jd_email_id: Optional[int] = None,
    auto_publish: bool = False,
    allow_text_fallback: bool = True,
    target_identities: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Generate hooks + HR post plan, scrub with Humanizer V3, QA-check, and optionally queue poster image."""
    use_image = is_feature_enabled("ENABLE_POST_IMAGES", False) if with_image is None else bool(with_image)
    root = get_memory_root()
    rubric_str, memory_ctx, author_ctx = _format_memory_context(root)
    recent_hooks = _load_recent_hooks(limit=7)
    recent_str = "\n".join(f"- {h}" for h in recent_hooks) if recent_hooks else "(None yet)"

    plan_prompt = load_prompt(
        "plan_post.md",
        user_prompt=prompt.strip(),
        pillar=pillar,
        goal=goal,
        target_chars=target_chars,
        recent_hooks=recent_str,
        author_context=author_ctx,
        memory_context=memory_ctx,
    )
    raw_plan = await call_llm(
        plan_prompt,
        temperature=0.35,
        response_format={"type": "json_object"},
        max_tokens=1600,
    )
    parsed = _extract_json_obj(raw_plan)

    hooks = parsed.get("hooks") or []
    if not isinstance(hooks, list):
        hooks = []
    rec_idx = int(parsed.get("recommended_hook_index") or 0)
    if rec_idx < 0 or rec_idx >= len(hooks):
        rec_idx = 0

    chosen_hook_obj = hooks[rec_idx] if hooks else {}
    chosen_hook = str(chosen_hook_obj.get("hook_line") or "").strip()
    chosen_formula = str(chosen_hook_obj.get("formula_code") or "F7").strip()
    resolved_pillar = str(parsed.get("pillar") or pillar).strip()
    initial_draft = str(parsed.get("draft_post") or "").strip()

    # Pass through Humanizer V3 scrub
    humanize_prompt = load_prompt(
        "humanize_post.md",
        draft_text=initial_draft,
        rubric_rules=rubric_str,
    )
    scrubbed = (await call_llm(humanize_prompt, temperature=0.2, max_tokens=1400)).strip()
    if not scrubbed:
        scrubbed = initial_draft

    # Verify hook distinctness for Harness telemetry
    hook_lines = [str(h.get("hook_line") or "") for h in hooks if isinstance(h, dict)]
    distinct_ok, worst_overlap = grounding.hooks_distinct(hook_lines) if len(hook_lines) > 1 else (True, 0.0)

    qa = await run_qa_gate(scrubbed, pillar=resolved_pillar, source_brief=prompt)
    qa["hooks_distinct"] = distinct_ok
    qa["hook_overlap"] = worst_overlap

    initial_status = "generating_image" if use_image else "awaiting_approval"
    initial_image_status = "queued" if use_image else "none"

    async with get_async_session() as session:
        res = await session.execute(
            text(
                "INSERT INTO post_drafts "
                "(source_channel, user_prompt, pillar, goal, chosen_formula, hooks_json, chosen_hook, "
                "ai_draft, draft_text, judge_json, status, with_image, image_status, "
                "created_by_user_id, jd_email_id, auto_publish, allow_text_fallback, target_identities_json) "
                "VALUES (:source_channel, :user_prompt, :pillar, :goal, :chosen_formula, "
                "CAST(:hooks_json AS jsonb), :chosen_hook, :ai_draft, :draft_text, "
                "CAST(:judge_json AS jsonb), :status, :with_image, :image_status, "
                ":created_by_user_id, :jd_email_id, :auto_publish, :allow_text_fallback, CAST(:targets_json AS jsonb)) "
                "RETURNING *"
            ),
            {
                "source_channel": source_channel,
                "user_prompt": prompt.strip(),
                "pillar": resolved_pillar,
                "goal": goal,
                "chosen_formula": chosen_formula,
                "hooks_json": json.dumps(hooks),
                "chosen_hook": chosen_hook,
                "ai_draft": scrubbed,
                "draft_text": scrubbed,
                "judge_json": json.dumps(qa),
                "status": initial_status,
                "with_image": use_image,
                "image_status": initial_image_status,
                "created_by_user_id": created_by_user_id,
                "jd_email_id": jd_email_id,
                "auto_publish": bool(auto_publish),
                "allow_text_fallback": bool(allow_text_fallback),
                "targets_json": json.dumps(target_identities or []),
            },
        )
        row = dict(res.mappings().first() or {})

    if use_image and row.get("id"):
        draft_id = int(row["id"])
        if not is_image_provider_enabled():
            if allow_text_fallback:
                async with get_async_session() as session:
                    await session.execute(
                        text(
                            "UPDATE post_drafts SET with_image = FALSE, image_status = 'fallback_text', "
                            "status = 'awaiting_approval', error = :err, updated_at = NOW() WHERE id = :id"
                        ),
                        {"id": draft_id, "err": "Image provider paused — proceeding as text-only fallback."},
                    )
            else:
                async with get_async_session() as session:
                    await session.execute(
                        text(
                            "UPDATE post_drafts SET image_status = 'failed', status = 'awaiting_approval', "
                            "error = :err, updated_at = NOW() WHERE id = :id"
                        ),
                        {"id": draft_id, "err": "Image provider is disabled (ENABLE_IMAGE_PROVIDER=false)."},
                    )
            refreshed = await get_post_draft(draft_id)
            return refreshed or _serialize_post_row(row)

        raw_spec = await _extract_poster_inputs(prompt, resolved_pillar, scrubbed)
        recent_arches = await _load_recent_archetypes(limit=4)
        archetype = choose_next_archetype(raw_spec.get("preferred_archetype"), recent_arches)
        await _enqueue_image_job_for_draft(
            draft_id=draft_id,
            user_prompt=prompt,
            raw_spec=raw_spec,
            archetype=archetype,
            attempt=1,
        )
        refreshed = await get_post_draft(draft_id)
        return refreshed or _serialize_post_row(row)

    return _serialize_post_row(row)


async def regenerate_draft_image(draft_id: int) -> dict[str, Any]:
    """Reject previous poster job for a draft and queue a fresh image generation attempt."""
    row = await get_post_draft(draft_id)
    if not row:
        raise ValueError(f"Post draft #{draft_id} not found")
    if row.get("status") in {"published", "publishing"}:
        raise ValueError("Cannot regenerate image for an already-published post")

    async with get_async_session() as session:
        await session.execute(
            text(
                "UPDATE image_generation_jobs SET status = 'REJECTED', updated_at = NOW() "
                "WHERE draft_id = :draft_id AND status NOT IN ('REJECTED', 'ARCHIVED', 'PUBLISHED')"
            ),
            {"draft_id": draft_id},
        )
        cnt_res = await session.execute(
            text("SELECT COUNT(*) FROM image_generation_jobs WHERE draft_id = :draft_id"),
            {"draft_id": draft_id},
        )
        attempt = int(cnt_res.scalar_one() or 0) + 1

    raw_spec = await _extract_poster_inputs(
        row["user_prompt"],
        row.get("pillar") or "job_opening",
        row.get("draft_text") or "",
    )
    prev_arch = (row.get("poster_spec_json") or {}).get("archetype")
    recent_arches = [prev_arch] if prev_arch else await _load_recent_archetypes(limit=4)
    archetype = choose_next_archetype(None, [str(a) for a in recent_arches if a])

    await _enqueue_image_job_for_draft(
        draft_id=draft_id,
        user_prompt=row["user_prompt"],
        raw_spec=raw_spec,
        archetype=archetype,
        attempt=attempt,
    )
    refreshed = await get_post_draft(draft_id)
    return refreshed or row


async def select_post_hook(draft_id: int, hook_index: int) -> dict[str, Any]:
    """Switch the draft's opening hook to another generated option and log choice into Harness Memory."""
    row = await get_post_draft(draft_id)
    if not row:
        raise ValueError(f"Post draft #{draft_id} not found")
    hooks = row.get("hooks_json") or []
    if hook_index < 0 or hook_index >= len(hooks):
        raise ValueError("Invalid hook index")

    selected = hooks[hook_index]
    new_hook = str(selected.get("hook_line") or "").strip()
    new_formula = str(selected.get("formula_code") or "").strip()
    current_body = str(row.get("draft_text") or "").strip()
    old_hook = str(row.get("chosen_hook") or "").strip()

    if old_hook and current_body.startswith(old_hook):
        updated_body = new_hook + current_body[len(old_hook) :]
    else:
        parts = current_body.split("\n\n", 1)
        updated_body = f"{new_hook}\n\n{parts[1]}" if len(parts) > 1 else new_hook

    root = get_memory_root()
    try:
        options_for_log = [
            {"label": str(i + 1), "idea": h.get("angle", ""), "hook": h.get("hook_line", "")}
            for i, h in enumerate(hooks)
        ]
        memory.log_choice(root, topic=row["user_prompt"][:120], options=options_for_log, chosen=str(hook_index + 1))
    except Exception as exc:
        logger.warning("Failed logging hook choice: %s", exc)

    qa = await run_qa_gate(updated_body, pillar=row.get("pillar", "job_opening"), source_brief=row["user_prompt"])

    async with get_async_session() as session:
        res = await session.execute(
            text(
                "UPDATE post_drafts SET chosen_hook = :chosen_hook, chosen_formula = :chosen_formula, "
                "draft_text = :draft_text, judge_json = CAST(:judge_json AS jsonb), updated_at = NOW() "
                "WHERE id = :id RETURNING *"
            ),
            {
                "id": draft_id,
                "chosen_hook": new_hook,
                "chosen_formula": new_formula,
                "draft_text": updated_body,
                "judge_json": json.dumps(qa),
            },
        )
        updated = dict(res.mappings().first() or {})
    return _serialize_post_row(updated)


async def update_post_draft(draft_id: int, draft_text: str) -> dict[str, Any]:
    """Save manual user edits to a draft and re-run QA checks."""
    row = await get_post_draft(draft_id)
    if not row:
        raise ValueError(f"Post draft #{draft_id} not found")
    qa = await run_qa_gate(draft_text, pillar=row.get("pillar", "job_opening"), source_brief=row["user_prompt"])
    async with get_async_session() as session:
        res = await session.execute(
            text(
                "UPDATE post_drafts SET draft_text = :draft_text, judge_json = CAST(:judge_json AS jsonb), "
                "updated_at = NOW() WHERE id = :id RETURNING *"
            ),
            {"id": draft_id, "draft_text": draft_text.strip(), "judge_json": json.dumps(qa)},
        )
        updated = dict(res.mappings().first() or {})
    return _serialize_post_row(updated)


async def _learn_from_human_edit(ai_draft: str, approved_text: str) -> Optional[str]:
    """Compare AI draft vs human-edited text and park a proposed rubric rule if meaningful edits occurred."""
    if not ai_draft.strip() or ai_draft.strip() == approved_text.strip():
        return None
    root = get_memory_root()
    try:
        prompt = (
            "The user edited an AI-drafted LinkedIn post before approving it.\n"
            f"AI DRAFT:\n{ai_draft[:1500]}\n\nUSER FINAL:\n{approved_text[:1500]}\n\n"
            "Identify ONE concise reusable writing preference rule implied by the edit (under 18 words), "
            "or reply 'NONE' if it was only a factual/typos tweak."
        )
        suggestion = (await call_llm(prompt, temperature=0.1, max_tokens=200)).strip()
        if suggestion and suggestion.upper() != "NONE" and len(suggestion) <= 180:
            pid = memory.propose(
                root,
                rule=suggestion,
                severity="mild",
                source="edit",
                observed="Author edited draft before LinkedIn approval.",
                evidence=approved_text[:280],
            )
            return pid
    except Exception as exc:
        logger.info("Harness edit-learning skipped: %s", exc)
    return None


async def approve_post_draft(draft_id: int, approved_text: Optional[str] = None) -> dict[str, Any]:
    """Verify no unresolved [MY TAKE] slots, record human approval, and update Harness Memory."""
    row = await get_post_draft(draft_id)
    if not row:
        raise ValueError(f"Post draft #{draft_id} not found")

    final_text = (approved_text if approved_text is not None else (row.get("draft_text") or "")).strip()
    if not final_text:
        raise ValueError("Post text cannot be empty")
    if grounding.my_take_slots(final_text) > 0:
        raise ValueError("Resolve all [MY TAKE] placeholders before approving.")

    qa = await run_qa_gate(final_text, pillar=row.get("pillar", "job_opening"), source_brief=row["user_prompt"])
    root = get_memory_root()
    proposed_rule_id = await _learn_from_human_edit(row.get("ai_draft") or "", final_text)
    if proposed_rule_id:
        qa["proposed_rule_id"] = proposed_rule_id

    try:
        memory.add_gold(root, final_text, source="approved", replaces=row.get("approved_text") or "")
    except Exception as exc:
        logger.warning("Failed saving gold post to memory: %s", exc)

    async with get_async_session() as session:
        res = await session.execute(
            text(
                "UPDATE post_drafts SET draft_text = :final_text, approved_text = :final_text, "
                "judge_json = CAST(:judge_json AS jsonb), status = 'approved', "
                "approved_at = NOW(), error = NULL, updated_at = NOW() "
                "WHERE id = :id RETURNING *"
            ),
            {"id": draft_id, "final_text": final_text, "judge_json": json.dumps(qa)},
        )
        updated = dict(res.mappings().first() or {})

    await write_audit_log_async(
        level="INFO",
        service="post_studio",
        message=f"Human approved post_draft #{draft_id} ({len(final_text)} chars)",
        meta={"draft_id": draft_id, "proposed_rule_id": proposed_rule_id},
    )
    return _serialize_post_row(updated)


async def get_post_draft(draft_id: int) -> Optional[dict[str, Any]]:
    async with get_async_session() as session:
        res = await session.execute(text("SELECT * FROM post_drafts WHERE id = :id"), {"id": draft_id})
        row = res.mappings().first()
        if not row:
            return None
        draft = _serialize_post_row(dict(row))
        pubs = (
            await session.execute(
                text(
                    "SELECT id, draft_id, target_identity, owner_user_id, is_central_mirror, "
                    "used_text_fallback, status, published_url, error, queued_at, published_at, updated_at "
                    "FROM post_publications WHERE draft_id = :did ORDER BY is_central_mirror ASC, id ASC"
                ),
                {"did": draft_id},
            )
        ).mappings().all()
        draft["publications"] = [_serialize_pub_row(dict(p)) for p in pubs]
        return draft


async def list_post_drafts(limit: int = 30, user_id: Optional[int] = None) -> list[dict[str, Any]]:
    where_sql = "WHERE pd.created_by_user_id = :uid" if user_id is not None else ""
    params: dict[str, Any] = {"limit": limit}
    if user_id is not None:
        params["uid"] = user_id

    async with get_async_session() as session:
        res = await session.execute(
            text(
                "SELECT pd.*, u.full_name AS author_name, u.email AS author_email, "
                "je.sender_name AS jd_sender_name, je.sender_email AS jd_sender_email, "
                "je.pipeline_status AS jd_pipeline_status "
                "FROM post_drafts pd "
                "LEFT JOIN users u ON u.id = pd.created_by_user_id "
                "LEFT JOIN jd_emails je ON je.id = pd.jd_email_id "
                f"{where_sql} ORDER BY pd.id DESC LIMIT :limit"
            ),
            params,
        )
        drafts = [_serialize_post_row(dict(r)) for r in res.mappings().all()]
        if drafts:
            ids = [int(d["id"]) for d in drafts]
            pub_rows = (
                await session.execute(
                    text(
                        "SELECT id, draft_id, target_identity, owner_user_id, is_central_mirror, "
                        "used_text_fallback, status, published_url, error, queued_at, published_at, updated_at "
                        "FROM post_publications WHERE draft_id = ANY(:ids) ORDER BY is_central_mirror ASC, id ASC"
                    ),
                    {"ids": ids},
                )
            ).mappings().all()
            by_draft: dict[int, list[dict[str, Any]]] = {}
            for p in pub_rows:
                by_draft.setdefault(int(p["draft_id"]), []).append(_serialize_pub_row(dict(p)))
            for d in drafts:
                d["publications"] = by_draft.get(int(d["id"]), [])
        return drafts


def get_memory_snapshot() -> dict[str, Any]:
    """Return active Harness Memory rules, pending rule proposals, gold posts, and voice/story docs."""
    root = get_memory_root()
    vp = memory.voice_profile_path(root)
    sb = memory.story_bank_path(root)
    return {
        "memory_dir": str(root),
        "active_rules": memory.rubric_rules(root, status="active"),
        "pending_proposals": memory.pending(root),
        "gold_posts": memory.gold_posts(root, limit=10),
        "voice_profile": vp.read_text(encoding="utf-8") if vp.is_file() else "",
        "story_bank": sb.read_text(encoding="utf-8") if sb.is_file() else "",
    }


def save_voice_and_story(voice_profile: Optional[str] = None, story_bank: Optional[str] = None) -> dict[str, Any]:
    root = get_memory_root()
    if voice_profile is not None:
        memory.profile_target(root).write_text(voice_profile, encoding="utf-8")
    if story_bank is not None:
        memory.story_bank_target(root).write_text(story_bank, encoding="utf-8")
    return get_memory_snapshot()


def decide_rubric_proposal(proposal_id: str, approve: bool) -> dict[str, Any]:
    root = get_memory_root()
    if approve:
        memory.approve(root, [proposal_id], "yes")
    else:
        memory.reject(root, [proposal_id])
    return get_memory_snapshot()


def _serialize_pub_row(row: dict[str, Any]) -> dict[str, Any]:
    for k in ("queued_at", "published_at", "updated_at"):
        if row.get(k) is not None and hasattr(row[k], "isoformat"):
            row[k] = row[k].isoformat()
    return row


def _serialize_post_row(row: dict[str, Any]) -> dict[str, Any]:
    for k in ("approved_at", "published_at", "created_at", "updated_at"):
        if row.get(k) is not None and hasattr(row[k], "isoformat"):
            row[k] = row[k].isoformat()
    row["has_image"] = bool(row.get("image_path"))
    return row


def resolve_target_identities_sync(
    draft: dict[str, Any],
    explicit_targets: Optional[list[str]] = None,
) -> list[str]:
    """Resolve isolated TL personal + central LinkedIn identities without extra generation."""
    from app.models import get_active_identity_name

    central = get_active_identity_name()
    ordered: list[str] = []

    raw_targets = explicit_targets
    if not raw_targets:
        tjson = draft.get("target_identities_json")
        if isinstance(tjson, str):
            try:
                tjson = json.loads(tjson)
            except Exception:
                tjson = []
        if isinstance(tjson, list) and tjson:
            raw_targets = [str(x).strip() for x in tjson if str(x).strip()]

    if raw_targets:
        for t in raw_targets:
            if t and t not in ordered:
                ordered.append(t)
        return ordered

    owner_id = draft.get("created_by_user_id")
    if owner_id:
        with get_sync_session() as session:
            u = session.execute(
                text("SELECT role, linkedin_identity_name FROM users WHERE id = :id"),
                {"id": int(owner_id)},
            ).mappings().first()
            if u and u.get("role") == "tl":
                tl_ident = str(u.get("linkedin_identity_name") or "").strip()
                if tl_ident and tl_ident != "pending" and tl_ident not in ordered:
                    ordered.append(tl_ident)

    if central and central not in ordered:
        ordered.append(central)
    return ordered


def dispatch_draft_publications_sync(
    draft_id: int,
    explicit_targets: Optional[list[str]] = None,
    enqueue: bool = True,
) -> list[dict[str, Any]]:
    """Create post_publications fan-out rows for one canonical draft and enqueue publish tasks."""
    from app.models import get_active_identity_name
    from app.tasks.publisher import publish_linkedin_post

    with get_sync_session() as session:
        draft_row = session.execute(
            text("SELECT * FROM post_drafts WHERE id = :id"),
            {"id": draft_id},
        ).mappings().first()
        if not draft_row:
            return []
        draft = dict(draft_row)

    central = get_active_identity_name()
    targets = resolve_target_identities_sync(draft, explicit_targets=explicit_targets)
    owner_id = draft.get("created_by_user_id")
    dispatched: list[dict[str, Any]] = []

    with get_sync_session() as session:
        for idx, ident in enumerate(targets):
            is_mirror = (ident == central and len(targets) > 1 and targets[0] != central)
            existing = session.execute(
                text(
                    "SELECT id, status FROM post_publications "
                    "WHERE draft_id = :did AND target_identity = :ident"
                ),
                {"did": draft_id, "ident": ident},
            ).mappings().first()
            if existing and existing.get("status") in {"queued", "publishing", "published"}:
                dispatched.append(dict(existing))
                continue

            if existing:
                pub_row = session.execute(
                    text(
                        "UPDATE post_publications SET status = 'queued', error = NULL, "
                        "queued_at = NOW(), updated_at = NOW() WHERE id = :id RETURNING *"
                    ),
                    {"id": int(existing["id"])},
                ).mappings().first()
            else:
                pub_row = session.execute(
                    text(
                        "INSERT INTO post_publications "
                        "(draft_id, target_identity, owner_user_id, is_central_mirror, status) "
                        "VALUES (:did, :ident, :uid, :mirror, 'queued') RETURNING *"
                    ),
                    {
                        "did": draft_id,
                        "ident": ident,
                        "uid": owner_id,
                        "mirror": is_mirror,
                    },
                ).mappings().first()

            pub_dict = dict(pub_row or {})
            pub_id = int(pub_dict["id"])
            countdown = 45 * idx if idx > 0 else 0
            if enqueue:
                publish_linkedin_post.apply_async(args=[draft_id, ident, pub_id], countdown=countdown)
            dispatched.append(pub_dict)

    return dispatched


async def approve_and_dispatch_post(
    draft_id: int,
    approved_text: Optional[str] = None,
    actor_user_id: Optional[int] = None,
    target_identities: Optional[list[str]] = None,
    publish_now: bool = True,
) -> dict[str, Any]:
    """Approve canonical draft once and enqueue personal + central mirror publications."""
    updated = await approve_post_draft(draft_id, approved_text=approved_text)
    if target_identities is not None:
        async with get_async_session() as session:
            await session.execute(
                text("UPDATE post_drafts SET target_identities_json = CAST(:t AS jsonb) WHERE id = :id"),
                {"id": draft_id, "t": json.dumps(target_identities)},
            )
    if publish_now:
        dispatch_draft_publications_sync(draft_id, explicit_targets=target_identities)
    refreshed = await get_post_draft(draft_id)
    return refreshed or updated


async def get_image_jobs_summary() -> dict[str, Any]:
    """Return queue backlog, last generation timestamp, and recent image_generation_jobs."""
    summary: dict[str, Any] = {
        "queued_count": 0,
        "running_count": 0,
        "failed_count": 0,
        "last_generated_at": None,
        "recent_jobs": [],
    }
    try:
        async with get_async_session() as session:
            counts = (
                await session.execute(
                    text(
                        "SELECT "
                        "COUNT(*) FILTER (WHERE status = 'QUEUED') AS queued_cnt, "
                        "COUNT(*) FILTER (WHERE status = 'RUNNING') AS running_cnt, "
                        "COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_cnt, "
                        "MAX(updated_at) FILTER (WHERE status IN ('GENERATED', 'REVIEWING', 'PUBLISHED')) AS last_ok "
                        "FROM image_generation_jobs"
                    )
                )
            ).mappings().first()
            if counts:
                summary["queued_count"] = int(counts.get("queued_cnt") or 0)
                summary["running_count"] = int(counts.get("running_cnt") or 0)
                summary["failed_count"] = int(counts.get("failed_cnt") or 0)
                if counts.get("last_ok") and hasattr(counts["last_ok"], "isoformat"):
                    summary["last_generated_at"] = counts["last_ok"].isoformat()
            rows = (
                await session.execute(
                    text(
                        "SELECT id, draft_id, provider_name, status, error, created_at, updated_at "
                        "FROM image_generation_jobs ORDER BY id DESC LIMIT 10"
                    )
                )
            ).mappings().all()
            recent = []
            for r in rows:
                d = dict(r)
                for k in ("created_at", "updated_at"):
                    if d.get(k) and hasattr(d[k], "isoformat"):
                        d[k] = d[k].isoformat()
                recent.append(d)
            summary["recent_jobs"] = recent
    except Exception:
        pass
    return summary


def notify_draft_ready_sync(draft_id: int, image_error: Optional[str] = None) -> None:
    """Synchronously send composed poster + caption preview to Telegram and WhatsApp from Celery."""
    import redis as sync_redis

    with get_sync_session() as session:
        row = session.execute(text("SELECT * FROM post_drafts WHERE id = :id"), {"id": draft_id}).mappings().first()
        if not row:
            return
        draft = _serialize_post_row(dict(row))

    from app.services.command_router import format_draft_preview

    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    img_path = str(draft.get("image_path") or "").strip()
    img_file = Path(img_path) if img_path else None
    has_file = bool(img_file and img_file.exists() and img_file.is_file())

    if tg_token and tg_chat:
        try:
            from app.services.telegram_bot import _post_approval_keyboard

            preview_txt = format_draft_preview(draft, include_text_actions=False)
            markup = _post_approval_keyboard(draft_id, with_image=True)
            with httpx.Client(timeout=45.0) as client:
                if has_file and img_file is not None:
                    short_cap = preview_txt[:1000] if len(preview_txt) > 1000 else preview_txt
                    data: dict[str, Any] = {"chat_id": tg_chat, "caption": short_cap}
                    if len(preview_txt) <= 1000:
                        data["reply_markup"] = json.dumps(markup)
                    with img_file.open("rb") as fh:
                        resp = client.post(
                            f"https://api.telegram.org/bot{tg_token}/sendPhoto",
                            data=data,
                            files={"photo": (img_file.name, fh, "image/png")},
                        )
                    if resp.status_code >= 400 or len(preview_txt) > 1000:
                        client.post(
                            f"https://api.telegram.org/bot{tg_token}/sendMessage",
                            json={"chat_id": tg_chat, "text": preview_txt[:4000], "reply_markup": markup},
                        )
                else:
                    note = f"⚠️ Poster generation failed for Draft #{draft_id}: {image_error or 'unknown error'}\n\n"
                    client.post(
                        f"https://api.telegram.org/bot{tg_token}/sendMessage",
                        json={"chat_id": tg_chat, "text": (note + preview_txt)[:4000], "reply_markup": markup},
                    )
        except Exception as exc:
            logger.warning("Telegram poster-ready push failed: %s", exc)

    if draft.get("source_channel") == "whatsapp":
        try:
            from app.services.whatsapp_bot import get_allowed_whatsapp_phones, whatsapp_base_url

            wa_txt = format_draft_preview(draft, include_text_actions=True)
            if image_error and not has_file:
                wa_txt = f"⚠️ Poster generation failed: {image_error}\n\n" + wa_txt

            wa_url = whatsapp_base_url()
            base_payload: dict[str, Any] = {"message": wa_txt[:4000]}
            if has_file and img_file is not None:
                base_payload["imageBase64"] = base64.b64encode(img_file.read_bytes()).decode("ascii")
                base_payload["imageMime"] = "image/jpeg" if img_file.suffix.lower() in {".jpg", ".jpeg"} else "image/png"

            last_jid = None
            redis_url = os.getenv("REDIS_URL", "").strip()
            if redis_url:
                try:
                    last_jid = sync_redis.Redis.from_url(
                        redis_url, decode_responses=True, socket_connect_timeout=1
                    ).get("bd_agent:whatsapp:last_jid")
                except Exception:
                    pass

            sent_any = False
            with httpx.Client(timeout=25.0) as client:
                if last_jid:
                    resp = client.post(f"{wa_url}/send", json={**base_payload, "jid": last_jid})
                    if resp.status_code < 400:
                        sent_any = True

                for phone in get_allowed_whatsapp_phones():
                    resp = client.post(f"{wa_url}/send", json={**base_payload, "phone": phone})
                    if resp.status_code < 400:
                        sent_any = True

                if not sent_any:
                    st = client.get(f"{wa_url}/status", timeout=8.0).json()
                    conn = str(st.get("connected_phone") or "").strip()
                    if conn:
                        client.post(f"{wa_url}/send", json={**base_payload, "phone": conn})
        except Exception as exc:
            logger.warning("WhatsApp poster-ready push failed: %s", exc)

