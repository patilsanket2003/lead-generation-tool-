"""AI Post Studio service: HR consultancy planning, Humanizer V3, QA decision gate, and Harness Memory."""

from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path
from typing import Any, Optional

import httpx
from dotenv import load_dotenv
from sqlalchemy import text

from app.models import get_async_session, get_sync_session, write_audit_log_async
from app.services.llm_client import call_llm, load_prompt
from skills_linkedin.lib import grounding, memory, voice_stats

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


async def plan_and_humanize_post(
    prompt: str,
    pillar: str = "job_opening",
    goal: str = "comments",
    target_chars: int = 950,
    source_channel: str = "web",
) -> dict[str, Any]:
    """Generate hooks + HR post plan, scrub with Humanizer V3, QA-check, and save as awaiting_approval."""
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

    async with get_async_session() as session:
        res = await session.execute(
            text(
                "INSERT INTO post_drafts "
                "(source_channel, user_prompt, pillar, goal, chosen_formula, hooks_json, chosen_hook, "
                "ai_draft, draft_text, judge_json, status) "
                "VALUES (:source_channel, :user_prompt, :pillar, :goal, :chosen_formula, "
                "CAST(:hooks_json AS jsonb), :chosen_hook, :ai_draft, :draft_text, "
                "CAST(:judge_json AS jsonb), 'awaiting_approval') "
                "RETURNING id, source_channel, user_prompt, pillar, goal, chosen_formula, hooks_json, "
                "chosen_hook, ai_draft, draft_text, approved_text, judge_json, status, created_at, updated_at"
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
            },
        )
        row = dict(res.mappings().first() or {})

    return _serialize_post_row(row)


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
        return _serialize_post_row(dict(row)) if row else None


async def list_post_drafts(limit: int = 30) -> list[dict[str, Any]]:
    async with get_async_session() as session:
        res = await session.execute(
            text("SELECT * FROM post_drafts ORDER BY id DESC LIMIT :limit"),
            {"limit": limit},
        )
        return [_serialize_post_row(dict(r)) for r in res.mappings().all()]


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


def _serialize_post_row(row: dict[str, Any]) -> dict[str, Any]:
    for k in ("approved_at", "published_at", "created_at", "updated_at"):
        if row.get(k) is not None and hasattr(row[k], "isoformat"):
            row[k] = row[k].isoformat()
    return row

