"""Analyser task: scores LinkedIn posts and matches them against past client placements."""

from __future__ import annotations

import asyncio
import html
import json
import logging
from typing import Any, Type, TypeVar

from pydantic import BaseModel, ValidationError
from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, write_audit_log_sync
from app.models.schemas import AnalysisResult, ClientMatch
from app.services.llm_client import call_llm, load_prompt
from app.services.telegram_client import send_html_alert
from app.tasks.actor import execute_outreach
from app.tasks.enrichment import enrich_prospect

logger = logging.getLogger(__name__)

TModel = TypeVar("TModel", bound=BaseModel)


def _call_and_parse_json_with_retry(
    prompt: str,
    schema: Type[TModel],
    post_id: int,
    step_name: str,
) -> TModel:
    """Call LLM at temperature=0.2, retrying once at temperature=0 on invalid JSON/schema."""
    last_raw = ""
    for attempt, temp in enumerate((0.2, 0.0), start=1):
        raw = asyncio.run(
            call_llm(
                prompt,
                temperature=temp,
                response_format={"type": "json_object"},
            )
        )
        last_raw = raw
        cleaned = raw.strip()
        if cleaned.startswith("```"):
            lines = cleaned.splitlines()
            if lines and lines[0].startswith("```"):
                lines = lines[1:]
            if lines and lines[-1].strip() == "```":
                lines = lines[:-1]
            cleaned = "\n".join(lines).strip()
        try:
            parsed_dict = json.loads(cleaned)
            return schema.model_validate(parsed_dict)
        except (json.JSONDecodeError, ValidationError) as exc:
            logger.warning(
                "Invalid LLM JSON for post_id=%s (%s, attempt %s): %s",
                post_id,
                step_name,
                attempt,
                exc,
            )

    with get_sync_session() as session:
        session.execute(
            text("UPDATE posts SET status = 'failed' WHERE id = :post_id"),
            {"post_id": post_id},
        )
    write_audit_log_sync(
        level="ERROR",
        service="analyser",
        message=f"LLM returned invalid JSON twice during {step_name} for post_id={post_id}",
        meta={"post_id": post_id, "step": step_name, "raw_response": last_raw},
    )
    raise ValueError(f"Invalid LLM JSON for post_id={post_id} during {step_name}")


@celery_app.task(name="app.tasks.analyser.analyse_post")
def analyse_post(post_id: int) -> dict[str, Any]:
    """Score a post with analyse_post.md, match a client with match_client.md, and enqueue outreach."""
    with get_sync_session() as session:
        post = session.execute(
            text(
                "SELECT id, source_post_id, author_name, post_text, author_url, status "
                "FROM posts WHERE id = :post_id"
            ),
            {"post_id": post_id},
        ).mappings().first()

    if post is None:
        write_audit_log_sync(
            level="WARNING",
            service="analyser",
            message=f"Post id={post_id} not found.",
            meta={"post_id": post_id},
        )
        return {"post_id": post_id, "status": "not_found"}

    analyse_prompt = load_prompt("analyse_post.md", post_text=post["post_text"])
    analysis = _call_and_parse_json_with_retry(
        analyse_prompt, AnalysisResult, post_id=post_id, step_name="analyse_post"
    )

    if not analysis.is_vendor_requirement:
        with get_sync_session() as session:
            session.execute(
                text("UPDATE posts SET status = 'ignored' WHERE id = :post_id"),
                {"post_id": post_id},
            )
        write_audit_log_sync(
            "INFO",
            "analyser",
            f"Post #{post_id} ignored (score {analysis.lead_score}/10): {analysis.reason}",
            {"post_id": post_id, "lead_score": analysis.lead_score, "reason": analysis.reason},
        )
        return {"post_id": post_id, "status": "ignored"}

    if analysis.lead_score < 6:
        with get_sync_session() as session:
            session.execute(
                text("UPDATE posts SET status = 'low_score' WHERE id = :post_id"),
                {"post_id": post_id},
            )
        write_audit_log_sync(
            "INFO",
            "analyser",
            f"Post #{post_id} marked low_score ({analysis.lead_score}/10): {analysis.reason}",
            {"post_id": post_id, "lead_score": analysis.lead_score, "reason": analysis.reason},
        )
        return {"post_id": post_id, "status": "low_score", "lead_score": analysis.lead_score}

    with get_sync_session() as session:
        client_rows = session.execute(
            text(
                "SELECT id, industry, role_placed, client_name, key_skills, anonymised "
                "FROM clients_experience ORDER BY id DESC LIMIT 20"
            )
        ).mappings().all()

    clients_payload = [
        {
            "id": row["id"],
            "industry": row["industry"],
            "role_placed": row["role_placed"],
            "client_name": row["client_name"],
            "key_skills": list(row["key_skills"] or []),
            "anonymised": bool(row["anonymised"]),
        }
        for row in client_rows
    ]

    match_prompt = load_prompt(
        "match_client.md",
        requirement_json=analysis.model_dump_json(),
        clients_json=json.dumps(clients_payload),
    )
    match = _call_and_parse_json_with_retry(
        match_prompt, ClientMatch, post_id=post_id, step_name="match_client"
    )

    matched_client = next((c for c in clients_payload if c["id"] == match.client_id), None)
    client_display_name = "a similar client"
    if matched_client and not matched_client.get("anonymised"):
        client_display_name = str(matched_client["client_name"])

    drafted_comment = None
    drafted_dm = None
    try:
        comment_prompt = load_prompt(
            "draft_comment.md",
            client_name=client_display_name,
            post_text=post["post_text"],
            match_json=match.model_dump_json(),
        )
        drafted_comment = asyncio.run(call_llm(comment_prompt, temperature=0.4, max_tokens=220))

        dm_prompt = load_prompt(
            "draft_dm.md",
            post_text=post["post_text"],
            match_json=match.model_dump_json(),
            comment_text=drafted_comment,
        )
        drafted_dm = asyncio.run(call_llm(dm_prompt, temperature=0.4, max_tokens=180))[:400]
    except Exception as draft_exc:
        logger.warning("Pre-drafting comment/DM failed for post_id=%s: %s", post_id, draft_exc)

    llm_raw = {
        "analysis": analysis.model_dump(),
        "match": match.model_dump(),
        "drafted_comment": drafted_comment,
        "drafted_dm": drafted_dm,
    }

    with get_sync_session() as session:
        session.execute(
            text(
                "INSERT INTO analyses "
                "(post_id, role, skills, industry, lead_score, matched_client_id, llm_raw) "
                "VALUES (:post_id, :role, :skills, :industry, :lead_score, :matched_client_id, CAST(:llm_raw AS jsonb))"
            ),
            {
                "post_id": post_id,
                "role": analysis.role,
                "skills": analysis.skills,
                "industry": analysis.industry,
                "lead_score": analysis.lead_score,
                "matched_client_id": match.client_id,
                "llm_raw": json.dumps(llm_raw),
            },
        )
        session.execute(
            text("UPDATE posts SET status = 'qualified' WHERE id = :post_id"),
            {"post_id": post_id},
        )

    if post.get("author_url"):
        enrich_prospect.delay(str(post["author_url"]), post_id)

    try:
        post_link = str(post.get("source_post_id") or "")
        if post_link.startswith("urn:li:"):
            post_link = f"https://www.linkedin.com/feed/update/{post_link}/"
        author_label = html.escape(str(post.get("author_name") or "LinkedIn User"))
        role_label = html.escape(str(analysis.role or "Vendor Opportunity"))
        link_html = f'\n<a href="{html.escape(post_link, quote=True)}">View Post</a>' if post_link.startswith("http") else ""
        asyncio.run(
            send_html_alert(
                f"<b>New Qualified Lead (#{post_id})</b>\n"
                f"<b>Author:</b> {author_label}\n"
                f"<b>Role:</b> {role_label} | <b>Score:</b> {analysis.lead_score}/10\n"
                f"<b>Match:</b> {html.escape(client_display_name)}"
                f"{link_html}"
            )
        )
    except Exception as tg_exc:
        logger.warning("Failed to send Telegram lead alert for post_id=%s: %s", post_id, tg_exc)

    execute_outreach.delay(post_id)
    return {
        "post_id": post_id,
        "status": "qualified",
        "lead_score": analysis.lead_score,
        "matched_client_id": match.client_id,
    }

