"""Analyser task: two-stage buyer-vs-seller scoring (0-100), evidence extraction, and outreach drafting."""

from __future__ import annotations

import asyncio
import html
import json
import logging
from typing import Any, Optional, Type, TypeVar

from pydantic import BaseModel, ValidationError
from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, write_audit_log_sync
from app.models.schemas import AnalysisResult, ClientMatch
from app.services.lead_scoring import score_post_preview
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
    """Call LLM at low temperature, retrying once on invalid JSON/schema."""
    last_raw = ""
    for attempt, temp in enumerate((0.1, 0.0), start=1):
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
            text("UPDATE posts SET status = 'failed', updated_at = NOW() WHERE id = :post_id"),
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
    """Score post (0-100) via Stage-1 prefilter + Stage-2 semantic buyer-vs-seller AI, then persist."""
    with get_sync_session() as session:
        post = session.execute(
            text(
                "SELECT id, source_post_id, canonical_post_url, author_name, author_headline, "
                "company, post_text, author_url, detected_at, post_published_at, is_duplicate, status "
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

    if post.get("is_duplicate"):
        return {"post_id": post_id, "status": "duplicate"}

    scored = asyncio.run(
        score_post_preview(
            post_text=str(post.get("post_text") or ""),
            author_name=str(post.get("author_name") or ""),
            author_headline=str(post.get("author_headline") or ""),
            published_at=post.get("post_published_at") or post.get("detected_at"),
            use_llm=True,
        )
    )
    analysis = AnalysisResult.model_validate(scored["result"])

    # Determine status from strict 0-100 priority tier
    if analysis.priority == "REJECT" or (not analysis.is_external_buyer and analysis.lead_score < 50):
        new_status = "ignored"
    elif analysis.priority == "REVIEW" or not analysis.is_external_buyer:
        new_status = "review"
    else:
        new_status = "qualified"

    matched_client_id: Optional[int] = None
    client_display_name = "none"
    match_obj: dict[str, Any] = {"client_id": None, "confidence": 0.0, "why": "Not evaluated"}
    drafted_comment: Optional[str] = None
    drafted_dm: Optional[str] = None

    if new_status in {"qualified", "review"}:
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
        if clients_payload:
            try:
                match_prompt = load_prompt(
                    "match_client.md",
                    requirement_json=analysis.model_dump_json(),
                    clients_json=json.dumps(clients_payload),
                )
                match = _call_and_parse_json_with_retry(
                    match_prompt, ClientMatch, post_id=post_id, step_name="match_client"
                )
                match_obj = match.model_dump()
                if match.client_id and match.confidence >= 0.5:
                    matched_client = next((c for c in clients_payload if c["id"] == match.client_id), None)
                    if matched_client:
                        matched_client_id = int(matched_client["id"])
                        client_display_name = (
                            "a similar client"
                            if matched_client.get("anonymised")
                            else str(matched_client["client_name"])
                        )
            except Exception as match_exc:
                logger.warning("Client matching skipped for post_id=%s: %s", post_id, match_exc)

    if new_status == "qualified":
        try:
            req_summary = json.dumps(
                {
                    "service_category": analysis.service_category,
                    "required_service": analysis.required_service,
                    "requirement_description": analysis.requirement_description,
                    "company_name": analysis.company_name,
                    "requirement_location": analysis.requirement_location,
                    "evidence_quote": analysis.evidence_quote,
                }
            )
            comment_prompt = load_prompt(
                "draft_comment.md",
                client_name=client_display_name,
                post_text=post["post_text"],
                match_json=req_summary,
            )
            drafted_comment = asyncio.run(call_llm(comment_prompt, temperature=0.35, max_tokens=220))

            dm_prompt = load_prompt(
                "draft_dm.md",
                post_text=post["post_text"],
                match_json=req_summary,
                comment_text=drafted_comment,
            )
            drafted_dm = asyncio.run(call_llm(dm_prompt, temperature=0.35, max_tokens=180))[:400]
        except Exception as draft_exc:
            logger.warning("Drafting comment/DM failed for post_id=%s: %s", post_id, draft_exc)

    llm_raw = {
        "stage": scored.get("stage"),
        "analysis": analysis.model_dump(),
        "match": match_obj,
        "drafted_comment": drafted_comment,
        "drafted_dm": drafted_dm,
    }

    with get_sync_session() as session:
        session.execute(
            text("DELETE FROM analyses WHERE post_id = :post_id"),
            {"post_id": post_id},
        )
        session.execute(
            text(
                "INSERT INTO analyses "
                "(post_id, role, skills, industry, lead_score, matched_client_id, priority, "
                "service_category, required_service, location, urgency, hiring_volume, "
                "buyer_intent, evidence_quote, contact_info, score_breakdown, matched_keywords, llm_raw) "
                "VALUES (:post_id, :role, :skills, :industry, :lead_score, :matched_client_id, :priority, "
                ":service_category, :required_service, :location, :urgency, :hiring_volume, "
                ":buyer_intent, :evidence_quote, :contact_info, CAST(:score_breakdown AS jsonb), :matched_keywords, CAST(:llm_raw AS jsonb))"
            ),
            {
                "post_id": post_id,
                "role": analysis.required_service or analysis.role,
                "skills": analysis.skills,
                "industry": analysis.company_industry or analysis.industry,
                "lead_score": analysis.lead_score,
                "matched_client_id": matched_client_id,
                "priority": analysis.priority,
                "service_category": analysis.service_category,
                "required_service": analysis.required_service,
                "location": analysis.requirement_location or analysis.company_location,
                "urgency": analysis.urgency,
                "hiring_volume": analysis.hiring_volume,
                "buyer_intent": analysis.buyer_intent,
                "evidence_quote": analysis.evidence_quote,
                "contact_info": analysis.contact_info,
                "score_breakdown": json.dumps(analysis.score_breakdown.model_dump()),
                "matched_keywords": analysis.matched_keywords,
                "llm_raw": json.dumps(llm_raw),
            },
        )
        session.execute(
            text(
                "UPDATE posts SET "
                "status = :status, "
                "company = COALESCE(NULLIF(company, ''), :company), "
                "author_headline = COALESCE(NULLIF(author_headline, ''), :designation), "
                "follow_up_status = CASE WHEN :status = 'qualified' THEN 'reviewing' WHEN :status = 'review' THEN 'reviewing' ELSE 'rejected' END, "
                "updated_at = NOW() "
                "WHERE id = :post_id"
            ),
            {
                "status": new_status,
                "company": analysis.company_name,
                "designation": analysis.author_designation,
                "post_id": post_id,
            },
        )

    write_audit_log_sync(
        "INFO",
        "analyser",
        f"Post #{post_id} -> {analysis.priority} ({analysis.lead_score}/100, intent={analysis.buyer_intent}, stage={scored.get('stage')}): {analysis.reason}",
        {
            "post_id": post_id,
            "priority": analysis.priority,
            "lead_score": analysis.lead_score,
            "buyer_intent": analysis.buyer_intent,
            "service_category": analysis.service_category,
        },
    )

    if new_status != "qualified":
        return {
            "post_id": post_id,
            "status": new_status,
            "priority": analysis.priority,
            "lead_score": analysis.lead_score,
            "buyer_intent": analysis.buyer_intent,
        }

    if post.get("author_url"):
        enrich_prospect.delay(str(post["author_url"]), post_id)

    try:
        post_link = str(post.get("canonical_post_url") or post.get("source_post_id") or "")
        if post_link.startswith("urn:li:"):
            post_link = f"https://www.linkedin.com/feed/update/{post_link}/"
        author_label = html.escape(str(post.get("author_name") or "LinkedIn User"))
        svc_label = html.escape(str(analysis.required_service or analysis.service_category))
        link_html = f'\n<a href="{html.escape(post_link, quote=True)}">View Post</a>' if post_link.startswith("http") else ""
        asyncio.run(
            send_html_alert(
                f"<b>[{analysis.priority}] Lead #{post_id} ({analysis.lead_score}/100)</b>\n"
                f"<b>Author:</b> {author_label}\n"
                f"<b>Need:</b> {svc_label}\n"
                f"<b>Evidence:</b> {html.escape(str(analysis.evidence_quote or analysis.reason))}"
                f"{link_html}"
            )
        )
    except Exception as tg_exc:
        logger.warning("Failed to send Telegram lead alert for post_id=%s: %s", post_id, tg_exc)

    execute_outreach.delay(post_id)
    return {
        "post_id": post_id,
        "status": "qualified",
        "priority": analysis.priority,
        "lead_score": analysis.lead_score,
        "matched_client_id": matched_client_id,
    }
