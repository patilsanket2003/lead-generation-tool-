"""Celery task for isolated poster background generation, composition, QA, and approval delivery."""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any, Optional

from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, write_audit_log_sync
from app.services.image_providers import (
    ProceduralFallbackProvider,
    check_and_consume_image_quota,
    get_active_image_provider,
    get_image_provider,
    is_image_provider_enabled,
    is_procedural_fallback_allowed,
    record_provider_outcome,
)
from skills_poster.poster_builder import build_art_prompt, build_poster_spec, compose_poster_image

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
CANDIDATES_DIR = PROJECT_ROOT / ".sessions" / "post_media" / "candidates"


def _handle_image_failure_and_maybe_publish(job_id: int, draft_id: int, err: str) -> dict[str, Any]:
    """Record image failure and fall back cleanly to text-only publishing so JD production never stops."""
    auto_publish = False
    allow_fallback = True
    with get_sync_session() as session:
        session.execute(
            text(
                "UPDATE image_generation_jobs SET status = 'FAILED', error = :err, updated_at = NOW() "
                "WHERE id = :job_id AND status NOT IN ('ARCHIVED', 'REJECTED')"
            ),
            {"job_id": job_id, "err": err[:1000]},
        )
        draft_row = session.execute(
            text("SELECT id, draft_text, approved_text, auto_publish, allow_text_fallback, jd_email_id FROM post_drafts WHERE id = :id"),
            {"id": draft_id},
        ).mappings().first()
        if draft_row:
            auto_publish = bool(draft_row.get("auto_publish"))
            allow_fallback = bool(draft_row.get("allow_text_fallback", True))
            if allow_fallback:
                final_text = str(draft_row.get("approved_text") or draft_row.get("draft_text") or "").strip()
                new_status = "approved" if (auto_publish and final_text) else "awaiting_approval"
                session.execute(
                    text(
                        "UPDATE post_drafts SET with_image = FALSE, image_status = 'fallback_text', "
                        "status = :st, approved_text = COALESCE(approved_text, :txt), "
                        "approved_at = CASE WHEN :auto THEN COALESCE(approved_at, NOW()) ELSE approved_at END, "
                        "error = :err, updated_at = NOW() WHERE id = :draft_id"
                    ),
                    {
                        "draft_id": draft_id,
                        "st": new_status,
                        "txt": final_text,
                        "auto": auto_publish,
                        "err": f"Image unavailable ({err[:240]}); continuing text-only.",
                    },
                )
            else:
                session.execute(
                    text(
                        "UPDATE post_drafts SET image_status = 'failed', status = 'awaiting_approval', "
                        "error = :err, updated_at = NOW() WHERE id = :draft_id"
                    ),
                    {"draft_id": draft_id, "err": f"Poster generation failed: {err[:500]}"},
                )

    if allow_fallback and auto_publish:
        from app.services.post_studio import dispatch_draft_publications_sync

        dispatch_draft_publications_sync(draft_id)
        return {"status": "fallback_text_published", "draft_id": draft_id, "job_id": job_id, "error": err}

    _notify_poster_ready_sync(draft_id, ok=False, error=err)
    return {"status": "failed", "draft_id": draft_id, "job_id": job_id, "error": err}


def _mark_job_failed(job_id: int, draft_id: int, err: str) -> None:
    _handle_image_failure_and_maybe_publish(job_id, draft_id, err)


def _notify_poster_ready_sync(draft_id: int, ok: bool, error: Optional[str] = None) -> None:
    """Push ready poster preview (or failure notice) to Telegram / WhatsApp channels."""
    try:
        from app.services.post_studio import notify_draft_ready_sync

        notify_draft_ready_sync(draft_id, image_error=error if not ok else None)
    except Exception as exc:
        logger.warning("Failed sending poster-ready notification for draft #%s: %s", draft_id, exc)


@celery_app.task(
    name="app.tasks.image_gen.generate_poster_for_draft",
    autoretry_for=(),
)
def generate_poster_for_draft(draft_id: int, job_id: int) -> dict[str, Any]:
    """Claim QUEUED image job, generate background, compose branded poster, and notify approver."""
    if not is_image_provider_enabled():
        msg = "Image provider is currently disabled (ENABLE_IMAGE_PROVIDER=false)."
        with get_sync_session() as session:
            session.execute(
                text(
                    "UPDATE image_generation_jobs SET status = 'ARCHIVED', error = :err, updated_at = NOW() "
                    "WHERE id = :job_id AND status IN ('DRAFT', 'QUEUED', 'RUNNING')"
                ),
                {"job_id": job_id, "err": msg},
            )
        write_audit_log_sync("WARNING", "image_gen", msg, {"draft_id": draft_id, "job_id": job_id})
        res = _handle_image_failure_and_maybe_publish(job_id, draft_id, msg)
        return {"status": "provider_disabled", **res}

    with get_sync_session() as session:
        job = session.execute(
            text("SELECT * FROM image_generation_jobs WHERE id = :id"),
            {"id": job_id},
        ).mappings().first()
        if job is None:
            return {"status": "not_found", "job_id": job_id}
        job = dict(job)

        if job.get("status") in {"GENERATED", "REVIEWING", "PUBLISHED"} and job.get("composed_image_path"):
            return {
                "status": "already_completed",
                "draft_id": draft_id,
                "job_id": job_id,
                "image_path": job["composed_image_path"],
            }
        if job.get("status") in {"REJECTED", "ARCHIVED"}:
            return {"status": "skipped", "draft_id": draft_id, "job_id": job_id, "job_status": job["status"]}

        session.execute(
            text("UPDATE image_generation_jobs SET status = 'RUNNING', error = NULL, updated_at = NOW() WHERE id = :id"),
            {"id": job_id},
        )
        session.execute(
            text("UPDATE post_drafts SET image_status = 'generating', updated_at = NOW() WHERE id = :id"),
            {"id": draft_id},
        )

    snapshot = job.get("input_snapshot") or {}
    if isinstance(snapshot, str):
        snapshot = json.loads(snapshot)

    provider_name = str(job.get("provider_name") or get_active_image_provider()).strip()
    archetype = str(snapshot.get("archetype") or "ink_smoke")
    role_idea = str(snapshot.get("role_visual_idea") or "")
    art_prompt = str(snapshot.get("art_prompt") or build_art_prompt(archetype, role_idea))
    poster_spec = snapshot.get("poster_spec") or build_poster_spec(
        snapshot.get("raw_spec") or {}, archetype_key=archetype, draft_id=draft_id
    )

    job_dir = CANDIDATES_DIR / f"job_{job_id}"
    job_dir.mkdir(parents=True, exist_ok=True)
    raw_bg_path = job_dir / "bg_raw.png"
    composed_path = job_dir / "poster.png"
    spec_path = job_dir / "spec.json"

    try:
        provider = get_image_provider(provider_name)
        check_and_consume_image_quota(provider.provider_name)
        result = provider.generate(
            art_prompt,
            raw_bg_path,
            archetype=archetype,
            job_id=job_id,
            idempotency_key=str(job.get("idempotency_key") or f"job-{job_id}"),
        )
        record_provider_outcome(True)
    except Exception as exc:
        record_provider_outcome(False)
        if is_procedural_fallback_allowed() and provider_name != "procedural":
            logger.warning("Primary image provider '%s' failed (%s); falling back to procedural.", provider_name, exc)
            try:
                fb = ProceduralFallbackProvider()
                result = fb.generate(
                    art_prompt,
                    raw_bg_path,
                    archetype=archetype,
                    job_id=job_id,
                    idempotency_key=str(job.get("idempotency_key") or f"job-{job_id}"),
                )
                provider_name = "procedural"
            except Exception as fb_exc:
                err = f"{exc} | procedural fallback failed: {fb_exc}"
                write_audit_log_sync("ERROR", "image_gen", err, {"draft_id": draft_id, "job_id": job_id})
                return _handle_image_failure_and_maybe_publish(job_id, draft_id, err)
        else:
            err = str(exc)
            write_audit_log_sync("ERROR", "image_gen", f"Image job #{job_id} failed: {err}", {"draft_id": draft_id, "job_id": job_id})
            return _handle_image_failure_and_maybe_publish(job_id, draft_id, err)

    # Background written to candidate storage -> mark GENERATED
    with get_sync_session() as session:
        session.execute(
            text(
                "UPDATE image_generation_jobs "
                "SET status = 'GENERATED', provider_name = :pname, provider_request_id = :req_id, "
                "raw_image_path = :raw_path, updated_at = NOW() "
                "WHERE id = :id"
            ),
            {
                "id": job_id,
                "pname": provider_name,
                "req_id": result.provider_request_id,
                "raw_path": str(result.image_path),
            },
        )

    # Compose deterministic branded poster with Zodiac logo & typography
    ok, qa_report = compose_poster_image(poster_spec, result.image_path, composed_path, spec_out_path=spec_path)
    if not ok or not composed_path.exists():
        err = "Poster QA failed: " + "; ".join(qa_report.get("errors") or ["compose_poster exited non-zero"])
        write_audit_log_sync("ERROR", "image_gen", err, {"draft_id": draft_id, "job_id": job_id, "qa": qa_report})
        res = _handle_image_failure_and_maybe_publish(job_id, draft_id, err)
        return {"status": "qa_failed", **res}

    # LinkedIn image limit check (5MB)
    size_bytes = composed_path.stat().st_size
    if size_bytes > 5 * 1024 * 1024:
        from PIL import Image

        with Image.open(composed_path) as im:
            jpg_path = job_dir / "poster.jpg"
            im.convert("RGB").save(jpg_path, format="JPEG", quality=92, optimize=True)
            composed_path = jpg_path

    auto_publish_now = False
    with get_sync_session() as session:
        session.execute(
            text(
                "UPDATE image_generation_jobs "
                "SET status = 'REVIEWING', composed_image_path = :img_path, "
                "qa_report_json = CAST(:qa AS jsonb), error = NULL, updated_at = NOW() "
                "WHERE id = :id"
            ),
            {"id": job_id, "img_path": str(composed_path), "qa": json.dumps(qa_report)},
        )
        drow = session.execute(
            text("SELECT draft_text, approved_text, auto_publish FROM post_drafts WHERE id = :id"),
            {"id": draft_id},
        ).mappings().first()
        auto_publish_now = bool(drow and drow.get("auto_publish"))
        final_text = str((drow or {}).get("approved_text") or (drow or {}).get("draft_text") or "").strip()
        session.execute(
            text(
                "UPDATE post_drafts "
                "SET image_path = :img_path, image_status = 'ready', "
                "status = :st, approved_text = COALESCE(approved_text, :txt), "
                "approved_at = CASE WHEN :auto THEN COALESCE(approved_at, NOW()) ELSE approved_at END, "
                "poster_spec_json = CAST(:spec AS jsonb), error = NULL, updated_at = NOW() "
                "WHERE id = :id"
            ),
            {
                "id": draft_id,
                "img_path": str(composed_path),
                "spec": json.dumps(poster_spec),
                "st": "approved" if auto_publish_now else "awaiting_approval",
                "txt": final_text,
                "auto": auto_publish_now,
            },
        )

    write_audit_log_sync(
        "INFO",
        "image_gen",
        f"Composed poster #{job_id} for draft #{draft_id} via {provider_name}",
        {"draft_id": draft_id, "job_id": job_id, "provider": provider_name, "archetype": archetype},
    )
    if auto_publish_now:
        from app.services.post_studio import dispatch_draft_publications_sync

        dispatch_draft_publications_sync(draft_id)
        return {
            "status": "auto_dispatched",
            "draft_id": draft_id,
            "job_id": job_id,
            "provider_name": provider_name,
            "image_path": str(composed_path),
        }
    _notify_poster_ready_sync(draft_id, ok=True)
    return {
        "status": "reviewing",
        "draft_id": draft_id,
        "job_id": job_id,
        "provider_name": provider_name,
        "image_path": str(composed_path),
    }

