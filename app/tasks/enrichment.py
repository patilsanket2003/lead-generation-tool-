"""Enrichment task: fetches LinkedIn profile details via Apify and upserts prospects."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any

from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, is_feature_enabled, write_audit_log_sync
from app.services.apify_client import (
    MissingCredentialError,
    run_b2b_lead_scraper,
    run_linkedin_profile_scraper,
)
from app.services.free_scraper import free_enrich_profile, free_search_people
from app.services.lead_scoring import enrich_company_email_waterfall
from app.services.scraper_guard import get_scraper_provider
from app.services.telegram_client import send_text_alert_sync

logger = logging.getLogger(__name__)


def _append_to_google_sheet(prospect: dict[str, Any]) -> None:
    """Optionally append prospect row to Google Sheets when GOOGLE_SHEETS_ENABLED=true."""
    if os.getenv("GOOGLE_SHEETS_ENABLED", "").strip().lower() != "true":
        return

    creds_json = os.getenv("GOOGLE_SHEETS_CREDENTIALS_JSON", "").strip()
    sheet_id = os.getenv("GOOGLE_SHEET_ID", "").strip()
    if not creds_json or not sheet_id:
        write_audit_log_sync(
            level="WARNING",
            service="enrichment",
            message="MISSING_CREDENTIAL_GOOGLE_SHEETS",
            meta={"has_credentials": bool(creds_json), "has_sheet_id": bool(sheet_id)},
        )
        return

    try:
        import gspread  # type: ignore[import-not-found]
        from google.oauth2.service_account import Credentials  # type: ignore[import-not-found]

        scopes = ["https://www.googleapis.com/auth/spreadsheets"]
        info = json.loads(creds_json)
        creds = Credentials.from_service_account_info(info, scopes=scopes)
        client = gspread.authorize(creds)
        sheet = client.open_by_key(sheet_id).sheet1
        sheet.append_row(
            [
                prospect.get("linkedin_profile_url") or "",
                prospect.get("name") or "",
                prospect.get("headline") or "",
                prospect.get("company") or "",
                prospect.get("company_headcount") or "",
                prospect.get("company_industry") or "",
                prospect.get("enrichment_source") or "",
            ]
        )
    except Exception as exc:
        write_audit_log_sync(
            level="WARNING",
            service="enrichment",
            message=f"Google Sheets export skipped due to error: {exc}",
            meta={"profile_url": prospect.get("linkedin_profile_url")},
        )


@celery_app.task(name="app.tasks.enrichment.enrich_prospect")
def enrich_prospect(profile_url: str, post_id: int) -> dict[str, Any]:
    """Enrich a LinkedIn author profile and link it to post_id via post_prospects."""
    if not is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", default=False):
        write_audit_log_sync(
            "INFO",
            "enrichment",
            "LinkedIn enrichment scraping disabled (ENABLE_LINKEDIN_SCRAPING!=true).",
            {"post_id": post_id},
        )
        return {"status": "disabled", "post_id": post_id}

    provider = get_scraper_provider()
    if provider in {"stealth", "hybrid"}:
        with get_sync_session() as session:
            post_row = session.execute(
                text("SELECT author_name, author_headline, company, post_text FROM posts WHERE id = :post_id"),
                {"post_id": post_id},
            ).mappings().first()
        post_dict = dict(post_row) if post_row else {}
        enriched: dict[str, Any] = {
            "linkedin_profile_url": profile_url,
            "name": post_dict.get("author_name"),
            "headline": post_dict.get("author_headline"),
            "company": post_dict.get("company"),
            "company_headcount": None,
            "company_industry": None,
            "enrichment_source": "stealth_waterfall",
            "raw_enrichment": {},
        }
        try:
            prof = asyncio.run(free_enrich_profile(profile_url=profile_url, enforce_guard=True))
            enriched["name"] = prof.get("full_name") or enriched["name"]
            enriched["headline"] = prof.get("headline") or enriched["headline"]
            enriched["company"] = prof.get("current_company") or enriched["company"]
            enriched["raw_enrichment"] = prof
            enriched["enrichment_source"] = "stealth_browser"
        except Exception as exc:
            # Safe quota/proxy/schedule skip: fall back to zero-LinkedIn-risk email waterfall
            wf = asyncio.run(
                enrich_company_email_waterfall(
                    company_name=str(enriched["company"] or ""),
                    author_name=str(enriched["name"] or ""),
                    post_text=str(post_dict.get("post_text") or ""),
                )
            )
            enriched["raw_enrichment"] = {"email_waterfall": wf, "profile_visit_skipped": str(exc)}
    else:
        try:
            enriched = asyncio.run(run_linkedin_profile_scraper(profile_url))
        except MissingCredentialError as exc:
            write_audit_log_sync("ERROR", "enrichment", str(exc), {"profile_url": profile_url})
            raise

    headline = enriched.get("headline")
    company = enriched.get("company")
    name = enriched.get("name")
    enrichment_source = enriched.get("enrichment_source") or "apify_free"
    if provider == "apify" and (not headline or not company):
        enrichment_source = "apify_free_limited"

    with get_sync_session() as session:
        post_row = session.execute(
            text("SELECT author_name, author_headline, company FROM posts WHERE id = :post_id"),
            {"post_id": post_id},
        ).mappings().first()
        if post_row:
            if not name and post_row.get("author_name"):
                name = post_row["author_name"]
            if not headline and post_row.get("author_headline"):
                headline = post_row["author_headline"]
            if not company and post_row.get("company"):
                company = post_row["company"]

        payload = {
            "linkedin_profile_url": profile_url,
            "name": name,
            "headline": headline,
            "company": company,
            "company_headcount": enriched.get("company_headcount"),
            "company_industry": enriched.get("company_industry"),
            "enrichment_source": enrichment_source,
            "raw_enrichment": json.dumps(enriched.get("raw_enrichment") or {}),
        }

        row = session.execute(
            text(
                "INSERT INTO prospects "
                "(linkedin_profile_url, name, headline, company, company_headcount, company_industry, enrichment_source, raw_enrichment) "
                "VALUES (:linkedin_profile_url, :name, :headline, :company, :company_headcount, :company_industry, :enrichment_source, CAST(:raw_enrichment AS jsonb)) "
                "ON CONFLICT (linkedin_profile_url) DO UPDATE SET "
                "name = COALESCE(EXCLUDED.name, prospects.name), "
                "headline = COALESCE(EXCLUDED.headline, prospects.headline), "
                "company = COALESCE(EXCLUDED.company, prospects.company), "
                "company_headcount = COALESCE(EXCLUDED.company_headcount, prospects.company_headcount), "
                "company_industry = COALESCE(EXCLUDED.company_industry, prospects.company_industry), "
                "enrichment_source = EXCLUDED.enrichment_source, "
                "raw_enrichment = EXCLUDED.raw_enrichment, "
                "updated_at = NOW() "
                "RETURNING id"
            ),
            payload,
        ).first()

        prospect_id = int(row[0])
        session.execute(
            text(
                "INSERT INTO post_prospects (post_id, prospect_id) "
                "VALUES (:post_id, :prospect_id) "
                "ON CONFLICT (post_id, prospect_id) DO NOTHING"
            ),
            {"post_id": post_id, "prospect_id": prospect_id},
        )

    _append_to_google_sheet({**payload, "enrichment_source": enrichment_source})
    return {
        "post_id": post_id,
        "prospect_id": prospect_id,
        "enrichment_source": enrichment_source,
    }


@celery_app.task(name="app.tasks.enrichment.find_b2b_leads")
def find_b2b_leads(
    titles: list[str] | None = None,
    industries: list[str] | None = None,
    countries: list[str] | None = None,
    company_names: list[str] | None = None,
    has_email: bool = True,
    total_results: int = 10,
) -> dict[str, Any]:
    """Discover B2B contacts via pipelinelabs/lead-scraper-apollo-zoominfo-lusha-ppe and store in prospects."""
    if not is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", default=False):
        write_audit_log_sync(
            "INFO",
            "enrichment",
            "B2B lead scraping disabled (ENABLE_LINKEDIN_SCRAPING!=true).",
        )
        return {"status": "disabled", "saved": 0}

    provider = get_scraper_provider()
    if provider == "stealth":
        search_terms = " ".join([*(titles or []), *(industries or []), *(countries or []), *(company_names or [])]).strip() or "HR Manager India"
        try:
            res = asyncio.run(
                free_search_people(
                    keywords=search_terms,
                    max_results=min(10, int(total_results or 10)),
                    enforce_guard=True,
                )
            )
            leads = []
            for p in res.get("items") or []:
                if not p.get("profile_url"):
                    continue
                leads.append({
                    "linkedin_profile_url": p["profile_url"],
                    "name": p.get("name"),
                    "headline": p.get("headline"),
                    "company": p.get("current_or_past") or None,
                    "company_headcount": None,
                    "company_industry": ", ".join(industries or []) or None,
                    "enrichment_source": "stealth_people",
                    "raw_enrichment": p,
                })
        except Exception as exc:
            write_audit_log_sync("WARNING", "enrichment", f"Stealth people search skipped: {exc}")
            return {"status": "guarded_skip", "saved": 0, "reason": str(exc)}
    else:
        try:
            leads = asyncio.run(
                run_b2b_lead_scraper(
                    titles=titles,
                    industries=industries,
                    countries=countries,
                    company_names=company_names,
                    has_email=has_email,
                    total_results=total_results,
                )
            )
        except MissingCredentialError as exc:
            write_audit_log_sync("ERROR", "enrichment", str(exc))
            raise
        except Exception as exc:
            write_audit_log_sync(
                "ERROR",
                "enrichment",
                f"PipelineLabs lead search failed: {exc}",
                {"titles": titles or [], "industries": industries or [], "countries": countries or []},
            )
            raise

    saved_count = 0
    with get_sync_session() as session:
        for lead in leads:
            payload = {
                "linkedin_profile_url": lead["linkedin_profile_url"],
                "name": lead.get("name"),
                "headline": lead.get("headline"),
                "company": lead.get("company"),
                "company_headcount": lead.get("company_headcount"),
                "company_industry": lead.get("company_industry"),
                "enrichment_source": lead.get("enrichment_source") or "apify_pipelinelabs",
                "raw_enrichment": json.dumps(lead.get("raw_enrichment") or {}),
            }
            session.execute(
                text(
                    "INSERT INTO prospects "
                    "(linkedin_profile_url, name, headline, company, company_headcount, company_industry, enrichment_source, raw_enrichment) "
                    "VALUES (:linkedin_profile_url, :name, :headline, :company, :company_headcount, :company_industry, :enrichment_source, CAST(:raw_enrichment AS jsonb)) "
                    "ON CONFLICT (linkedin_profile_url) DO UPDATE SET "
                    "name = COALESCE(EXCLUDED.name, prospects.name), "
                    "headline = COALESCE(EXCLUDED.headline, prospects.headline), "
                    "company = COALESCE(EXCLUDED.company, prospects.company), "
                    "company_headcount = COALESCE(EXCLUDED.company_headcount, prospects.company_headcount), "
                    "company_industry = COALESCE(EXCLUDED.company_industry, prospects.company_industry), "
                    "enrichment_source = EXCLUDED.enrichment_source, "
                    "raw_enrichment = EXCLUDED.raw_enrichment, "
                    "updated_at = NOW()"
                ),
                payload,
            )
            saved_count += 1

    write_audit_log_sync(
        "INFO",
        "enrichment",
        f"PipelineLabs lead scraper saved {saved_count} contact(s).",
        {"saved": saved_count, "titles": titles or [], "industries": industries or []},
    )
    if saved_count > 0:
        try:
            send_text_alert_sync(
                f"Saved {saved_count} new B2B contact(s) in Contacts tab "
                f"(titles: {', '.join(titles or ['Any'])})."
            )
        except Exception as tg_exc:
            logger.warning("Failed to send Telegram contact alert: %s", tg_exc)
    return {"status": "ok", "saved": saved_count}

