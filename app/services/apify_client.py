"""Apify API client for LinkedIn post discovery and profile enrichment."""

from __future__ import annotations

import logging
import os
from typing import Any

import httpx
from dotenv import load_dotenv

from app.models import write_audit_log_async

load_dotenv()

logger = logging.getLogger(__name__)

APIFY_BASE_URL = "https://api.apify.com/v2"
LINKEDIN_POST_ACTOR = "memo23~linkedin-posts-scraper"
DEFAULT_PROFILE_ACTOR = "dev_fusion~Linkedin-Profile-Scraper"
DEFAULT_LEAD_ACTOR = "pipelinelabs~lead-scraper-apollo-zoominfo-lusha-ppe"
FREE_TIER_MAX_RESULTS = 5
LEAD_SCRAPER_MAX_RESULTS = 50

PIPELINELABS_INDUSTRIES = {
    x.lower(): x
    for x in [
        "Accounting", "Agriculture", "Airlines/Aviation", "Animation", "Apparel & Fashion",
        "Architecture & Planning", "Automotive", "Aviation & Aerospace", "Banking",
        "Biotechnology", "Broadcast Media", "Building Materials", "Capital Markets",
        "Chemicals", "Civil Engineering", "Commercial Real Estate",
        "Computer & Network Security", "Computer Games", "Computer Hardware",
        "Computer Networking", "Computer Software", "Construction", "Consumer Electronics",
        "Consumer Goods", "Consumer Services", "Defense & Space", "Design", "E-Learning",
        "Education Management", "Electrical/Electronic Manufacturing", "Entertainment",
        "Environmental Services", "Events Services", "Financial Services",
        "Food & Beverages", "Food Production", "Furniture", "Government Administration",
        "Graphic Design", "Health, Wellness & Fitness", "Higher Education",
        "Hospital & Health Care", "Hospitality", "Human Resources",
        "Industrial Automation", "Information Services",
        "Information Technology & Services", "Insurance", "Internet",
        "Investment Banking", "Investment Management", "Law Practice", "Legal Services",
        "Leisure, Travel & Tourism", "Logistics & Supply Chain",
        "Luxury Goods & Jewelry", "Machinery", "Management Consulting", "Market Research",
        "Marketing & Advertising", "Mechanical or Industrial Engineering",
        "Media Production", "Medical Devices", "Medical Practice", "Mental Health Care",
        "Mining & Metals", "Non-Profit Organization Management", "Oil & Energy",
        "Online Media", "Outsourcing/Offshoring", "Pharmaceuticals", "Photography",
        "Professional Training & Coaching", "Public Relations & Communications",
        "Publishing", "Real Estate", "Recreation & Sports", "Renewables & Environment",
        "Research", "Restaurants", "Retail", "Security & Investigations",
        "Semiconductors", "Staffing & Recruiting", "Telecommunications",
        "Transportation/Trucking/Railroad", "Utilities",
        "Venture Capital & Private Equity", "Warehousing", "Wholesale",
        "Wine & Spirits", "Wireless", "Writing & Editing",
    ]
}

INDUSTRY_ALIASES = {
    "saas": "Computer Software",
    "software": "Computer Software",
    "tech": "Information Technology & Services",
    "it": "Information Technology & Services",
    "fintech": "Financial Services",
    "finance": "Financial Services",
    "healthcare": "Hospital & Health Care",
    "healthtech": "Hospital & Health Care",
    "hr": "Human Resources",
    "recruiting": "Staffing & Recruiting",
    "staffing": "Staffing & Recruiting",
    "ecommerce": "Retail",
    "e-commerce": "Retail",
    "ai": "Computer Software",
}

COUNTRY_ALIASES = {
    "us": "United States",
    "usa": "United States",
    "u.s.": "United States",
    "u.s.a.": "United States",
    "america": "United States",
    "uk": "United Kingdom",
    "u.k.": "United Kingdom",
    "england": "United Kingdom",
    "uae": "United Arab Emirates",
    "india": "India",
    "canada": "Canada",
    "australia": "Australia",
    "germany": "Germany",
    "singapore": "Singapore",
    "france": "France",
    "netherlands": "Netherlands",
    "spain": "Spain",
    "italy": "Italy",
    "brazil": "Brazil",
    "mexico": "Mexico",
    "south africa": "South Africa",
    "ireland": "Ireland",
    "japan": "Japan",
    "israel": "Israel",
    "poland": "Poland",
}


def _normalize_actor_id(actor_id: str) -> str:
    """Convert Apify 'owner/actor' notation into API 'owner~actor' format."""
    return actor_id.strip().replace("/", "~")


class MissingCredentialError(RuntimeError):
    """Raised when APIFY_TOKEN is missing from environment."""


def _get_apify_token() -> str:
    token = os.getenv("APIFY_TOKEN", "").strip()
    if not token:
        raise MissingCredentialError("MISSING_CREDENTIAL_APIFY_TOKEN")
    return token


async def run_linkedin_post_scraper(
    queries: list[str],
    max_results: int = FREE_TIER_MAX_RESULTS,
) -> list[dict[str, Any]]:
    """Run Apify memo23/linkedin-posts-scraper and enforce the 5-result free-tier cap."""
    try:
        token = _get_apify_token()
    except MissingCredentialError as exc:
        await write_audit_log_async(
            level="ERROR",
            service="apify_client",
            message=str(exc),
            meta={},
        )
        raise

    if max_results > FREE_TIER_MAX_RESULTS:
        logger.warning(
            "Requested max_results=%s exceeds Apify free-tier cap (%s); enforcing cap.",
            max_results,
            FREE_TIER_MAX_RESULTS,
        )
    capped_max = min(max(1, max_results), FREE_TIER_MAX_RESULTS)

    monitor_name = os.getenv("APIFY_MONITOR_NAME", "").strip()
    actor_input: dict[str, Any] = {
        "searchQueries": queries,
        "maxItems": capped_max,
        "maxPostsPerQuery": capped_max,
        "onlyNewPosts": True,
    }
    if monitor_name:
        actor_input["dedupeStoreName"] = monitor_name

    url = f"{APIFY_BASE_URL}/acts/{LINKEDIN_POST_ACTOR}/run-sync-get-dataset-items"
    async with httpx.AsyncClient(timeout=120.0) as client:
        response = await client.post(
            url,
            params={"token": token},
            json=actor_input,
        )
        if response.status_code == 402:
            logger.warning("Apify free-tier monthly credit exhausted (HTTP 402).")
            await write_audit_log_async(
                level="WARNING",
                service="apify_client",
                message="apify_free_tier_limit_reached",
                meta={"status_code": 402},
            )
            return []
        response.raise_for_status()
        items = response.json()

    if not isinstance(items, list):
        return []

    if len(items) >= FREE_TIER_MAX_RESULTS:
        logger.warning(
            "Apify LinkedIn post scraper returned %s item(s), hitting the free-tier cap of %s.",
            len(items),
            FREE_TIER_MAX_RESULTS,
        )

    return items[:capped_max]


async def run_linkedin_profile_scraper(profile_url: str) -> dict[str, Any]:
    """Run Apify LinkedIn profile scraper and return available fields without fabricating missing data."""
    try:
        token = _get_apify_token()
    except MissingCredentialError as exc:
        await write_audit_log_async(
            level="ERROR",
            service="apify_client",
            message=str(exc),
            meta={"profile_url": profile_url},
        )
        raise

    profile_actor = _normalize_actor_id(
        os.getenv("APIFY_PROFILE_ACTOR", DEFAULT_PROFILE_ACTOR) or DEFAULT_PROFILE_ACTOR
    )
    url = f"{APIFY_BASE_URL}/acts/{profile_actor}/run-sync-get-dataset-items"
    actor_input = {
        "profileUrls": [profile_url],
        "urls": [profile_url],
        "startUrls": [{"url": profile_url}],
    }

    async with httpx.AsyncClient(timeout=120.0) as client:
        response = await client.post(
            url,
            params={"token": token},
            json=actor_input,
        )
        if response.status_code == 402:
            logger.warning("Apify free-tier limit reached while enriching %s", profile_url)
            await write_audit_log_async(
                level="WARNING",
                service="apify_client",
                message="apify_free_tier_limit_reached",
                meta={"profile_url": profile_url, "status_code": 402},
            )
            return {
                "linkedin_profile_url": profile_url,
                "name": None,
                "headline": None,
                "company": None,
                "company_headcount": None,
                "company_industry": None,
                "enrichment_source": "apify_free",
                "raw_enrichment": {},
            }
        response.raise_for_status()
        items = response.json()

    raw: dict[str, Any] = items[0] if isinstance(items, list) and items else {}

    name = raw.get("fullName") or raw.get("name")
    if not name and (raw.get("firstName") or raw.get("lastName")):
        name = " ".join(
            part for part in [raw.get("firstName"), raw.get("lastName")] if part
        ).strip() or None

    headline = raw.get("headline") or raw.get("title") or raw.get("jobTitle")
    company = raw.get("companyName") or raw.get("company")
    if not company and isinstance(raw.get("experiences"), list) and raw["experiences"]:
        first_exp = raw["experiences"][0]
        if isinstance(first_exp, dict):
            company = first_exp.get("companyName") or first_exp.get("company")

    headcount = raw.get("companyHeadcount") or raw.get("companySize")
    industry = raw.get("companyIndustry") or raw.get("industry")

    return {
        "linkedin_profile_url": profile_url,
        "name": name,
        "headline": headline,
        "company": company,
        "company_headcount": str(headcount) if headcount is not None else None,
        "company_industry": industry,
        "enrichment_source": "apify_free",
        "raw_enrichment": raw,
    }


async def run_b2b_lead_scraper(
    *,
    titles: list[str] | None = None,
    industries: list[str] | None = None,
    countries: list[str] | None = None,
    company_names: list[str] | None = None,
    has_email: bool = True,
    total_results: int = 10,
) -> list[dict[str, Any]]:
    """Run pipelinelabs/lead-scraper-apollo-zoominfo-lusha-ppe with conservative credit caps."""
    try:
        token = _get_apify_token()
    except MissingCredentialError as exc:
        await write_audit_log_async(
            level="ERROR",
            service="apify_client",
            message=str(exc),
            meta={},
        )
        raise

    capped_total = min(max(1, int(total_results)), LEAD_SCRAPER_MAX_RESULTS)
    lead_actor = _normalize_actor_id(
        os.getenv("APIFY_LEAD_ACTOR", DEFAULT_LEAD_ACTOR) or DEFAULT_LEAD_ACTOR
    )
    url = f"{APIFY_BASE_URL}/acts/{lead_actor}/run-sync-get-dataset-items"

    actor_input: dict[str, Any] = {
        "totalResults": capped_total,
        "hasEmail": bool(has_email),
        "includeTitleVariants": True,
    }
    if titles:
        actor_input["personTitleIncludes"] = [t.strip() for t in titles if t.strip()]
    if industries:
        valid_industries: list[str] = []
        keyword_industries: list[str] = []
        for raw_ind in industries:
            clean = raw_ind.strip()
            if not clean:
                continue
            low = clean.lower()
            if low in PIPELINELABS_INDUSTRIES:
                valid_industries.append(PIPELINELABS_INDUSTRIES[low])
            elif low in INDUSTRY_ALIASES:
                mapped = INDUSTRY_ALIASES[low]
                if mapped not in valid_industries:
                    valid_industries.append(mapped)
                keyword_industries.append(clean)
            else:
                keyword_industries.append(clean)
        if valid_industries:
            actor_input["companyIndustryIncludes"] = valid_industries
        if keyword_industries:
            actor_input["companyKeywordIncludes"] = keyword_industries
    if countries:
        valid_countries: list[str] = []
        for raw_cnt in countries:
            clean = raw_cnt.strip()
            if not clean:
                continue
            low = clean.lower()
            mapped = COUNTRY_ALIASES.get(low, clean)
            if mapped not in valid_countries:
                valid_countries.append(mapped)
        if valid_countries:
            actor_input["personLocationCountryIncludes"] = valid_countries
    if company_names:
        actor_input["companyNameIncludes"] = [n.strip() for n in company_names if n.strip()]

    async with httpx.AsyncClient(timeout=180.0) as client:
        response = await client.post(
            url,
            params={"token": token},
            json=actor_input,
        )
        if response.status_code == 402:
            await write_audit_log_async(
                level="WARNING",
                service="apify_client",
                message="apify_free_tier_limit_reached",
                meta={"actor": lead_actor, "status_code": 402},
            )
            return []
        if response.status_code >= 400:
            await write_audit_log_async(
                level="ERROR",
                service="apify_client",
                message=f"Apify {lead_actor} HTTP {response.status_code}: {response.text[:300]}",
                meta={"actor_input": actor_input},
            )
        response.raise_for_status()
        items = response.json()

    if not isinstance(items, list):
        return []

    leads: list[dict[str, Any]] = []
    for raw in items[:capped_total]:
        if not isinstance(raw, dict):
            continue
        linkedin_url = (
            raw.get("linkedinUrl")
            or raw.get("linkedin_url")
            or raw.get("personLinkedinUrl")
            or raw.get("linkedin")
            or ""
        ).strip()
        if linkedin_url and not linkedin_url.startswith(("http://", "https://")):
            linkedin_url = "https://" + linkedin_url.lstrip("/")

        email = (raw.get("email") or raw.get("workEmail") or raw.get("personalEmail") or "").strip() or None
        phone = (raw.get("phone") or raw.get("mobilePhone") or raw.get("corporatePhone") or "").strip() or None
        name = raw.get("fullName") or raw.get("name")
        if not name and (raw.get("firstName") or raw.get("lastName")):
            name = " ".join(p for p in [raw.get("firstName"), raw.get("lastName")] if p).strip() or None
        headline = raw.get("title") or raw.get("jobTitle") or raw.get("headline")
        company = raw.get("companyName") or raw.get("company") or raw.get("organizationName")
        headcount = raw.get("companySize") or raw.get("estimatedNumEmployees") or raw.get("companyHeadcount")
        raw_industry = raw.get("industry") or raw.get("companyIndustry")
        if isinstance(raw_industry, list):
            industry = ", ".join(str(x).strip() for x in raw_industry if str(x).strip()) or None
        else:
            industry = str(raw_industry).strip() if raw_industry else None

        profile_key = linkedin_url or (f"mailto:{email}" if email else "")
        if not profile_key:
            continue

        leads.append(
            {
                "linkedin_profile_url": profile_key,
                "name": name,
                "headline": headline,
                "company": company,
                "company_headcount": str(headcount) if headcount is not None else None,
                "company_industry": industry,
                "email": email,
                "phone": phone,
                "enrichment_source": "apify_pipelinelabs",
                "raw_enrichment": raw,
            }
        )
    return leads

