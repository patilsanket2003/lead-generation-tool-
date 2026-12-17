"""Configurable HR service catalogue, buying-intent keyword matcher, and smart query generator."""

from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path
from typing import Any, Optional

import redis
import yaml

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
HR_SERVICES_PATH = PROJECT_ROOT / "config" / "hr_services.yaml"
HR_CATALOGUE_REDIS_KEY = "bd_agent:hr_catalogue"

# Signals showing an employer is inviting external agencies / partners (exception for hiring posts)
_EXTERNAL_INVITE_RE = re.compile(
    r"\b(?:"
    r"staffing partner|recruitment partner|recruitment agenc(?:y|ies)|staffing agenc(?:y|ies)|"
    r"hiring partner|manpower (?:partner|vendor|supplier|agenc(?:y|ies))|vendor empanelment|"
    r"empanel(?:ling)?|vendor network|approved vendor|preferred supplier|rfp|rfq|tender|"
    r"payroll outsourcing|third[- ]party payroll|rpo provider|eor provider|peo provider|"
    r"compliance consultant|hr outsourcing|external (?:recruitment )?support|"
    r"recruitment vendor|staffing vendor|hr consultancy|training partner|corporate trainer|"
    r"interested agencies|recruitment consultants?|executive search firm|headhunter|"
    r"background verification vendor|bgv vendor"
    r")\b",
    re.IGNORECASE,
)

_ORDINARY_JOB_VACANCY_RE = re.compile(
    r"\b(?:"
    r"we(?:'re| are) hiring|urgent hiring|job description|apply now|send (?:your |ur )?(?:updated )?(?:resume|cv)|"
    r"share (?:your |ur )?(?:updated )?(?:resume|cv)|walk[- ]?in interview|notice period|"
    r"years? of experience|interested candidates"
    r")\b",
    re.IGNORECASE,
)


def _redis_client() -> Optional[redis.Redis]:
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        return None
    try:
        return redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
    except Exception:
        return None


def load_hr_catalogue() -> dict[str, Any]:
    """Load configurable HR service catalogue, keyword libraries, and negative filters."""
    base: dict[str, Any] = {}
    if HR_SERVICES_PATH.exists():
        base = yaml.safe_load(HR_SERVICES_PATH.read_text(encoding="utf-8")) or {}

    client = _redis_client()
    if client:
        try:
            raw = client.get(HR_CATALOGUE_REDIS_KEY)
            if raw:
                override = json.loads(raw)
                if isinstance(override, dict):
                    base.update(override)
        except Exception as exc:
            logger.warning("Failed reading HR catalogue override from Redis: %s", exc)
    return base


def save_hr_catalogue(updates: dict[str, Any]) -> dict[str, Any]:
    """Persist runtime changes to services_catalogue / keyword_intelligence / negative_filters."""
    current = load_hr_catalogue()
    for key in ("services_catalogue", "keyword_intelligence", "negative_filters", "query_generator_defaults"):
        if key in updates and updates[key] is not None:
            current[key] = updates[key]

    client = _redis_client()
    if client:
        try:
            client.set(HR_CATALOGUE_REDIS_KEY, json.dumps(current))
        except Exception as exc:
            logger.warning("Failed saving HR catalogue override to Redis: %s", exc)

    try:
        HR_SERVICES_PATH.write_text(
            yaml.safe_dump(current, sort_keys=False, allow_unicode=True),
            encoding="utf-8",
        )
    except Exception as exc:
        logger.warning("Could not write hr_services.yaml: %s", exc)
    return current


def match_buying_intent_signals(post_text: str, author_headline: str = "") -> dict[str, Any]:
    """Stage-1 keyword & negative-filter inspection prior to semantic LLM evaluation."""
    text = (post_text or "").strip()
    low = re.sub(r"\s+", " ", text.lower())
    headline_low = (author_headline or "").lower()

    if len(low) < 25:
        return {
            "stage1_pass": False,
            "reject_category": "too_short",
            "reason": "Post text too short (<25 characters) for buying-intent classification.",
            "matched_keywords": [],
            "matched_categories": [],
        }

    catalogue = load_hr_catalogue()
    neg = catalogue.get("negative_filters") or {}

    # 1. Explicit "no agencies / no vendors" disqualification (strict rule)
    for phrase in neg.get("no_agency_phrases") or []:
        p = str(phrase).strip().lower()
        if p and p in low:
            return {
                "stage1_pass": False,
                "reject_category": "no_agencies_allowed",
                "reason": f"Author explicitly excluded agencies/vendors ('{phrase}').",
                "matched_keywords": [],
                "matched_categories": [],
            }

    has_external_invite = bool(_EXTERNAL_INVITE_RE.search(low))
    is_ordinary_vacancy = bool(_ORDINARY_JOB_VACANCY_RE.search(low))

    # 2. Job seekers / resume-sharing / OpenToWork
    for phrase in neg.get("job_seeker_phrases") or []:
        p = str(phrase).strip().lower()
        if p and p in low and not has_external_invite:
            return {
                "stage1_pass": False,
                "reject_category": "job_seeker",
                "reason": f"Individual job-seeker / open-to-work post ('{phrase}').",
                "matched_keywords": [],
                "matched_categories": [],
            }

    if "job seeker" in headline_low and not has_external_invite:
        return {
            "stage1_pass": False,
            "reject_category": "job_seeker",
                "reason": "Author headline indicates a job seeker without external agency demand.",
            "matched_keywords": [],
            "matched_categories": [],
        }

    # 3. Competing staffing/HR agencies selling their own services (SELLER, not BUYER)
    for pat in neg.get("seller_self_promo_patterns") or []:
        try:
            if re.search(str(pat), low):
                return {
                    "stage1_pass": False,
                    "reject_category": "competitor_seller",
                    "reason": "Competing staffing/HR agency promoting its own services (seller, not buyer).",
                    "matched_keywords": [],
                    "matched_categories": [],
                }
        except re.error:
            continue

    # 4. Ordinary internal job vacancies without ANY external agency/vendor/outsourcing request
    if is_ordinary_vacancy and not has_external_invite:
        return {
            "stage1_pass": False,
            "reject_category": "ordinary_job_vacancy",
            "reason": "Ordinary internal job vacancy inviting direct candidates, not external HR agencies/vendors.",
            "matched_keywords": [],
            "matched_categories": [],
        }

    # 5. Collect positive keyword matches from configurable keyword library
    kw_lib = catalogue.get("keyword_intelligence") or {}
    matched_keywords: list[str] = []
    matched_categories: list[str] = []
    for cat, phrases in kw_lib.items():
        for phrase in phrases or []:
            p = str(phrase).strip()
            if p and p.lower() in low:
                matched_keywords.append(p)
                if cat not in matched_categories:
                    matched_categories.append(cat)

    # Also match regex synonyms if phrasing varied slightly
    for m in _EXTERNAL_INVITE_RE.finditer(low):
        tok = m.group(0).strip()
        if tok and tok not in [k.lower() for k in matched_keywords]:
            matched_keywords.append(tok)

    return {
        "stage1_pass": True,
        "reject_category": None,
        "reason": "Passed Stage-1 pre-filter; eligible for semantic buyer-vs-seller AI classification.",
        "matched_keywords": matched_keywords[:12],
        "matched_categories": matched_categories,
        "has_external_invite": has_external_invite,
    }


def generate_smart_search_queries(
    qualified_posts_texts: Optional[list[str]] = None,
    include_locations: bool = True,
    max_queries: int = 18,
    syntax: str = "boolean",
) -> list[str]:
    """Generate high-signal buying-intent queries across HR services, procurement, and regions."""
    catalogue = load_hr_catalogue()
    defaults = catalogue.get("query_generator_defaults") or {}

    core_queries = [
        '"looking for" AND "recruitment agency"' if syntax == "boolean" else "looking for recruitment agency",
        '"vendor empanelment" AND "staffing"' if syntax == "boolean" else "vendor empanelment staffing",
        '"recruitment vendors" AND "required"' if syntax == "boolean" else "recruitment vendors required",
        '"staffing partners" AND "onboarding"' if syntax == "boolean" else "staffing partners onboarding",
        '"looking for" AND "manpower supplier"' if syntax == "boolean" else "looking for manpower supplier",
        '"payroll outsourcing" AND "partner"' if syntax == "boolean" else "payroll outsourcing partner",
        '"RFP" AND "recruitment services"' if syntax == "boolean" else "RFP recruitment services",
        '"interested agencies" AND "hiring"' if syntax == "boolean" else "interested agencies hiring",
        '"recommend" AND "HR consultancy"' if syntax == "boolean" else "recommend HR consultancy",
        '"looking for" AND "RPO partner"' if syntax == "boolean" else "looking for RPO partner",
        '"compliance consultant" OR "statutory compliance"' if syntax == "boolean" else "statutory compliance consultant required",
        '"corporate training" AND "partner"' if syntax == "boolean" else "looking for corporate training partner",
        '"share your company profile" AND "staffing"' if syntax == "boolean" else "share company profile staffing vendor",
        "staffing vendor chahiye",
    ]

    if include_locations:
        locs = list(defaults.get("locations") or ["India", "Mumbai", "Delhi NCR", "Bengaluru"])[:3]
        for loc in locs:
            q = f'"looking for staffing partner" AND "{loc}"' if syntax == "boolean" else f"looking for staffing partner {loc}"
            core_queries.append(q)

    # Dynamic expansion from phrases seen in previously qualified posts
    if qualified_posts_texts:
        combined = "\n".join(qualified_posts_texts).lower()
        dynamic_candidates = [
            ("bgv vendor", '"background verification" AND "vendor"'),
            ("eor", '"Employer of Record" AND "India"'),
            ("blue collar", '"blue collar" AND "manpower supplier"'),
            ("third-party payroll", '"third-party payroll" AND "partner"'),
            ("posh", '"POSH training" AND "vendor"'),
            ("sub-vendor", '"staffing" AND "vendor network"'),
        ]
        for needle, expansion in dynamic_candidates:
            if needle in combined:
                core_queries.append(expansion if syntax == "boolean" else needle)

    seen: set[str] = set()
    unique: list[str] = []
    for q in core_queries:
        clean = q.strip()
        if clean and clean.lower() not in seen:
            seen.add(clean.lower())
            unique.append(clean)
        if len(unique) >= max_queries:
            break
    return unique

