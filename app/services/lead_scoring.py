"""B2B HR consultancy buyer-intent scoring (0-100), deduplication helpers, and email waterfall."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Optional
from urllib.parse import urlparse

import httpx

from app.models.schemas import AnalysisResult, ScoreBreakdown
from app.services.keyword_intelligence import load_hr_catalogue, match_buying_intent_signals
from app.services.llm_client import call_llm, load_prompt

logger = logging.getLogger(__name__)

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_AGE_TOKEN_RE = re.compile(r"^(\d+)\s*(s|m|h|d|w|mo|yr)s?$", re.IGNORECASE)
_FREE_EMAIL_DOMAINS = {
    "gmail.com", "yahoo.com", "yahoo.in", "outlook.com", "hotmail.com",
    "rediffmail.com", "icloud.com", "proton.me", "protonmail.com",
}

_DECISION_MAKER_RE = re.compile(
    r"\b(?:founder|co-founder|ceo|coo|cfo|cto|chro|cpo|director|vp|vice president|"
    r"head of hr|hr head|head hr|talent acquisition|procurement|vendor manager|"
    r"operations head|plant head|gm hr|general manager)\b",
    re.IGNORECASE,
)


def extract_emails_from_text(text: str) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for raw in _EMAIL_RE.findall(text or ""):
        clean = raw.strip().strip(".,;:()[]<>").lower()
        if clean and "@" in clean and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out


def normalize_canonical_url(url: str) -> str:
    """Strip tracking parameters from LinkedIn/lnkd.in URLs for reliable deduplication."""
    clean = (url or "").strip()
    if not clean:
        return ""
    if clean.startswith("urn:li:"):
        return f"https://www.linkedin.com/feed/update/{clean}/"
    parsed = urlparse(clean)
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")
    return clean.split("?")[0].rstrip("/")


def normalize_text_for_hash(text: str) -> str:
    low = re.sub(r"https?://\S+", " ", (text or "").lower())
    low = re.sub(r"[^a-z0-9\s]", " ", low)
    return re.sub(r"\s+", " ", low).strip()


def normalize_content_hash(text: str) -> str:
    norm = normalize_text_for_hash(text)
    if not norm:
        return ""
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()


def token_jaccard_similarity(text_a: str, text_b: str) -> float:
    """Measure normalized word-shingle overlap for semantic/near-duplicate post detection."""
    ta = set(normalize_text_for_hash(text_a).split())
    tb = set(normalize_text_for_hash(text_b).split())
    if not ta or not tb:
        return 0.0
    inter = len(ta & tb)
    union = len(ta | tb)
    return inter / union if union else 0.0


def parse_post_age_to_datetime(
    post_age: Optional[str],
    reference_dt: Optional[datetime] = None,
) -> datetime:
    """Convert LinkedIn relative timestamps ('1m', '4h', '2d', '1w', 'now') or ISO strings to UTC."""
    now = reference_dt or datetime.now(timezone.utc)
    raw = (post_age or "").strip()
    if not raw:
        return now
    if raw.lower().startswith("now"):
        return now
    m = _AGE_TOKEN_RE.match(raw)
    if m:
        qty = int(m.group(1))
        unit = m.group(2).lower()
        delta = {
            "s": timedelta(seconds=qty),
            "m": timedelta(minutes=qty),
            "h": timedelta(hours=qty),
            "d": timedelta(days=qty),
            "w": timedelta(weeks=qty),
            "mo": timedelta(days=30 * qty),
            "yr": timedelta(days=365 * qty),
        }.get(unit, timedelta())
        return now - delta
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return now


def compute_freshness_points(published_at: Optional[datetime]) -> int:
    if not published_at:
        return 6
    now = datetime.now(timezone.utc)
    pub = published_at if published_at.tzinfo else published_at.replace(tzinfo=timezone.utc)
    age_hours = max(0.0, (now - pub).total_seconds() / 3600.0)
    if age_hours <= 24:
        return 10
    if age_hours <= 72:
        return 8
    if age_hours <= 168:
        return 6
    if age_hours <= 360:
        return 3
    return 1


def classify_priority(score: int, is_external_buyer: bool, buyer_intent: str) -> str:
    if not is_external_buyer and buyer_intent in {"SELLER", "JOB_SEEKER", "INTERNAL_HIRING", "EDUCATIONAL_OR_NOISE"}:
        return "REJECT"
    if is_external_buyer and score >= 90:
        return "HOT"
    if is_external_buyer and score >= 75:
        return "WARM"
    if score >= 50:
        return "REVIEW"
    return "REJECT"


def prefilter_post_text(post_text: str, author_headline: str = "") -> Optional[dict[str, Any]]:
    """Stage-1 negative filter returning ignore dict when post fails fast rules (0 LLM cost)."""
    res = match_buying_intent_signals(post_text, author_headline=author_headline)
    if not res["stage1_pass"]:
        return {
            "skip": True,
            "reject_category": res.get("reject_category") or "noise",
            "reason": res["reason"],
        }
    return None


def _finalize_analysis_result(
    parsed: AnalysisResult,
    post_text: str,
    author_headline: str,
    published_at: Optional[datetime],
    matched_keywords: list[str],
) -> AnalysisResult:
    """Apply strict 0-100 scoring math & prevent keyword-only score inflation."""
    sb = parsed.score_breakdown
    freshness_pts = compute_freshness_points(published_at)
    sb.post_freshness = freshness_pts

    emails = extract_emails_from_text(post_text)
    if emails and not parsed.extracted_emails:
        parsed.extracted_emails = emails
    if emails and not parsed.contact_info:
        parsed.contact_info = ", ".join(emails)

    if parsed.contact_info or emails or any(
        tok in (post_text or "").lower()
        for tok in ("share your company profile", "share proposal", "dm me", "reach out", "connect with us")
    ):
        sb.contact_or_response = max(sb.contact_or_response, 8 if not emails else 10)

    if _DECISION_MAKER_RE.search(f"{author_headline or ''} {parsed.author_designation or ''}"):
        sb.decision_maker_intent = max(sb.decision_maker_intent, 12)

    if parsed.buyer_intent != "BUYER" or not parsed.is_external_buyer:
        if parsed.buyer_intent == "UNCERTAIN":
            # Ambiguous large-hiring / expansion posts cap cleanly in REVIEW (50-68), never WARM/HOT
            sb.explicit_external_requirement = min(sb.explicit_external_requirement, 14)
            raw_total = min(68, max(50, sb.total())) if (parsed.hiring_volume or "100" in post_text or "expand" in post_text.lower()) else min(45, sb.total())
            parsed.is_external_buyer = False
            parsed.is_vendor_requirement = False
        else:
            sb.explicit_external_requirement = 0
            raw_total = min(39, sb.total())
            parsed.is_external_buyer = False
            parsed.is_vendor_requirement = False
    else:
        parsed.is_vendor_requirement = True
        # Ensure genuine buyer intent with high breakdown doesn't under-score due to LLM arithmetic
        raw_total = min(100, sb.total())
        if sb.explicit_external_requirement >= 28 and sb.service_catalogue_match >= 15 and raw_total < 75:
            raw_total = 75

    parsed.lead_score = int(max(0, min(100, raw_total)))
    parsed.priority = classify_priority(parsed.lead_score, parsed.is_external_buyer, parsed.buyer_intent)
    parsed.matched_keywords = matched_keywords or parsed.matched_keywords
    if not parsed.role and parsed.required_service:
        parsed.role = parsed.required_service
    if not parsed.industry and parsed.company_industry:
        parsed.industry = parsed.company_industry
    return parsed


def _heuristic_fallback_score(
    post_text: str,
    author_headline: str = "",
    published_at: Optional[datetime] = None,
    stage1: Optional[dict[str, Any]] = None,
) -> AnalysisResult:
    """Deterministic fallback buyer-intent rubric when LLM is disabled or unreachable."""
    s1 = stage1 or match_buying_intent_signals(post_text, author_headline=author_headline)
    low = (post_text or "").lower()
    emails = extract_emails_from_text(post_text)

    if not s1["stage1_pass"]:
        reject_cat = s1.get("reject_category") or "noise"
        intent = {
            "competitor_seller": "SELLER",
            "job_seeker": "JOB_SEEKER",
            "ordinary_job_vacancy": "INTERNAL_HIRING",
            "no_agencies_allowed": "INTERNAL_HIRING",
        }.get(reject_cat, "EDUCATIONAL_OR_NOISE")
        return AnalysisResult(
            buyer_intent=intent,
            is_external_buyer=False,
            is_vendor_requirement=False,
            service_category="noise",
            lead_score=10,
            priority="REJECT",
            reason=s1["reason"],
            extracted_emails=emails,
        )

    kws = s1.get("matched_keywords") or []
    cats = s1.get("matched_categories") or []

    # Check explicit buyer phrasing (looking/empanel/collaborate/recommend/partner/RFP/outsource)
    buyer_verb = bool(
        re.search(
            r"\b(?:looking for|seeking|inviting|empanel|onboarding|need|recommend|suggest|"
            r"collaborate with|expanding our vendor network|planning to outsource|rfp|rfq|tender)\b",
            low,
        )
    )
    has_external_noun = bool(s1.get("has_external_invite")) or bool(kws)

    if buyer_verb and has_external_noun:
        if any(x in cats for x in ("vendor_empanelment_and_procurement",)) or "empanel" in low or "vendor network" in low or "rfp" in low:
            svc_cat = "vendor_empanelment"
        elif any(x in cats for x in ("hr_outsourcing_and_payroll",)) or "payroll" in low or "compliance" in low or "training" in low or "posh" in low:
            svc_cat = "training_development" if ("training" in low or "posh" in low) else ("compliance_bgv" if ("compliance" in low or "bgv" in low) else "payroll_eor_peo")
        elif "rpo" in low or "workforce" in low:
            svc_cat = "rpo_workforce"
        else:
            svc_cat = "recruitment_staffing"

        sb = ScoreBreakdown(
            explicit_external_requirement=32 if ("empanel" in low or "vendor" in low or "recommend" in low or "payroll" in low) else 28,
            service_catalogue_match=18,
            decision_maker_intent=12 if _DECISION_MAKER_RE.search(author_headline or "") else 8,
            urgency_and_specificity=8 if any(t in low for t in ("urgent", "upcoming", "immediate", "bulk", "requirement", "expanding")) else 6,
            post_freshness=compute_freshness_points(published_at),
            contact_or_response=10 if emails else (8 if ("dm" in low or "share" in low or "reach out" in low or "connect" in low) else 4),
        )
        draft = AnalysisResult(
            buyer_intent="BUYER",
            is_external_buyer=True,
            is_vendor_requirement=True,
            service_category=svc_cat,
            required_service=kws[0] if kws else "External HR / Staffing Partner",
            requirement_description="Author is seeking external HR/staffing/payroll/compliance partners.",
            author_designation=author_headline[:80] if author_headline else None,
            urgency="active",
            evidence_quote=post_text[:180].strip(),
            contact_info=", ".join(emails) if emails else ("LinkedIn DM" if "dm" in low else None),
            reason="Explicit external HR vendor/partner buying intent detected.",
            score_breakdown=sb,
            matched_keywords=kws,
            extracted_emails=emails,
        )
        return _finalize_analysis_result(draft, post_text, author_headline, published_at, kws)

    # Ambiguous expansion / generic hiring volume without vendor invite
    if re.search(r"\b(?:expanding|planning to hire|hiring \d+|scaling team)\b", low):
        sb = ScoreBreakdown(
            explicit_external_requirement=10,
            service_catalogue_match=14,
            decision_maker_intent=10 if _DECISION_MAKER_RE.search(author_headline or "") else 6,
            urgency_and_specificity=8,
            post_freshness=compute_freshness_points(published_at),
            contact_or_response=6,
        )
        draft = AnalysisResult(
            buyer_intent="UNCERTAIN",
            is_external_buyer=False,
            is_vendor_requirement=False,
            service_category="ambiguous",
            required_service="Potential recruitment support",
            requirement_description="Team expansion / hiring mentioned, but external agency intent is not yet confirmed.",
            hiring_volume=None,
            reason="Expansion/hiring post without explicit external agency or vendor request (needs review).",
            score_breakdown=sb,
            matched_keywords=kws,
            extracted_emails=emails,
        )
        return _finalize_analysis_result(draft, post_text, author_headline, published_at, kws)

    return AnalysisResult(
        buyer_intent="EDUCATIONAL_OR_NOISE",
        is_external_buyer=False,
        is_vendor_requirement=False,
        service_category="noise",
        lead_score=15,
        priority="REJECT",
        reason="No clear external HR service procurement intent found.",
        extracted_emails=emails,
    )


async def score_post_preview(
    post_text: str,
    author_name: str = "",
    author_headline: str = "",
    post_age: str = "",
    published_at: Optional[datetime] = None,
    use_llm: bool = True,
) -> dict[str, Any]:
    """Run Stage-1 pre-filter + Stage-2 semantic AI buyer-vs-seller classification."""
    pub_dt = published_at or parse_post_age_to_datetime(post_age)
    s1 = match_buying_intent_signals(post_text, author_headline=author_headline)

    if not s1["stage1_pass"]:
        reject_cat = s1.get("reject_category") or "noise"
        intent = {
            "competitor_seller": "SELLER",
            "job_seeker": "JOB_SEEKER",
            "ordinary_job_vacancy": "INTERNAL_HIRING",
            "no_agencies_allowed": "INTERNAL_HIRING",
        }.get(reject_cat, "EDUCATIONAL_OR_NOISE")
        result = AnalysisResult(
            buyer_intent=intent,
            is_external_buyer=False,
            is_vendor_requirement=False,
            service_category="noise",
            lead_score=0,
            priority="REJECT",
            reason=s1["reason"],
            extracted_emails=extract_emails_from_text(post_text),
        )
        return {"stage": "prefilter", "prefiltered": True, "result": result.model_dump()}

    if use_llm:
        catalogue = load_hr_catalogue()
        svc_list = ", ".join(catalogue.get("services_catalogue") or [])
        prompt = load_prompt(
            "analyse_post.md",
            services_catalogue=svc_list,
            author_name=author_name or "Unknown",
            author_headline=author_headline or "Not available",
            post_age=post_age or pub_dt.isoformat(),
            post_text=post_text,
        )
        for temp in (0.1, 0.0):
            try:
                raw = await call_llm(
                    prompt,
                    temperature=temp,
                    response_format={"type": "json_object"},
                )
                cleaned = raw.strip()
                if cleaned.startswith("```"):
                    lines = cleaned.splitlines()
                    if lines and lines[0].startswith("```"):
                        lines = lines[1:]
                    if lines and lines[-1].strip() == "```":
                        lines = lines[:-1]
                    cleaned = "\n".join(lines).strip()
                parsed = AnalysisResult.model_validate(json.loads(cleaned))
                finalized = _finalize_analysis_result(
                    parsed,
                    post_text=post_text,
                    author_headline=author_headline,
                    published_at=pub_dt,
                    matched_keywords=s1.get("matched_keywords") or [],
                )
                return {"stage": "llm", "prefiltered": False, "result": finalized.model_dump()}
            except Exception as exc:
                logger.warning("Semantic LLM scoring attempt failed (temp=%s): %s", temp, exc)

    fallback = _heuristic_fallback_score(
        post_text,
        author_headline=author_headline,
        published_at=pub_dt,
        stage1=s1,
    )
    return {"stage": "heuristic_fallback", "prefiltered": False, "result": fallback.model_dump()}


async def _check_domain_mx(client: httpx.AsyncClient, domain: str) -> list[str]:
    """Query Cloudflare DNS-over-HTTPS for MX records (zero extra dependencies)."""
    try:
        resp = await client.get(
            "https://cloudflare-dns.com/dns-query",
            params={"name": domain, "type": "MX"},
            headers={"Accept": "application/dns-json"},
            timeout=6.0,
        )
        if resp.status_code != 200:
            return []
        answers = resp.json().get("Answer") or []
        return [str(a.get("data") or "").strip() for a in answers if a.get("data")]
    except Exception:
        return []


async def enrich_company_email_waterfall(
    company_name: str = "",
    company_website: str = "",
    author_name: str = "",
    post_text: str = "",
    external_links: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Discover public company HR emails and MX-checked email patterns without LinkedIn cookies."""
    post_emails = extract_emails_from_text(post_text)

    domain = ""
    website_url = (company_website or "").strip()
    if website_url and not website_url.startswith("http"):
        website_url = "https://" + website_url

    for em in post_emails:
        dom = em.split("@", 1)[-1].lower()
        if dom not in _FREE_EMAIL_DOMAINS:
            domain = dom
            break

    if not domain and website_url:
        host = urlparse(website_url).netloc.lower().removeprefix("www.")
        if host and "linkedin.com" not in host and "lnkd.in" not in host:
            domain = host

    if not domain and external_links:
        for link in external_links:
            host = urlparse(link).netloc.lower().removeprefix("www.")
            if host and "linkedin.com" not in host and "lnkd.in" not in host and "." in host:
                domain = host
                website_url = f"https://{host}"
                break

    site_emails: list[str] = []
    mx_records: list[str] = []
    guessed_patterns: list[str] = []

    if domain:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=7.0,
            headers={"User-Agent": "Mozilla/5.0 (compatible; ZodiacHRBot/1.0)"},
        ) as client:
            mx_records = await _check_domain_mx(client, domain)
            base_url = website_url or f"https://{domain}"
            for path in ("", "/contact", "/contact-us", "/careers"):
                try:
                    target = base_url.rstrip("/") + path
                    r = await client.get(target)
                    if r.status_code == 200 and "text/html" in r.headers.get("content-type", ""):
                        for em in extract_emails_from_text(r.text):
                            if em not in site_emails and not em.endswith((".png", ".jpg", ".svg")):
                                site_emails.append(em)
                except Exception:
                    continue

        parts = [re.sub(r"[^a-z]", "", p.lower()) for p in (author_name or "").split() if p.strip()]
        parts = [p for p in parts if len(p) >= 2]
        if mx_records and len(parts) >= 2:
            first, last = parts[0], parts[-1]
            guessed_patterns = [
                f"{first}.{last}@{domain}",
                f"{first}@{domain}",
                f"{first[0]}{last}@{domain}",
                f"hr@{domain}",
            ]

    return {
        "company_name": company_name,
        "domain": domain,
        "mx_valid": bool(mx_records),
        "mx_records": mx_records[:3],
        "post_emails": post_emails,
        "website_emails": site_emails[:10],
        "pattern_candidates": guessed_patterns,
        "best_email": (post_emails[0] if post_emails else (site_emails[0] if site_emails else (guessed_patterns[0] if guessed_patterns else ""))),
    }
