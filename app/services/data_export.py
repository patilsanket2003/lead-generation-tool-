"""Structured data extraction, normalization, validation, and multi-format export."""

from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
STRICT_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
PHONE_RE = re.compile(r"(?:\+\d{1,3}[\s.-]?)?(?:\(?\d{2,4}\)?[\s.-]?)\d{3,5}[\s.-]?\d{3,5}")
URL_RE = re.compile(r"https?://[^\s<>\"')\]]+")
FOLLOWERS_RE = re.compile(r"^([\d,]+)\s+followers?$", re.IGNORECASE)
HEADCOUNT_RE = re.compile(r"^\d[\d,\-\+\s]*$")

CONTACTS_COLUMNS: list[tuple[str, str]] = [
    ("id", "ID"),
    ("record_type", "Record Type"),
    ("name", "Name"),
    ("position", "Position / Role"),
    ("seniority", "Seniority"),
    ("department", "Department"),
    ("company", "Company"),
    ("followers", "Followers"),
    ("industry", "Industry"),
    ("headcount", "Headcount"),
    ("email", "Email"),
    ("email_status", "Email Status"),
    ("phone", "Phone"),
    ("location", "Location"),
    ("linkedin_profile_url", "LinkedIn Profile"),
    ("company_website", "Company Website"),
    ("company_linkedin", "Company LinkedIn"),
    ("founded_year", "Founded"),
    ("annual_revenue", "Annual Revenue"),
    ("funding", "Funding"),
    ("technologies", "Technologies"),
    ("source", "Source"),
    ("updated_at", "Last Updated"),
]

CONTACTS_PDF_COLUMNS: list[tuple[str, str, float]] = [
    ("record_type", "Type", 16),
    ("name", "Name", 28),
    ("position", "Position / Role", 34),
    ("company", "Company", 28),
    ("industry", "Industry", 32),
    ("email", "Email", 38),
    ("email_status", "Email Status", 21),
    ("location", "Location", 28),
    ("linkedin_profile_url", "Profile / Page", 52),
]

LEADS_COLUMNS: list[tuple[str, str]] = [
    ("id", "Post ID"),
    ("record_type", "Record Type"),
    ("author_name", "Author / Entity"),
    ("position", "Position / Role"),
    ("company", "Company"),
    ("email", "Email"),
    ("phone", "Phone"),
    ("author_profile_url", "LinkedIn Profile"),
    ("company_linkedin", "Company LinkedIn"),
    ("status", "Status"),
    ("priority", "Priority"),
    ("lead_score", "Score (0-100)"),
    ("service_category", "HR Service Category"),
    ("required_service", "Required HR Service"),
    ("buyer_intent", "Buyer Intent"),
    ("evidence_quote", "Buying-Intent Evidence"),
    ("urgency", "Urgency"),
    ("hiring_volume", "Hiring Volume"),
    ("location", "Requirement Location"),
    ("role", "Target Role"),
    ("skills", "Skills"),
    ("industry", "Industry"),
    ("reason", "AI Assessment"),
    ("matched_client", "Matched Client"),
    ("follow_up_status", "Follow-Up Status"),
    ("outreach_status", "Outreach Status"),
    ("reply_text", "Reply Received"),
    ("post_url", "Post Link"),
    ("extracted_links", "Links in Post"),
    ("post_text", "Post Text"),
    ("drafted_comment", "Drafted Comment"),
    ("drafted_dm", "Drafted DM"),
    ("source", "Source"),
    ("post_published_at", "Post Date"),
    ("detected_at", "Discovered At"),
]

LEADS_PDF_COLUMNS: list[tuple[str, str, float]] = [
    ("id", "ID", 9),
    ("record_type", "Type", 15),
    ("author_name", "Author / Entity", 25),
    ("position", "Position / Role", 32),
    ("company", "Company", 26),
    ("email", "Email", 32),
    ("status", "Status", 16),
    ("lead_score", "Score", 11),
    ("post_text", "Post Summary", 68),
    ("post_url", "Post Link", 43),
]

_ACRONYMS = {
    "ai", "api", "aws", "b2b", "b2c", "c2c", "c2h", "ceo", "cfo", "cio", "coo", "cto",
    "ehr", "erp", "fte", "gcc", "hr", "it", "llp", "llc", "qa", "saas", "sre", "ui",
    "ux", "uk", "us", "usa", "vp", "wfm",
}

_INDUSTRY_CANONICAL: dict[str, str] = {
    "ehr": "Electronic Health Record (EHR)",
    "electronic health record (ehr)": "Electronic Health Record (EHR)",
    "fintech": "FinTech",
    "finance": "Finance",
    "financial exchanges": "Financial Exchanges",
    "financial services": "Financial Services",
    "other financial services": "Financial Services",
    "health care": "Healthcare",
    "healthcare": "Healthcare",
    "health, wellness & fitness": "Health, Wellness & Fitness",
    "information services": "Information Services",
    "information technology": "Information Technology",
    "information technology & services": "Information Technology & Services",
    "saas": "SaaS",
    "software": "Software",
    "software & internet": "Software & Internet",
    "web hosting": "Web Hosting",
    "data integration": "Data Integration",
    "crowdfunding": "Crowdfunding",
    "online portals": "Online Portals",
    "marketing": "Marketing",
    "coupons": "Coupons",
    "credit cards": "Credit Cards",
    "payments": "Payments",
}

_TECH_CANONICAL: dict[str, str] = {
    "amazon aws": "Amazon AWS",
    "apache": "Apache",
    "asp net": "ASP.NET",
    "blue host": "Bluehost",
    "bluehost": "Bluehost",
    "contently": "Contently",
    "demandbase": "Demandbase",
    "doubleclick": "DoubleClick",
    "doubleclick conversion": "DoubleClick Conversion",
    "eloqua": "Eloqua",
    "facebook login": "Facebook Login",
    "facebook web custom audiences": "Facebook Custom Audiences",
    "facebook widget": "Facebook Widget",
    "gmail": "Gmail",
    "google adwords conversion": "Google Ads Conversion",
    "google analytics": "Google Analytics",
    "google apps": "Google Workspace / Apps",
    "google dynamic remarketing": "Google Dynamic Remarketing",
    "google font api": "Google Fonts API",
    "google tag manager": "Google Tag Manager",
    "joomla": "Joomla",
    "linkedin display ads formerly bizo": "LinkedIn Display Ads (Bizo)",
    "linkedin display ads  formerly bizo": "LinkedIn Display Ads (Bizo)",
    "microsoft iis": "Microsoft IIS",
    "microsoft-iis": "Microsoft IIS",
    "mixpanel": "Mixpanel",
    "mobile friendly": "Mobile Friendly",
    "nginx": "Nginx",
    "office 365": "Microsoft 365",
    "outlook": "Microsoft Outlook",
    "php 5 3": "PHP 5.3",
    "recaptcha": "reCAPTCHA",
    "route 53": "Amazon Route 53",
    "ruby on rails": "Ruby on Rails",
    "sendgrid": "SendGrid",
    "verisign": "VeriSign",
    "wordpress org": "WordPress.org",
    "zendesk": "Zendesk",
    "zopim": "Zopim (Zendesk Chat)",
}


def extract_emails(value: Optional[str]) -> list[str]:
    if not value:
        return []
    seen: list[str] = []
    for match in EMAIL_RE.findall(value):
        cleaned = match.strip().lower()
        if cleaned not in seen:
            seen.append(cleaned)
    return seen


def extract_phones(value: Optional[str]) -> list[str]:
    if not value:
        return []
    seen: list[str] = []
    for match in PHONE_RE.findall(value):
        digits = re.sub(r"\D", "", match)
        if 10 <= len(digits) <= 15:
            cleaned = re.sub(r"\s+", " ", match.strip())
            if cleaned not in seen:
                seen.append(cleaned)
    return seen


def extract_urls(value: Optional[str]) -> list[str]:
    if not value:
        return []
    seen: list[str] = []
    for match in URL_RE.findall(value):
        cleaned = match.rstrip(".,;:!?")
        if cleaned not in seen:
            seen.append(cleaned)
    return seen


def normalize_url(value: Any) -> str:
    s = str(value or "").strip()
    if not s:
        return ""
    if s.startswith("http://") or s.startswith("https://"):
        return s
    if "." in s and " " not in s:
        return f"https://{s}"
    return ""


def domain_from_url(value: str) -> str:
    if not value:
        return ""
    try:
        parsed = urlparse(value)
        host = parsed.netloc.lower()
        if host.startswith("www."):
            host = host[4:]
        return host or value
    except Exception:
        return value


def resolve_post_url(source_post_id: Any) -> str:
    s = str(source_post_id or "").strip()
    if not s:
        return ""
    if s.startswith("http://") or s.startswith("https://"):
        return s
    if s.startswith("urn:li:"):
        return f"https://www.linkedin.com/feed/update/{s}/"
    return s


def _smart_title_word(word: str) -> str:
    if not word:
        return ""
    low = word.lower()
    if low in _ACRONYMS:
        return low.upper()
    if low in {"pvt", "ltd", "inc", "co"}:
        return word.capitalize()
    if low == "at" or low == "of" or low == "and" or low == "for" or low == "in" or low == "on":
        return low
    # Preserve intentional mixed-case words such as "ZIVENTRA", "jobmojo.ai", "QGroup", "SaaS"
    if any(c.isupper() for c in word[1:]) or "." in word:
        return word
    return word.capitalize()


def normalize_person_name(value: Any) -> str:
    raw = re.sub(r"\s+", " ", str(value or "").strip())
    raw = re.sub(r"[\s.]+$", "", raw) if raw.endswith(" .") else raw.strip()
    if not raw:
        return ""
    parts = raw.split(" ")
    out: list[str] = []
    for idx, token in enumerate(parts):
        # Short all-consonant initials like "Tp", "R", "K"
        alpha = re.sub(r"[^A-Za-z]", "", token)
        if 1 <= len(alpha) <= 2 and all(ch.lower() not in "aeiouy" for ch in alpha):
            out.append(token.upper())
        elif token.isupper() and len(token) > 2:
            out.append(token.capitalize())
        elif token.islower() or (idx > 0 and token == token.lower()):
            out.append(token.capitalize())
        else:
            out.append(token)
    return " ".join(out)


def normalize_company_name(value: Any) -> str:
    raw = re.sub(r"\s+", " ", str(value or "").strip()).strip(" ,|-")
    if not raw:
        return ""
    if any(c.isupper() for c in raw) and not raw.isupper():
        # Clean common abbreviations even inside mixed-case headlines
        raw = re.sub(r"\bsolutions\b", "Solutions", raw)
        raw = re.sub(r"\bpvt\.?\s*ltd\.?", "Pvt. Ltd.", raw, flags=re.IGNORECASE)
        return raw

    words = raw.split(" ")
    normalized: list[str] = []
    for i, w in enumerate(words):
        low = w.lower().rstrip(".")
        if low == "llc":
            normalized.append("LLC")
        elif low == "llp":
            normalized.append("LLP")
        elif low == "pvt":
            normalized.append("Pvt.")
        elif low == "ltd":
            normalized.append("Ltd.")
        elif low == "inc":
            normalized.append("Inc.")
        elif low in _ACRONYMS:
            normalized.append(low.upper())
        elif "." in w and w.islower():
            normalized.append(w)
        else:
            normalized.append(_smart_title_word(w) if i == 0 or w.islower() else w)
    return " ".join(normalized)


def normalize_job_title(value: Any) -> str:
    raw = re.sub(r"\s+", " ", str(value or "").strip()).strip(" ,|-")
    if not raw:
        return ""
    if raw.endswith("…") or raw.endswith("..."):
        return raw  # Preserve source truncation verbatim without fabricating
    words = raw.split(" ")
    out: list[str] = []
    for i, w in enumerate(words):
        clean = w.strip()
        low = clean.lower().rstrip(".,")
        if low == "sr":
            out.append("Sr.")
        elif low == "jr":
            out.append("Jr.")
        elif low in _ACRONYMS:
            out.append(low.upper())
        elif i > 0 and low in {"and", "or", "of", "for", "in", "on", "to"}:
            out.append(low)
        elif clean.islower():
            out.append(clean.capitalize())
        else:
            out.append(clean)
    return " ".join(out)


def split_headline_role_company(
    headline: Any,
    existing_company: Any = None,
    is_company_record: bool = False,
) -> tuple[str, str, str]:
    """Return (normalized_position, normalized_company, follower_count)."""
    raw = re.sub(r"\s+", " ", str(headline or "").strip())
    comp = normalize_company_name(existing_company)

    if not raw:
        return "", comp, ""

    m_fol = FOLLOWERS_RE.match(raw)
    if m_fol:
        return "", comp, m_fol.group(1)

    if is_company_record:
        return "", comp, ""

    # Preserve truncated snippets as-is rather than guessing
    if raw.endswith("…"):
        return raw, comp, ""

    primary = raw.split("|", 1)[0].strip()
    role = primary

    if not comp:
        m_at = re.match(r"^(.+?)\s+at\s+(.+)$", primary, flags=re.IGNORECASE)
        if m_at:
            role = m_at.group(1).strip()
            comp_candidate = m_at.group(2).split(",", 1)[0].strip()
            comp = normalize_company_name(comp_candidate)
        else:
            m_comma = re.match(r"^([^,]{2,45}),\s*([^,]{2,60})$", primary)
            if m_comma:
                role = m_comma.group(1).strip()
                comp = normalize_company_name(m_comma.group(2).strip())

    return normalize_job_title(role), comp, ""


def normalize_location(parts: list[Any]) -> str:
    tokens: list[str] = []
    seen_lower: set[str] = set()
    for part in parts:
        s = str(part or "").strip()
        if not s:
            continue
        for sub in s.split(","):
            seg = re.sub(r"\s+", " ", sub.strip())
            if not seg or seg.lower() == "none":
                continue
            low = seg.lower()
            if low in seen_lower:
                continue
            seen_lower.add(low)
            if seg.islower() or seg.isupper():
                tokens.append(" ".join(w.capitalize() for w in seg.split(" ")))
            else:
                tokens.append(seg)
    return ", ".join(tokens)


def normalize_industries(raw_val: Any) -> str:
    if isinstance(raw_val, list):
        items = [str(x or "").strip() for x in raw_val]
    else:
        s = str(raw_val or "").strip()
        items = [x.strip() for x in s.split(",")] if s else []

    canonical_list: list[str] = []
    seen: set[str] = set()
    for item in items:
        if not item:
            continue
        low = re.sub(r"\s+", " ", item.lower())
        canon = _INDUSTRY_CANONICAL.get(low, item if not item.islower() else item.title())
        c_low = canon.lower()
        if c_low not in seen:
            seen.add(c_low)
            canonical_list.append(canon)

    # Collapse strict/near-duplicate subsets while preserving distinct specializations
    present = {x.lower() for x in canonical_list}
    if "financial services" in present and "finance" in present:
        canonical_list = [x for x in canonical_list if x.lower() != "finance"]
    if "information technology & services" in present:
        canonical_list = [
            x
            for x in canonical_list
            if x.lower() not in {"information technology", "information services"}
        ]
    if "software & internet" in present and "software" in present:
        canonical_list = [x for x in canonical_list if x.lower() != "software"]

    return ", ".join(canonical_list)


def normalize_technologies(raw_val: Any) -> str:
    if isinstance(raw_val, list):
        items = [str(x or "").strip() for x in raw_val]
    else:
        s = str(raw_val or "").strip()
        items = [x.strip() for x in s.split(",")] if s else []

    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if not item:
            continue
        slug = re.sub(r"[\s_]+", " ", item.replace("-", " ").lower()).strip()
        canon = _TECH_CANONICAL.get(slug)
        if not canon:
            canon = " ".join(_smart_title_word(w) for w in slug.split(" "))
        if canon.lower() not in seen:
            seen.add(canon.lower())
            out.append(canon)
    return ", ".join(out)


def normalize_email_status(val: Any) -> str:
    s = re.sub(r"[\s_]+", " ", str(val or "").strip()).lower()
    if not s:
        return ""
    mapping = {
        "verified": "Verified",
        "pattern match": "Pattern Match",
        "guessed": "Guessed",
        "unverified": "Unverified",
    }
    return mapping.get(s, s.title())


def _format_money(val: Any) -> str:
    if val in (None, "", 0, "0"):
        return ""
    try:
        num = float(val)
        if num >= 1_000_000:
            return f"${num / 1_000_000:.2f}M"
        if num >= 1_000:
            return f"${num / 1_000:.0f}K"
        return f"${num:,.0f}"
    except (TypeError, ValueError):
        return str(val)


def _format_timestamp(dt: Any) -> str:
    if dt is None:
        return ""
    if isinstance(dt, datetime):
        return dt.strftime("%Y-%m-%d %H:%M UTC")
    return str(dt).strip()


def _join_non_empty(items: list[Any], sep: str = ", ") -> str:
    cleaned: list[str] = []
    for item in items:
        s = str(item or "").strip()
        if s and s.lower() != "none" and s not in cleaned:
            cleaned.append(s)
    return sep.join(cleaned)


def _validate_record_fields(item: dict[str, Any], is_company: bool) -> dict[str, Any]:
    """Validate that every field holds the proper data type and domain before returning."""
    email = str(item.get("email") or "").strip().lower()
    if email and not STRICT_EMAIL_RE.match(email):
        email = ""
    item["email"] = email

    phone = str(item.get("phone") or "").strip()
    digits = re.sub(r"\D", "", phone)
    if phone and not (10 <= len(digits) <= 15):
        phone = ""
    item["phone"] = phone

    pos = str(item.get("position") or "").strip()
    if FOLLOWERS_RE.match(pos):
        pos = ""
    if is_company:
        pos = ""
    item["position"] = pos

    if "headcount" in item:
        hc = str(item.get("headcount") or "").strip()
        if hc and not HEADCOUNT_RE.match(hc):
            hc = ""
        item["headcount"] = hc

    if "founded_year" in item:
        fy = str(item.get("founded_year") or "").strip()
        if fy:
            try:
                y = int(fy)
                if not (1800 <= y <= 2030):
                    fy = ""
            except ValueError:
                fy = ""
        item["founded_year"] = fy

    # Keep personal /in/ and company /company/ URLs strictly separated
    for url_field in ("linkedin_profile_url", "author_profile_url"):
        if url_field in item:
            u = str(item.get(url_field) or "").strip()
            if "/company/" in u:
                if not item.get("company_linkedin"):
                    item["company_linkedin"] = u
                item[url_field] = ""

    return item


def _matches_query(row: dict[str, Any], query: str) -> bool:
    if not query:
        return True
    q = query.strip().lower()
    if not q:
        return True
    return any(q in str(v or "").lower() for v in row.values())


def _summarize_actions(actions_list: list[tuple[str, str]]) -> str:
    """Summarize latest status per action_type (e.g. Comment: Sent, Connect: Failed, DM: Skipped)."""
    latest: dict[str, str] = {}
    for act_type, act_status in actions_list:
        if act_type:
            latest[act_type] = act_status
    order = ["comment", "connect", "dm"]
    labels = {"comment": "Comment", "connect": "Connect", "dm": "DM"}
    parts: list[str] = []
    for k in order:
        if k in latest:
            parts.append(f"{labels[k]}: {latest[k].title()}")
    for k, v in latest.items():
        if k not in labels:
            parts.append(f"{k.title()}: {v.title()}")
    return ", ".join(parts)


async def fetch_contacts_dataset(
    session: AsyncSession,
    query: Optional[str] = None,
    record_type: Optional[str] = None,
    limit: int = 500,
) -> list[dict[str, Any]]:
    """Build normalized, validated contact & company records from prospects + linked posts."""
    res = await session.execute(
        text(
            "SELECT p.id, p.linkedin_profile_url, p.name, p.headline, p.company, "
            "p.company_headcount, p.company_industry, p.enrichment_source, p.raw_enrichment, p.updated_at, "
            "lp.author_name AS post_author_name, lp.author_headline AS post_author_headline, "
            "lp.company AS post_company, lp.post_text AS linked_post_text, lp.source AS post_source "
            "FROM prospects p "
            "LEFT JOIN LATERAL ("
            "  SELECT po.author_name, po.author_headline, po.company, po.post_text, po.source "
            "  FROM posts po "
            "  LEFT JOIN post_prospects pp ON pp.post_id = po.id "
            "  WHERE pp.prospect_id = p.id OR po.author_url = p.linkedin_profile_url "
            "  ORDER BY po.id DESC LIMIT 1"
            ") lp ON TRUE "
            "ORDER BY p.updated_at DESC, p.id DESC LIMIT :limit"
        ),
        {"limit": limit},
    )

    rows: list[dict[str, Any]] = []
    for r in res.mappings().all():
        raw = r["raw_enrichment"] or {}
        if not isinstance(raw, dict):
            raw = {}

        profile_url = normalize_url(r["linkedin_profile_url"] or raw.get("linkedinUrl"))
        company_linkedin = normalize_url(raw.get("companyLinkedinUrl"))
        raw_headline = r["headline"] or raw.get("title") or raw.get("position") or r["post_author_headline"] or ""

        is_company = (
            "/company/" in profile_url.lower()
            or "/school/" in profile_url.lower()
            or str(raw.get("rowType") or "").lower() == "company"
            or bool(FOLLOWERS_RE.match(str(raw_headline).strip()))
        )

        linked_text = str(r["linked_post_text"] or "")
        post_emails = extract_emails(linked_text)
        post_phones = extract_phones(linked_text)

        raw_name = (
            r["name"]
            or raw.get("fullName")
            or _join_non_empty([raw.get("firstName"), raw.get("lastName")], " ")
            or r["post_author_name"]
            or ""
        )

        position, company, followers = split_headline_role_company(
            raw_headline,
            existing_company=r["company"] or raw.get("companyName") or r["post_company"],
            is_company_record=is_company,
        )

        if is_company:
            company = company or normalize_company_name(raw_name)
            display_name = company
            if "/company/" in profile_url.lower() and not company_linkedin:
                company_linkedin = profile_url
                profile_url = ""
        else:
            display_name = normalize_person_name(raw_name)

        industry = normalize_industries(r["company_industry"] or raw.get("companyIndustry"))
        headcount = r["company_headcount"] or raw.get("companySize") or raw.get("companySizeRange") or ""

        email = (
            raw.get("email")
            or raw.get("workEmail")
            or raw.get("personalEmail")
            or (post_emails[0] if post_emails else "")
        )
        phone = (
            raw.get("phone")
            or raw.get("mobilePhone")
            or raw.get("corporatePhone")
            or (post_phones[0] if post_phones else "")
        )
        location = normalize_location(
            [
                raw.get("personCity") or raw.get("city"),
                raw.get("personState") or raw.get("state"),
                raw.get("personCountry") or raw.get("country"),
            ]
        ) or normalize_location([raw.get("companyCity"), raw.get("companyState"), raw.get("companyCountry")])

        seniority_raw = str(raw.get("seniority") or "").replace("_", " ").strip().lower()
        seniority = "C-Suite" if seniority_raw == "c suite" else seniority_raw.title() if seniority_raw else ""

        dept_raw = raw.get("functions") or raw.get("functional")
        department = (
            ", ".join(normalize_job_title(str(x).replace("_", " ")) for x in dept_raw if x)
            if isinstance(dept_raw, list)
            else normalize_job_title(str(dept_raw or "").replace("_", " "))
        )

        funding_stage = normalize_job_title(str(raw.get("fundingStage") or "").replace("_", " "))
        funding_amt = _format_money(raw.get("totalFunding"))
        funding = _join_non_empty([funding_stage, funding_amt], " / ")

        source = str(r["enrichment_source"] or "unknown").strip()
        if raw.get("error") and (display_name or company):
            source = f"{source} (post fallback)"

        rec_label = "Company" if is_company else "Person"
        item = _validate_record_fields(
            {
                "id": r["id"],
                "record_type": rec_label,
                "name": display_name,
                "position": position,
                "seniority": seniority,
                "department": department,
                "company": company,
                "followers": followers,
                "industry": industry,
                "headcount": str(headcount).strip() if headcount not in (None, "") else "",
                "email": email,
                "email_status": normalize_email_status(raw.get("emailStatus")),
                "phone": phone,
                "location": location,
                "linkedin_profile_url": profile_url,
                "company_website": normalize_url(raw.get("companyDomain") or raw.get("website")),
                "company_linkedin": company_linkedin,
                "founded_year": str(raw.get("foundedYear") or "").strip(),
                "annual_revenue": _format_money(raw.get("annualRevenue")),
                "funding": funding,
                "technologies": normalize_technologies(raw.get("technologies")),
                "source": source,
                "updated_at": _format_timestamp(r["updated_at"]),
            },
            is_company=is_company,
        )

        if record_type and record_type.lower() in {"person", "company"}:
            if item["record_type"].lower() != record_type.lower():
                continue
        if _matches_query(item, query or ""):
            rows.append(item)

    # Sort People first, then Companies (within descending recency/id)
    rows.sort(key=lambda x: (0 if x["record_type"] == "Person" else 1, -int(x["id"])))
    return rows


async def fetch_leads_dataset(
    session: AsyncSession,
    query: Optional[str] = None,
    status_filter: Optional[str] = None,
    record_type: Optional[str] = None,
    limit: int = 500,
) -> list[dict[str, Any]]:
    """Build normalized, validated post-lead records from posts + analyses + actions + replies + prospects."""
    res = await session.execute(
        text(
            "SELECT p.id, p.source, p.source_post_id, p.canonical_post_url, p.author_name, p.author_url, p.author_headline, "
            "p.company, p.post_text, p.detected_at, p.post_published_at, p.status, p.is_duplicate, "
            "p.follow_up_status, p.follow_up_notes, "
            "a.role, a.skills, a.industry, a.lead_score, a.priority, a.service_category, a.required_service, "
            "a.location AS req_location, a.urgency, a.hiring_volume, a.buyer_intent, a.evidence_quote, a.contact_info, a.llm_raw, "
            "c.client_name AS matched_client_name, c.anonymised AS matched_client_anonymised, "
            "pr.company AS prospect_company, pr.raw_enrichment AS prospect_raw, "
            "rep.reply_text "
            "FROM posts p "
            "LEFT JOIN LATERAL ("
            "  SELECT * FROM analyses a2 WHERE a2.post_id = p.id ORDER BY a2.id DESC LIMIT 1"
            ") a ON TRUE "
            "LEFT JOIN clients_experience c ON c.id = a.matched_client_id "
            "LEFT JOIN LATERAL ("
            "  SELECT pr2.company, pr2.raw_enrichment "
            "  FROM prospects pr2 "
            "  LEFT JOIN post_prospects pp ON pp.prospect_id = pr2.id "
            "  WHERE pp.post_id = p.id OR pr2.linkedin_profile_url = p.author_url "
            "  ORDER BY pr2.id DESC LIMIT 1"
            ") pr ON TRUE "
            "LEFT JOIN LATERAL ("
            "  SELECT r2.reply_text FROM replies r2 WHERE r2.post_id = p.id ORDER BY r2.id DESC LIMIT 1"
            ") rep ON TRUE "
            "ORDER BY p.id DESC LIMIT :limit"
        ),
        {"limit": limit},
    )

    actions_res = await session.execute(
        text("SELECT post_id, action_type, status FROM actions ORDER BY id ASC")
    )
    actions_by_post: dict[int, list[tuple[str, str]]] = {}
    for ar in actions_res.fetchall():
        actions_by_post.setdefault(int(ar[0]), []).append((str(ar[1]), str(ar[2])))

    rows: list[dict[str, Any]] = []
    for r in res.mappings().all():
        if status_filter and status_filter not in {"all", ""} and r["status"] != status_filter:
            continue

        author_url = normalize_url(r["author_url"])
        raw_headline = r["author_headline"] or ""
        is_company = (
            "/company/" in author_url.lower()
            or "/school/" in author_url.lower()
            or bool(FOLLOWERS_RE.match(str(raw_headline).strip()))
        )

        llm_raw = r["llm_raw"] or {}
        if not isinstance(llm_raw, dict):
            llm_raw = {}
        analysis_obj = llm_raw.get("analysis") or {}
        prospect_raw = r["prospect_raw"] or {}
        if not isinstance(prospect_raw, dict):
            prospect_raw = {}

        post_text = str(r["post_text"] or "")
        emails = extract_emails(post_text)
        phones = extract_phones(post_text)
        links = extract_urls(post_text)

        position, parsed_company, _ = split_headline_role_company(
            raw_headline,
            existing_company=r["company"] or r["prospect_company"] or prospect_raw.get("companyName"),
            is_company_record=is_company,
        )

        if is_company:
            company = parsed_company or normalize_company_name(r["author_name"])
            author_name = company
            company_linkedin = author_url
            profile_url = ""
        else:
            author_name = normalize_person_name(r["author_name"])
            company = parsed_company
            company_linkedin = normalize_url(prospect_raw.get("companyLinkedinUrl"))
            profile_url = author_url

        email = (
            prospect_raw.get("email")
            or prospect_raw.get("workEmail")
            or (emails[0] if emails else "")
        )
        phone = (
            prospect_raw.get("phone")
            or prospect_raw.get("mobilePhone")
            or (phones[0] if phones else "")
        )
        matched_client = ""
        if r["matched_client_name"]:
            matched_client = "a similar client" if r["matched_client_anonymised"] else str(r["matched_client_name"])

        rec_label = "Company" if is_company else "Person"
        item = _validate_record_fields(
            {
                "id": r["id"],
                "record_type": rec_label,
                "author_name": author_name,
                "position": position,
                "company": company,
                "email": email,
                "phone": phone,
                "author_profile_url": profile_url,
                "company_linkedin": company_linkedin,
                "status": str(r["status"] or "").strip(),
                "priority": str(r.get("priority") or analysis_obj.get("priority") or "").strip(),
                "lead_score": r["lead_score"] if r["lead_score"] is not None else "",
                "service_category": str(r.get("service_category") or analysis_obj.get("service_category") or "").strip(),
                "required_service": str(r.get("required_service") or analysis_obj.get("required_service") or "").strip(),
                "buyer_intent": str(r.get("buyer_intent") or analysis_obj.get("buyer_intent") or "").strip(),
                "evidence_quote": str(r.get("evidence_quote") or analysis_obj.get("evidence_quote") or "").strip(),
                "urgency": str(r.get("urgency") or analysis_obj.get("urgency") or "").strip(),
                "hiring_volume": str(r.get("hiring_volume") or analysis_obj.get("hiring_volume") or "").strip(),
                "location": str(r.get("req_location") or analysis_obj.get("requirement_location") or analysis_obj.get("company_location") or "").strip(),
                "role": normalize_job_title(r["role"]),
                "skills": ", ".join(str(x).strip() for x in (r["skills"] or []) if x),
                "industry": normalize_industries(r["industry"]),
                "reason": str(analysis_obj.get("reason") or "").strip(),
                "matched_client": matched_client,
                "follow_up_status": str(r.get("follow_up_status") or "new").strip(),
                "outreach_status": _summarize_actions(actions_by_post.get(int(r["id"]), [])),
                "reply_text": str(r["reply_text"] or "").strip(),
                "post_url": resolve_post_url(r.get("canonical_post_url") or r["source_post_id"]),
                "extracted_links": ", ".join(links),
                "post_text": post_text,
                "drafted_comment": str(llm_raw.get("drafted_comment") or "").strip(),
                "drafted_dm": str(llm_raw.get("drafted_dm") or "").strip(),
                "source": str(r["source"] or "apify").strip(),
                "post_published_at": _format_timestamp(r.get("post_published_at") or r["detected_at"]),
                "detected_at": _format_timestamp(r["detected_at"]),
            },
            is_company=is_company,
        )

        if record_type and record_type.lower() in {"person", "company"}:
            if item["record_type"].lower() != record_type.lower():
                continue
        if _matches_query(item, query or ""):
            rows.append(item)

    return rows


def export_csv_bytes(columns: list[tuple[str, str]], rows: list[dict[str, Any]]) -> bytes:
    """Serialize rows to UTF-8 BOM CSV bytes, substituting '—' for missing fields."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([label for _, label in columns])
    for row in rows:
        writer.writerow(
            [row.get(key) if row.get(key) not in (None, "") else "—" for key, _ in columns]
        )
    return buf.getvalue().encode("utf-8-sig")


def export_csv_zip_bytes(datasets: list[tuple[str, list[tuple[str, str]], list[dict[str, Any]]]]) -> bytes:
    """Bundle multiple CSV files into a single ZIP archive."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for filename, columns, rows in datasets:
            zf.writestr(filename, export_csv_bytes(columns, rows))
    return buf.getvalue()


def export_json_bytes(payload: Any) -> bytes:
    """Serialize dataset payload to indented UTF-8 JSON bytes."""
    return json.dumps(payload, indent=2, ensure_ascii=False, default=str).encode("utf-8")


def _link_display_text(key: str, url: str) -> str:
    if not url:
        return "—"
    if key in {"linkedin_profile_url", "author_profile_url"}:
        return "LinkedIn profile"
    if key == "company_linkedin":
        return "LinkedIn company page"
    if key == "post_url":
        return "LinkedIn post"
    return domain_from_url(url)


def export_xlsx_bytes(sheets: list[tuple[str, list[tuple[str, str]], list[dict[str, Any]]]]) -> bytes:
    """Generate a formatted Excel (.xlsx) workbook with clickable clear link text."""
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    default_ws = wb.active

    header_fill = PatternFill(start_color="0A66C2", end_color="0A66C2", fill_type="solid")
    header_font = Font(color="FFFFFF", bold=True, size=10)
    link_font = Font(color="0A66C2", underline="single", size=10)
    body_font = Font(size=10)
    alt_fill = PatternFill(start_color="F8FAFC", end_color="F8FAFC", fill_type="solid")

    for idx, (sheet_title, columns, rows) in enumerate(sheets):
        ws = default_ws if idx == 0 else wb.create_sheet(title=sheet_title[:31])
        ws.title = sheet_title[:31]
        ws.freeze_panes = "A2"

        headers = [label for _, label in columns]
        ws.append(headers)
        for col_idx in range(1, len(headers) + 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="left", vertical="center", wrap_text=True)
        ws.row_dimensions[1].height = 24

        for row_idx, row_data in enumerate(rows, start=2):
            raw_vals = [row_data.get(key, "") for key, _ in columns]
            display_vals = []
            for (key, _), v in zip(columns, raw_vals):
                s_v = str(v if v not in (None, "") else "").strip()
                if not s_v:
                    display_vals.append("—")
                elif s_v.startswith("https://") or s_v.startswith("http://"):
                    display_vals.append(_link_display_text(key, s_v))
                else:
                    display_vals.append(s_v)

            ws.append(display_vals)
            for col_idx, ((key, _), raw_v) in enumerate(zip(columns, raw_vals), start=1):
                cell = ws.cell(row=row_idx, column=col_idx)
                s_raw = str(raw_v or "").strip()
                cell.alignment = Alignment(vertical="top", wrap_text=True)
                if s_raw.startswith("https://") or s_raw.startswith("http://"):
                    cell.hyperlink = s_raw
                    cell.font = link_font
                elif key == "email" and "@" in s_raw and "." in s_raw:
                    cell.hyperlink = f"mailto:{s_raw}"
                    cell.font = link_font
                else:
                    cell.font = body_font
                if row_idx % 2 == 1:
                    cell.fill = alt_fill

        for col_idx, (key, label) in enumerate(columns, start=1):
            col_letter = get_column_letter(col_idx)
            max_len = max(
                [len(label)] + [min(55, len(str(r.get(key, "") or ""))) for r in rows[:100]]
            )
            ws.column_dimensions[col_letter].width = max(12, min(46, max_len + 4))

        if rows:
            ws.auto_filter.ref = f"A1:{get_column_letter(len(columns))}{len(rows) + 1}"

    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()


def _find_fonts() -> tuple[Optional[Path], Optional[Path]]:
    regular_candidates = [
        Path("/usr/share/fonts/truetype/freefont/FreeSans.ttf"),
        Path("/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf"),
        Path("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"),
    ]
    bold_candidates = [
        Path("/usr/share/fonts/truetype/freefont/FreeSansBold.ttf"),
        Path("/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf"),
        Path("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"),
    ]
    reg = next((p for p in regular_candidates if p.exists()), None)
    bold = next((p for p in bold_candidates if p.exists()), None)
    return reg, bold


def _safe_pdf_text(val: Any, unicode_ready: bool) -> str:
    s = str(val if val not in (None, "") else "—").strip()
    if unicode_ready:
        return s
    return s.encode("latin-1", errors="replace").decode("latin-1")


def export_pdf_bytes(
    sections: list[tuple[str, list[tuple[str, str, float]], list[dict[str, Any]]]],
    title: str = "LinkedIn Lead Assistant — Structured Data Export",
) -> bytes:
    """Render one or more structured tables into an A4 landscape PDF document."""
    from fpdf import FPDF

    reg_font, bold_font = _find_fonts()
    unicode_ready = reg_font is not None

    class _ReportPDF(FPDF):
        def footer(self) -> None:
            self.set_y(-10)
            self.set_font("ReportFont" if unicode_ready else "Helvetica", "", 7)
            self.set_text_color(100, 116, 139)
            self.cell(0, 6, f"Page {self.page_no()}", align="R")

    pdf = _ReportPDF(orientation="L", unit="mm", format="A4")
    pdf.set_auto_page_break(auto=True, margin=14)
    pdf.set_margins(10, 10, 10)

    if unicode_ready:
        pdf.add_font("ReportFont", "", str(reg_font))
        pdf.add_font("ReportFont", "B", str(bold_font or reg_font))
    font_family = "ReportFont" if unicode_ready else "Helvetica"

    pdf.add_page()
    pdf.set_font(font_family, "B", 13)
    pdf.set_text_color(15, 23, 42)
    pdf.cell(0, 8, _safe_pdf_text(title, unicode_ready), new_x="LMARGIN", new_y="NEXT")

    pdf.set_font(font_family, "", 8)
    pdf.set_text_color(100, 116, 139)
    pdf.cell(
        0,
        5,
        f"Generated {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')} — Verified field mapping only (missing fields shown as '—')",
        new_x="LMARGIN",
        new_y="NEXT",
    )
    pdf.ln(2)

    for sec_idx, (section_title, columns, rows) in enumerate(sections):
        if sec_idx > 0:
            pdf.add_page()

        pdf.set_font(font_family, "B", 10)
        pdf.set_text_color(15, 23, 42)
        pdf.cell(
            0,
            7,
            _safe_pdf_text(f"{section_title} ({len(rows)} records)", unicode_ready),
            new_x="LMARGIN",
            new_y="NEXT",
        )

        if not rows:
            pdf.set_font(font_family, "", 8.5)
            pdf.set_text_color(100, 116, 139)
            pdf.cell(0, 7, "No records available.", new_x="LMARGIN", new_y="NEXT")
            continue

        headings = [_safe_pdf_text(label, unicode_ready) for _, label, _ in columns]
        widths = [w for _, _, w in columns]

        with pdf.table(
            col_widths=widths,
            text_align="LEFT",
            line_height=4.2,
            padding=1.2,
            first_row_as_headings=True,
            borders_layout="HORIZONTAL_LINES",
        ) as table:
            hdr_row = table.row()
            pdf.set_font(font_family, "B", 7.2)
            pdf.set_fill_color(10, 102, 194)
            pdf.set_text_color(255, 255, 255)
            for label in headings:
                hdr_row.cell(label)

            pdf.set_font(font_family, "", 6.8)
            for row_idx, r in enumerate(rows):
                t_row = table.row()
                if row_idx % 2 == 1:
                    pdf.set_fill_color(248, 250, 252)
                else:
                    pdf.set_fill_color(255, 255, 255)
                pdf.set_text_color(15, 23, 42)
                for key, _, _ in columns:
                    val = r.get(key, "")
                    if key == "linkedin_profile_url" and not val and r.get("company_linkedin"):
                        val = r.get("company_linkedin")
                    s = str(val if val not in (None, "") else "—")
                    if key == "post_text" and len(s) > 180:
                        s = s[:180] + "..."
                    elif len(s) > 95:
                        s = s[:95] + "..."
                    t_row.cell(_safe_pdf_text(s, unicode_ready))

    return bytes(pdf.output())
