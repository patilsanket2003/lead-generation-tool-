"""Automated JD Email Ingestion, 3-layer deduplication, and AI JD-to-Post dispatch."""

from __future__ import annotations

import asyncio
import email
import hashlib
import html
import imaplib
import io
import json
import logging
import os
import re
import uuid
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime, timezone
from email.header import decode_header
from email.utils import parsedate_to_datetime
from typing import Any, Optional

import redis
from sqlalchemy import text

from app.models import (
    get_active_identity_name,
    get_async_session,
    get_sync_session,
    write_audit_log_async,
)
from app.services.llm_client import call_llm

logger = logging.getLogger(__name__)

_MAIL_CFG_REDIS_KEY = "bd_agent:mail_config"
_SESSIONS_COOKIE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", ".sessions")
)

_STOPWORDS = {
    "the", "and", "for", "with", "that", "this", "from", "are", "you", "will",
    "have", "our", "your", "looking", "role", "position", "job", "description",
    "please", "share", "resume", "updated", "dear", "team", "hi", "hello", "regards",
}


def _redis_client() -> Optional[redis.Redis]:
    url = os.getenv("REDIS_URL", "").strip()
    if not url:
        return None
    try:
        return redis.Redis.from_url(url, decode_responses=True, socket_connect_timeout=2)
    except Exception:
        return None


def get_mail_config(mask_secret: bool = False) -> dict[str, Any]:
    """Load JD mailbox settings from Redis with .env fallback."""
    cfg: dict[str, Any] = {
        "enabled": os.getenv("MAIL_POLL_ENABLED", "false").strip().lower() in {"1", "true", "yes"},
        "imap_host": os.getenv("IMAP_HOST", "imap.gmail.com").strip(),
        "imap_port": int(os.getenv("IMAP_PORT", "993") or 993),
        "imap_user": os.getenv("IMAP_USER", "").strip(),
        "imap_password": os.getenv("IMAP_PASSWORD", "").strip(),
        "imap_folder": os.getenv("IMAP_FOLDER", "INBOX").strip() or "INBOX",
        "use_ssl": os.getenv("IMAP_USE_SSL", "true").strip().lower() not in {"0", "false", "no"},
        "auto_publish": os.getenv("MAIL_AUTO_PUBLISH", "true").strip().lower() in {"1", "true", "yes"},
        "auto_image": os.getenv("MAIL_AUTO_IMAGE", "true").strip().lower() in {"1", "true", "yes"},
        "allow_text_fallback": os.getenv("MAIL_ALLOW_TEXT_FALLBACK", "true").strip().lower() not in {"0", "false", "no"},
        "poll_interval_sec": int(os.getenv("MAIL_POLL_INTERVAL_SEC", "120") or 120),
        "last_poll_at": None,
        "last_poll_status": None,
    }
    client = _redis_client()
    if client:
        try:
            raw = client.get(_MAIL_CFG_REDIS_KEY)
            if raw:
                saved = json.loads(raw)
                if isinstance(saved, dict):
                    for k, v in saved.items():
                        if v is not None:
                            cfg[k] = v
        except Exception as exc:
            logger.warning("Failed reading mail config from Redis: %s", exc)

    has_pw = bool(str(cfg.get("imap_password") or "").strip())
    if mask_secret:
        out = dict(cfg)
        out["imap_password_set"] = has_pw
        out.pop("imap_password", None)
        return out
    cfg["imap_password_set"] = has_pw
    return cfg


def save_mail_config(updates: dict[str, Any]) -> dict[str, Any]:
    """Persist non-empty JD mailbox updates in Redis."""
    current = get_mail_config(mask_secret=False)
    for k, v in updates.items():
        if v is None:
            continue
        if k == "imap_password" and not str(v).strip():
            continue
        current[k] = v
    current.pop("imap_password_set", None)

    client = _redis_client()
    if not client:
        raise RuntimeError("Redis is required to save mailbox configuration.")
    client.set(_MAIL_CFG_REDIS_KEY, json.dumps(current))
    return get_mail_config(mask_secret=True)


def _record_poll_status(status: str) -> None:
    client = _redis_client()
    if not client:
        return
    try:
        current = get_mail_config(mask_secret=False)
        current.pop("imap_password_set", None)
        current["last_poll_at"] = datetime.now(timezone.utc).isoformat()
        current["last_poll_status"] = status[:300]
        client.set(_MAIL_CFG_REDIS_KEY, json.dumps(current))
    except Exception:
        pass


def _decode_mime_str(raw: Optional[str]) -> str:
    if not raw:
        return ""
    parts: list[str] = []
    for chunk, charset in decode_header(raw):
        if isinstance(chunk, bytes):
            parts.append(chunk.decode(charset or "utf-8", errors="replace"))
        else:
            parts.append(str(chunk))
    return "".join(parts).strip()


def _parse_sender(from_header: str) -> tuple[str, str]:
    decoded = _decode_mime_str(from_header)
    name, addr = email.utils.parseaddr(decoded)
    clean_addr = (addr or "").strip().lower()
    clean_name = (name or clean_addr.split("@")[0] or "Unknown Sender").strip()
    return clean_name, clean_addr


def _parse_date(date_header: Optional[str]) -> datetime:
    if date_header:
        try:
            dt = parsedate_to_datetime(date_header)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except Exception:
            pass
    return datetime.now(timezone.utc)


def _strip_html(raw_html: str) -> str:
    txt = re.sub(r"(?is)<(script|style).*?>.*?</\1>", " ", raw_html)
    txt = re.sub(r"(?i)<br\s*/?>|</p>|</div>|</li>|</tr>", "\n", txt)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = html.unescape(txt)
    txt = re.sub(r"[ \t]+", " ", txt)
    txt = re.sub(r"\n{3,}", "\n\n", txt)
    return txt.strip()


def _extract_docx_bytes(raw: bytes) -> str:
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            xml_bytes = zf.read("word/document.xml")
        root = ET.fromstring(xml_bytes)
        texts = [el.text for el in root.iter() if el.text and el.tag.endswith("}t")]
        return " ".join(texts).strip()
    except Exception:
        return ""


def _extract_pdf_bytes(raw: bytes) -> str:
    try:
        from pypdf import PdfReader  # type: ignore

        reader = PdfReader(io.BytesIO(raw))
        return "\n".join((p.extract_text() or "") for p in reader.pages[:8]).strip()
    except Exception:
        return ""


def extract_email_body(msg: email.message.Message) -> str:
    """Extract clean text from email body plus .txt/.docx/.pdf JD attachments."""
    plain_parts: list[str] = []
    html_parts: list[str] = []
    attach_parts: list[str] = []

    if msg.is_multipart():
        for part in msg.walk():
            ctype = (part.get_content_type() or "").lower()
            disp = (part.get("Content-Disposition") or "").lower()
            fname = _decode_mime_str(part.get_filename())
            payload = part.get_payload(decode=True)
            if payload is None:
                continue

            if "attachment" in disp or fname:
                lower_fn = fname.lower()
                if lower_fn.endswith(".txt"):
                    attach_parts.append(payload.decode("utf-8", errors="replace"))
                elif lower_fn.endswith(".docx"):
                    doc_txt = _extract_docx_bytes(payload)
                    if doc_txt:
                        attach_parts.append(doc_txt)
                elif lower_fn.endswith(".pdf"):
                    pdf_txt = _extract_pdf_bytes(payload)
                    if pdf_txt:
                        attach_parts.append(pdf_txt)
                continue

            if ctype == "text/plain":
                cs = part.get_content_charset() or "utf-8"
                plain_parts.append(payload.decode(cs, errors="replace"))
            elif ctype == "text/html":
                cs = part.get_content_charset() or "utf-8"
                html_parts.append(payload.decode(cs, errors="replace"))
    else:
        payload = msg.get_payload(decode=True)
        if isinstance(payload, bytes):
            cs = msg.get_content_charset() or "utf-8"
            decoded = payload.decode(cs, errors="replace")
            if (msg.get_content_type() or "").lower() == "text/html":
                html_parts.append(decoded)
            else:
                plain_parts.append(decoded)

    main_txt = "\n".join(plain_parts).strip() if plain_parts else _strip_html("\n".join(html_parts))
    if attach_parts:
        main_txt = (main_txt + "\n\n" + "\n\n".join(attach_parts)).strip()
    return main_txt[:15000]


def _normalize_tokens(text_val: str) -> set[str]:
    words = re.findall(r"[a-z0-9+#.]{2,}", (text_val or "").lower())
    return {w for w in words if w not in _STOPWORDS}


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _compute_jd_fingerprint(parsed: dict[str, Any], raw_body: str) -> str:
    title = re.sub(r"\s+", " ", str(parsed.get("job_title") or "")).strip().lower()
    loc = re.sub(r"\s+", " ", str(parsed.get("location") or "")).strip().lower()
    skills = sorted(
        re.sub(r"\s+", " ", str(s)).strip().lower()
        for s in (parsed.get("skills") or [])
        if str(s).strip()
    )[:8]
    core_tokens = sorted(_normalize_tokens(raw_body))[:40]
    sig = f"{title}|{loc}|{','.join(skills)}|{' '.join(core_tokens)}"
    return hashlib.sha256(sig.encode("utf-8")).hexdigest()


def _heuristic_jd_check(subject: str, body: str) -> dict[str, Any]:
    """Deterministic fallback classifier if LLM is unavailable."""
    combined = f"{subject}\n{body}".lower()
    noise_hits = ("unsubscribe", "verification code", "one-time password", "invoice", "receipt", "delivery subsystem")
    jd_hits = (
        "job description", "jd", "responsibilities", "requirements", "experience",
        "skills", "hiring", "openings", "vacancy", "ctc", "location", "urgent requirement",
    )
    jd_score = sum(1 for k in jd_hits if k in combined)
    is_noise = any(k in combined for k in noise_hits) and jd_score < 2
    is_jd = (not is_noise) and jd_score >= 2
    return {
        "is_jd_email": is_jd,
        "reason": "Matched hiring JD structure" if is_jd else "Insufficient JD signals / non-JD email",
        "job_title": subject.strip()[:120] or "Open Position",
        "company_or_client": "",
        "location": "",
        "experience": "",
        "skills": [],
        "employment_type": "",
        "summary": body.strip()[:600],
    }


async def classify_jd_email(subject: str, body: str) -> dict[str, Any]:
    """Classify whether an email contains an actionable Job Description and extract fields."""
    combined = f"{subject}\n{body}".lower()
    if any(k in combined for k in ("mailer-daemon", "delivery status notification")) and "job description" not in combined:
        return {**_heuristic_jd_check(subject, body), "is_jd_email": False, "reason": "Bounce / delivery notification"}

    prompt = (
        "You classify inbound emails for a staffing/recruitment team.\n"
        "Determine if this email contains a Job Description (JD) or active hiring requirement "
        "that should be turned into a LinkedIn hiring post.\n"
        "Ignore newsletters, OTPs, receipts, spam, general chatter, or replies without a JD.\n\n"
        f"SUBJECT: {subject[:300]}\n"
        f"BODY:\n{body[:4500]}\n\n"
        "Return strict JSON with keys:\n"
        "{\n"
        '  "is_jd_email": true or false,\n'
        '  "reason": "1 short sentence",\n'
        '  "job_title": "concise role title or empty string",\n'
        '  "company_or_client": "client/company if explicitly named else empty string",\n'
        '  "location": "city/remote/onsite if stated else empty string",\n'
        '  "experience": "years required if stated else empty string",\n'
        '  "skills": ["skill1", "skill2"],\n'
        '  "employment_type": "Full-time / Contract / etc. or empty string",\n'
        '  "summary": "2-4 sentence clean brief preserving exact facts only"\n'
        "}"
    )
    try:
        raw = await call_llm(
            prompt,
            temperature=0.1,
            response_format={"type": "json_object"},
            max_tokens=700,
        )
        cleaned = raw.strip()
        if cleaned.startswith("```"):
            cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
            cleaned = re.sub(r"\s*```$", "", cleaned)
        data = json.loads(cleaned)
        if isinstance(data, dict) and "is_jd_email" in data:
            return {
                "is_jd_email": bool(data.get("is_jd_email")),
                "reason": str(data.get("reason") or "")[:300],
                "job_title": str(data.get("job_title") or subject or "")[:180].strip(),
                "company_or_client": str(data.get("company_or_client") or "")[:160].strip(),
                "location": str(data.get("location") or "")[:160].strip(),
                "experience": str(data.get("experience") or "")[:100].strip(),
                "skills": [str(s).strip() for s in (data.get("skills") or []) if str(s).strip()][:12],
                "employment_type": str(data.get("employment_type") or "")[:80].strip(),
                "summary": str(data.get("summary") or body[:600]).strip(),
            }
    except Exception as exc:
        logger.info("LLM JD classification fell back to deterministic heuristic: %s", exc)

    return _heuristic_jd_check(subject, body)


async def _find_duplicate_jd(fingerprint: str, raw_body: str) -> Optional[int]:
    """Check last 30 days of unique JD emails for exact fingerprint or high token similarity."""
    new_tokens = _normalize_tokens(raw_body)
    async with get_async_session() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT id, jd_fingerprint, raw_body FROM jd_emails "
                    "WHERE is_jd_email = TRUE AND dedupe_status = 'unique' "
                    "AND created_at >= NOW() - INTERVAL '30 days' "
                    "ORDER BY id DESC LIMIT 150"
                )
            )
        ).mappings().all()

    for r in rows:
        if fingerprint and r.get("jd_fingerprint") == fingerprint:
            return int(r["id"])
        existing_tokens = _normalize_tokens(str(r.get("raw_body") or ""))
        if len(new_tokens) >= 12 and _jaccard(new_tokens, existing_tokens) >= 0.85:
            return int(r["id"])
    return None


def _has_saved_cookie(identity_name: str) -> bool:
    path = os.path.join(_SESSIONS_COOKIE_DIR, f"{identity_name}.cookies.json")
    return os.path.isfile(path) and os.path.getsize(path) > 10


async def ingest_single_email_payload(
    *,
    sender_name: str,
    sender_email: str,
    subject: str,
    raw_body: str,
    rfc_message_id: Optional[str] = None,
    message_uid: Optional[str] = None,
    received_at: Optional[datetime] = None,
) -> dict[str, Any]:
    """Ingest, classify, deduplicate, generate once, and queue publish for one email."""
    clean_sender_email = (sender_email or "").strip().lower() or "unknown@unknown.local"
    clean_sender_name = (sender_name or clean_sender_email.split("@")[0]).strip()
    msg_id = (rfc_message_id or "").strip() or f"<manual-{uuid.uuid4().hex}@zodiac.local>"
    recv_dt = received_at or datetime.now(timezone.utc)

    async with get_async_session() as session:
        dup_msg = (
            await session.execute(
                text("SELECT id, pipeline_status, draft_id FROM jd_emails WHERE rfc_message_id = :mid"),
                {"mid": msg_id},
            )
        ).mappings().first()
        if dup_msg:
            return {
                "status": "duplicate_message",
                "email_id": int(dup_msg["id"]),
                "pipeline_status": dup_msg["pipeline_status"],
                "draft_id": dup_msg.get("draft_id"),
            }

        tl_row = (
            await session.execute(
                text(
                    "SELECT id, linkedin_identity_name, full_name, role FROM users "
                    "WHERE LOWER(email) = :email AND is_active = TRUE"
                ),
                {"email": clean_sender_email},
            )
        ).mappings().first()
        assigned_user_id = int(tl_row["id"]) if tl_row else None
        tl_identity = str(tl_row["linkedin_identity_name"]) if (tl_row and tl_row.get("role") == "tl") else None

    parsed = await classify_jd_email(subject, raw_body)
    is_jd = bool(parsed.get("is_jd_email"))
    fingerprint = _compute_jd_fingerprint(parsed, raw_body) if is_jd else None
    dup_jd_id = await _find_duplicate_jd(fingerprint or "", raw_body) if is_jd else None

    if not is_jd:
        dedupe_status = "non_jd"
        pipeline_status = "non_jd_skipped"
    elif dup_jd_id is not None:
        dedupe_status = "duplicate_jd"
        pipeline_status = "duplicate_skipped"
    else:
        dedupe_status = "unique"
        pipeline_status = "ingested"

    async with get_async_session() as session:
        ins = (
            await session.execute(
                text(
                    "INSERT INTO jd_emails "
                    "(message_uid, rfc_message_id, sender_name, sender_email, assigned_user_id, "
                    "subject, raw_body, is_jd_email, jd_fingerprint, parsed_jd_json, dedupe_status, "
                    "duplicate_of_email_id, pipeline_status, received_at, processed_at) "
                    "VALUES (:uid, :mid, :sname, :semail, :uid_fk, :subj, :body, :is_jd, :fp, "
                    "CAST(:pjson AS jsonb), :dstat, :dup_of, :pstat, :recv, NOW()) "
                    "RETURNING id"
                ),
                {
                    "uid": message_uid,
                    "mid": msg_id,
                    "sname": clean_sender_name,
                    "semail": clean_sender_email,
                    "uid_fk": assigned_user_id,
                    "subj": (subject or "")[:300],
                    "body": raw_body[:15000],
                    "is_jd": is_jd,
                    "fp": fingerprint,
                    "pjson": json.dumps(parsed),
                    "dstat": dedupe_status,
                    "dup_of": dup_jd_id,
                    "pstat": pipeline_status,
                    "recv": recv_dt,
                },
            )
        ).mappings().first()
        email_id = int((ins or {})["id"])

    if not is_jd:
        return {"status": "non_jd_skipped", "email_id": email_id, "reason": parsed.get("reason")}
    if dup_jd_id is not None:
        return {
            "status": "duplicate_skipped",
            "email_id": email_id,
            "duplicate_of_email_id": dup_jd_id,
        }

    cfg = get_mail_config(mask_secret=False)
    auto_publish = bool(cfg.get("auto_publish", True))
    use_image = bool(cfg.get("auto_image", True))
    allow_fallback = bool(cfg.get("allow_text_fallback", True))

    brief_parts = [f"Role: {parsed.get('job_title') or subject}"]
    if parsed.get("location"):
        brief_parts.append(f"Location: {parsed['location']}")
    if parsed.get("experience"):
        brief_parts.append(f"Experience: {parsed['experience']}")
    if parsed.get("employment_type"):
        brief_parts.append(f"Type: {parsed['employment_type']}")
    if parsed.get("skills"):
        brief_parts.append("Key Skills: " + ", ".join(parsed["skills"][:8]))
    brief_parts.append(f"JD Details:\n{parsed.get('summary') or raw_body[:1800]}")
    brief_parts.append(f"Requirement submitted by: {clean_sender_name} ({clean_sender_email})")
    brief_prompt = "\n".join(brief_parts)[:2950]

    central_ident = get_active_identity_name()
    targets: list[str] = []
    if tl_identity and _has_saved_cookie(tl_identity):
        targets.append(tl_identity)
    if central_ident not in targets:
        targets.append(central_ident)

    from app.services.post_studio import plan_and_humanize_post, approve_and_dispatch_post

    draft = await plan_and_humanize_post(
        prompt=brief_prompt,
        pillar="job_opening",
        goal="comments",
        target_chars=950,
        source_channel="email",
        with_image=use_image,
        created_by_user_id=assigned_user_id,
        jd_email_id=email_id,
        auto_publish=auto_publish,
        allow_text_fallback=allow_fallback,
        target_identities=targets,
    )
    draft_id = int(draft["id"])

    async with get_async_session() as session:
        await session.execute(
            text(
                "UPDATE jd_emails SET draft_id = :did, pipeline_status = 'draft_queued', processed_at = NOW() "
                "WHERE id = :eid"
            ),
            {"did": draft_id, "eid": email_id},
        )

    await write_audit_log_async(
        "INFO",
        "mail_ingest",
        f"Ingested JD email #{email_id} from {clean_sender_name} -> Draft #{draft_id}",
        {"email_id": email_id, "draft_id": draft_id, "targets": targets, "auto_publish": auto_publish},
    )

    # If auto_publish=True and no async image job is pending (text-only or image fallback already ready)
    if auto_publish and draft.get("status") != "generating_image":
        await approve_and_dispatch_post(
            draft_id=draft_id,
            actor_user_id=assigned_user_id,
            target_identities=targets,
        )

    return {
        "status": "draft_queued",
        "email_id": email_id,
        "draft_id": draft_id,
        "sender_name": clean_sender_name,
        "targets": targets,
        "auto_publish": auto_publish,
    }


def _fetch_unseen_imap_messages(cfg: dict[str, Any], limit: int = 20) -> list[dict[str, Any]]:
    """Synchronously fetch UNSEEN emails over IMAP SSL/STARTTLS."""
    host = str(cfg.get("imap_host") or "").strip()
    port = int(cfg.get("imap_port") or 993)
    user = str(cfg.get("imap_user") or "").strip()
    pw = str(cfg.get("imap_password") or "").strip()
    folder = str(cfg.get("imap_folder") or "INBOX").strip() or "INBOX"
    use_ssl = bool(cfg.get("use_ssl", True))

    if not host or not user or not pw:
        raise ValueError("IMAP host, email user, and app password must be configured.")

    conn = imaplib.IMAP4_SSL(host, port) if use_ssl else imaplib.IMAP4(host, port)
    out: list[dict[str, Any]] = []
    try:
        conn.login(user, pw)
        status, _ = conn.select(folder)
        if status != "OK":
            raise RuntimeError(f"Could not select IMAP folder '{folder}'")
        typ, data = conn.search(None, "UNSEEN")
        if typ != "OK" or not data or not data[0]:
            return []
        msg_nums = data[0].split()[-limit:]
        for num in msg_nums:
            ftyp, msg_data = conn.fetch(num, "(RFC822)")
            if ftyp != "OK" or not msg_data:
                continue
            raw_bytes = None
            for part in msg_data:
                if isinstance(part, tuple) and len(part) >= 2:
                    raw_bytes = part[1]
                    break
            if not raw_bytes:
                continue
            parsed_msg = email.message_from_bytes(raw_bytes)
            sender_name, sender_email = _parse_sender(parsed_msg.get("From", ""))
            subject = _decode_mime_str(parsed_msg.get("Subject", ""))
            rfc_mid = _decode_mime_str(parsed_msg.get("Message-ID", ""))
            recv_dt = _parse_date(parsed_msg.get("Date"))
            body = extract_email_body(parsed_msg)
            out.append(
                {
                    "message_uid": num.decode("ascii", errors="ignore"),
                    "rfc_message_id": rfc_mid or f"<uid-{num.decode('ascii', errors='ignore')}@{host}>",
                    "sender_name": sender_name,
                    "sender_email": sender_email,
                    "subject": subject,
                    "raw_body": body,
                    "received_at": recv_dt,
                }
            )
    finally:
        try:
            conn.logout()
        except Exception:
            pass
    return out


def test_imap_connection(cfg: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """Verify IMAP credentials and return mailbox unseen/total message counts."""
    conf = cfg or get_mail_config(mask_secret=False)
    host = str(conf.get("imap_host") or "").strip()
    port = int(conf.get("imap_port") or 993)
    user = str(conf.get("imap_user") or "").strip()
    pw = str(conf.get("imap_password") or "").strip()
    folder = str(conf.get("imap_folder") or "INBOX").strip() or "INBOX"
    use_ssl = bool(conf.get("use_ssl", True))
    if not host or not user or not pw:
        return {"ok": False, "detail": "IMAP host, user, and password are required."}

    conn = imaplib.IMAP4_SSL(host, port) if use_ssl else imaplib.IMAP4(host, port)
    try:
        conn.login(user, pw)
        typ, data = conn.select(folder, readonly=True)
        total = int(data[0]) if typ == "OK" and data and data[0] else 0
        _, unseen_data = conn.search(None, "UNSEEN")
        unseen = len(unseen_data[0].split()) if unseen_data and unseen_data[0] else 0
        return {"ok": True, "detail": f"Connected to {user} ({folder})", "total": total, "unseen": unseen}
    except Exception as exc:
        return {"ok": False, "detail": f"IMAP connection failed: {exc}"}
    finally:
        try:
            conn.logout()
        except Exception:
            pass


async def poll_jd_mailbox_once(force: bool = False) -> dict[str, Any]:
    """Poll IMAP inbox once, ingest UNSEEN JD emails, and return counts."""
    cfg = get_mail_config(mask_secret=False)
    if not force and not cfg.get("enabled"):
        return {"status": "disabled", "fetched": 0, "results": []}
    if not cfg.get("imap_user") or not cfg.get("imap_password"):
        msg = "Mailbox polling skipped: IMAP credentials not configured."
        _record_poll_status(msg)
        return {"status": "unconfigured", "fetched": 0, "detail": msg, "results": []}

    try:
        items = await asyncio.to_thread(_fetch_unseen_imap_messages, cfg)
    except Exception as exc:
        err = f"IMAP poll error: {exc}"
        _record_poll_status(err)
        logger.warning(err)
        return {"status": "error", "fetched": 0, "detail": err, "results": []}

    results: list[dict[str, Any]] = []
    for item in items:
        try:
            res = await ingest_single_email_payload(
                sender_name=item["sender_name"],
                sender_email=item["sender_email"],
                subject=item["subject"],
                raw_body=item["raw_body"],
                rfc_message_id=item["rfc_message_id"],
                message_uid=item["message_uid"],
                received_at=item["received_at"],
            )
            results.append(res)
        except Exception as exc:
            logger.exception("Failed ingesting email '%s': %s", item.get("subject"), exc)
            results.append({"status": "error", "subject": item.get("subject"), "detail": str(exc)})

    _record_poll_status(f"OK: checked {len(items)} unseen email(s)")
    return {"status": "ok", "fetched": len(items), "results": results}

