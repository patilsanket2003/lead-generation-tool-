"""Zero-cost LinkedIn search and profile scraper built on StealthBrowser (sandboxed Lab).

This module is intentionally isolated from the production Apify pipeline (`apify_client.py`)
and never writes to PostgreSQL tables. It lets users test free LinkedIn post discovery,
people search, and profile enrichment inside the Free Lab UI tab before deciding whether
to replace Apify.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import random
import re
import time
from typing import Any
from urllib.parse import parse_qs, quote_plus, unquote, urlparse

from app.services.lead_scoring import enrich_company_email_waterfall
from app.services.scraper_guard import (
    get_scraper_proxy,
    pick_healthy_scraper_identity,
    record_canary_zero_cards,
    record_scraper_usage,
    reset_canary_zero_cards,
    trip_scraper_lock,
)
from app.services.stealth_browser import BlockDetected, StealthBrowser

logger = logging.getLogger(__name__)

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_AGE_RE = re.compile(r"^(\d+\s*(?:s|m|h|d|w|mo|yr)s?|now)\s*(?:•.*)?$", re.IGNORECASE)
_DEGREE_RE = re.compile(r"^(?:•\s*)?(?:1st|2nd|3rd\+?)$", re.IGNORECASE)


def _resolve_guarded_session(
    kind: str,
    session_name: str = "",
    enforce_guard: bool = False,
) -> tuple[str, str, dict[str, Any]]:
    ident, meta = pick_healthy_scraper_identity(
        kind=kind,
        respect_schedule=enforce_guard,
        enforce_quota=enforce_guard,
        preferred_identity=session_name,
    )
    return ident, get_scraper_proxy(), meta


async def _attach_bandwidth_filter(page: Any) -> None:
    """Abort heavy media/font requests to cut residential proxy data without altering DOM."""
    async def _route_handler(route: Any) -> None:
        try:
            if route.request.resource_type in {"media", "font"}:
                await route.abort()
                return
        except Exception:
            pass
        await route.continue_()

    try:
        await page.route("**/*", _route_handler)
    except Exception:
        pass


async def _human_scroll(page: Any, steps: int = 3) -> None:
    """Scroll page in irregular human-like chunks with randomized reading pauses."""
    for _ in range(max(1, steps)):
        px = random.randint(240, 560)
        await page.evaluate("(y) => window.scrollBy({top: y, behavior: 'smooth'})", px)
        await asyncio.sleep(random.uniform(0.9, 2.0))


def _assert_authenticated(current_url: str, title: str, identity_name: str = "") -> None:
    low = (current_url or "").lower()
    if any(tok in low for tok in ("/login", "/authwall", "/uas/login")):
        msg = "LinkedIn redirected to login/authwall. Reconnect the scraper account under Setup."
        if identity_name:
            trip_scraper_lock(identity_name, msg, hours=24.0)
        raise RuntimeError(msg)
    if any(tok in low for tok in ("/checkpoint", "/challenge", "captcha")):
        msg = f"LinkedIn security checkpoint encountered ({current_url}). Session locked for 24h."
        if identity_name:
            trip_scraper_lock(identity_name, msg, hours=24.0)
        raise RuntimeError(msg)
    if "sign in" in (title or "").lower() and "search" not in (title or "").lower():
        msg = "LinkedIn session appears signed out. Reconnect under Setup."
        if identity_name:
            trip_scraper_lock(identity_name, msg, hours=24.0)
        raise RuntimeError(msg)


def _unwrap_linkedin_redirect(url: str) -> str:
    if not url:
        return ""
    if "linkedin.com/safety/go" in url:
        try:
            qs = parse_qs(urlparse(url).query)
            if qs.get("url"):
                return unquote(qs["url"][0])
        except Exception:
            pass
    return url


def _extract_emails_from_text_and_links(text: str, mailtos: list[str]) -> list[str]:
    found: list[str] = []
    seen: set[str] = set()
    for raw in [*mailtos, *_EMAIL_RE.findall(text or "")]:
        cleaned = raw.replace("mailto:", "").strip().strip(".,;:()[]<>").lower()
        if cleaned and "@" in cleaned and cleaned not in seen:
            seen.add(cleaned)
            found.append(cleaned)
    return found


def _parse_feed_card(raw_card: dict[str, Any]) -> dict[str, Any]:
    raw_text = (raw_card.get("raw_text") or "").strip()
    lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]

    # LinkedIn prefixes search feed cards with "Feed post"
    if lines and lines[0].lower() == "feed post":
        lines = lines[1:]

    links = raw_card.get("links") or []
    author_url = ""
    author_name = ""
    for link in links:
        href = (link.get("href") or "").split("?")[0]
        if "/in/" in href or "/company/" in href:
            author_url = href
            txt = (link.get("text") or "").strip()
            if txt and not author_name:
                author_name = txt.splitlines()[0].strip()
            break

    # Clean author_name if line had bullet degree attached
    if not author_name and lines:
        author_name = lines[0]
    author_name = re.sub(r"\s*•\s*(?:1st|2nd|3rd\+?)\s*$", "", author_name).strip()

    # Locate post age & headline/body split around age + Follow button
    age_idx = -1
    post_age = ""
    for idx, ln in enumerate(lines[:8]):
        m = _AGE_RE.match(ln)
        if m:
            age_idx = idx
            post_age = m.group(1).strip()
            break

    headline = ""
    body_start = 1
    if age_idx >= 1:
        headline_parts = [
            ln for ln in lines[1:age_idx]
            if ln.lower() != author_name.lower() and not _DEGREE_RE.match(ln)
        ]
        headline = " · ".join(headline_parts)
        body_start = age_idx + 1
    elif len(lines) > 1 and _DEGREE_RE.match(lines[1]):
        body_start = 2

    if body_start < len(lines) and lines[body_start].lower() in {"follow", "following", "connect"}:
        body_start += 1

    body_lines = lines[body_start:]
    # Remove trailing "... more" indicator
    while body_lines and body_lines[-1] in {"… more", "... more", "more"}:
        body_lines.pop()
    post_text = "\n".join(body_lines).strip()

    mailtos = []
    external_links = []
    seen_ext: set[str] = set()
    for link in links:
        href = link.get("href") or ""
        if href.startswith("mailto:"):
            mailtos.append(href)
        elif href.startswith("http") and "linkedin.com/in/" not in href and "linkedin.com/company/" not in href and "linkedin.com/search/" not in href:
            resolved = _unwrap_linkedin_redirect(href)
            if resolved not in seen_ext:
                seen_ext.add(resolved)
                external_links.append(resolved)

    emails = _extract_emails_from_text_and_links(post_text, mailtos)
    urns = raw_card.get("urn_matches") or []
    post_urls = raw_card.get("post_urls") or []
    copied_url = (raw_card.get("copied_post_url") or "").strip()
    post_url = copied_url or (post_urls[0] if post_urls else (
        f"https://www.linkedin.com/feed/update/{urns[0]}/" if urns else ""
    ))

    sig_src = f"{author_url}|{post_text[:120]}".encode("utf-8", errors="ignore")
    synthetic_id = f"stealth:{hashlib.sha256(sig_src).hexdigest()[:14]}"

    return {
        "id": urns[0] if urns else synthetic_id,
        "post_url": post_url,
        "author_name": author_name or "Unknown",
        "author_headline": headline,
        "author_url": author_url,
        "post_age": post_age,
        "post_text": post_text,
        "extracted_emails": emails,
        "external_links": external_links[:5],
        "image_count": int(raw_card.get("img_count") or 0),
        "urn": urns[0] if urns else "",
    }


def _parse_people_card(raw_card: dict[str, Any]) -> dict[str, Any]:
    raw_text = (raw_card.get("raw_text") or "").strip()
    lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
    profile_links = raw_card.get("profile_links") or []
    profile_url = profile_links[0]["href"].split("?")[0] if profile_links else ""

    cleaned_lines = [
        ln for ln in lines
        if ln.lower() not in {"connect", "follow", "message", "view", "pending"}
        and not _DEGREE_RE.match(ln)
    ]

    first_line = cleaned_lines[0] if cleaned_lines else "LinkedIn Member"
    is_masked = (not profile_url) or first_line.lower().startswith("linkedin member")
    name = re.sub(r"\s*•\s*(?:1st|2nd|3rd\+?)\s*$", "", first_line).strip()
    headline = cleaned_lines[1] if len(cleaned_lines) > 1 else ""
    location = cleaned_lines[2] if len(cleaned_lines) > 2 else ""
    extra = " | ".join(cleaned_lines[3:]) if len(cleaned_lines) > 3 else ""

    return {
        "name": name or "LinkedIn Member",
        "headline": headline,
        "location": location,
        "current_or_past": extra,
        "profile_url": profile_url,
        "is_masked": is_masked,
    }


async def free_search_posts(
    query: str,
    max_results: int = 5,
    sort_by: str = "date_posted",
    expand_more: bool = True,
    session_name: str = "",
    enforce_guard: bool = False,
) -> dict[str, Any]:
    """Search LinkedIn hiring/content posts via StealthBrowser without calling Apify."""
    clean_query = (query or "").strip()
    if not clean_query:
        raise ValueError("Search query cannot be empty.")

    resolved_session, proxy_url, guard_meta = _resolve_guarded_session(
        kind="search",
        session_name=session_name,
        enforce_guard=enforce_guard,
    )
    limit = max(1, min(int(max_results or 5), 15))
    started = time.monotonic()

    url = f"https://www.linkedin.com/search/results/content/?keywords={quote_plus(clean_query)}"
    if sort_by == "date_posted":
        url += '&sortBy=%22date_posted%22'

    captured_urns: list[str] = []

    async with StealthBrowser() as sb:
        await sb.launch_session(
            resolved_session,
            proxy_url=proxy_url,
            load_saved_cookies=True,
        )
        page = sb.browser.page
        await _attach_bandwidth_filter(page)

        async def _on_response(resp: Any) -> None:
            try:
                if "voyager/api" in resp.url and resp.status == 200:
                    body = await resp.text()
                    for m in re.findall(r"urn:li:(?:activity|ugcPost):[0-9]+", body):
                        if m not in captured_urns:
                            captured_urns.append(m)
            except Exception:
                pass

        page.on("response", lambda r: asyncio.create_task(_on_response(r)))

        try:
            await sb.navigate_to(url)
        except BlockDetected as exc:
            trip_scraper_lock(resolved_session, f"BlockDetected on post search: {exc}", hours=24.0)
            raise

        await asyncio.sleep(random.uniform(2.8, 4.2))
        _assert_authenticated(page.url, await page.title(), identity_name=resolved_session)

        # Humanized gentle scrolling until enough cards load (max 3 passes)
        for _ in range(3):
            cnt = await page.evaluate("() => document.querySelectorAll('main [role=\"listitem\"]').length")
            if cnt >= limit:
                break
            await _human_scroll(page, steps=2)

        if expand_more:
            await page.evaluate(
                """(maxCards) => {
                    const cards = Array.from(document.querySelectorAll('main [role="listitem"]')).slice(0, maxCards);
                    for (const c of cards) {
                        const btns = Array.from(c.querySelectorAll('button'));
                        for (const b of btns) {
                            const t = (b.innerText || '').trim().toLowerCase();
                            if (t === '… more' || t === '... more' || t === 'more') {
                                try { b.click(); } catch (_) {}
                                break;
                            }
                        }
                    }
                }""",
                limit,
            )
            await asyncio.sleep(0.8)

        raw_cards = await page.evaluate(
            """(maxCards) => {
                const items = Array.from(document.querySelectorAll('main [role="listitem"]'));
                return items.slice(0, maxCards).map((el) => {
                    const links = Array.from(el.querySelectorAll('a[href]')).map(a => ({
                        href: a.href || '',
                        text: (a.innerText || '').trim().slice(0, 120)
                    }));
                    const html = el.outerHTML || '';
                    const urn_matches = Array.from(new Set(html.match(/urn:li:(?:activity|ugcPost|share):[0-9]+/g) || []));
                    const post_urls = Array.from(new Set(html.match(/https:\\/\\/www\\.linkedin\\.com\\/(?:feed\\/update|posts)\\/[^"'\\s<>]+/g) || []));
                    return {
                        raw_text: (el.innerText || '').trim(),
                        links,
                        urn_matches,
                        post_urls,
                        img_count: el.querySelectorAll('img').length,
                    };
                });
            }""",
            limit,
        )

        # Capture exact post link for each card via LinkedIn's "Copy link to post" menu action
        await page.evaluate(
            """() => {
                window.__freeLabLastCopied = '';
                const saveCopy = (txt) => {
                    if (typeof txt === 'string' && txt.includes('http')) {
                        window.__freeLabLastCopied = txt.trim();
                    }
                };
                if (navigator.clipboard && navigator.clipboard.writeText) {
                    const origWrite = navigator.clipboard.writeText.bind(navigator.clipboard);
                    navigator.clipboard.writeText = async (txt) => {
                        saveCopy(txt);
                        try { return await origWrite(txt); } catch (_) { return; }
                    };
                } else {
                    Object.defineProperty(navigator, 'clipboard', {
                        value: { writeText: async (txt) => { saveCopy(txt); } },
                        configurable: true,
                    });
                }
            }"""
        )

        card_handles = await page.query_selector_all('main [role="listitem"]')
        for idx, card in enumerate(card_handles[:len(raw_cards)]):
            if raw_cards[idx].get("post_urls") or raw_cards[idx].get("urn_matches"):
                continue
            try:
                ctrl_btn = await card.query_selector('button[aria-label^="Open control menu"], button[aria-label*="control menu" i]')
                if not ctrl_btn:
                    continue
                for attempt in range(2):
                    await ctrl_btn.evaluate("el => el.scrollIntoView({block: 'center', inline: 'nearest'})")
                    await asyncio.sleep(0.25)
                    await page.evaluate("() => { window.__freeLabLastCopied = ''; }")
                    await ctrl_btn.click(timeout=2000)

                    copy_loc = page.locator('text="Copy link to post"').last
                    clicked_copy = False
                    try:
                        await copy_loc.wait_for(state="visible", timeout=1500)
                        await copy_loc.click(timeout=1500)
                        clicked_copy = True
                    except Exception:
                        clicked_copy = await page.evaluate(
                            """() => {
                                const candidates = Array.from(document.querySelectorAll('[role="menu"] *, .artdeco-dropdown__content *, [data-testid*="dropdown"] *'));
                                for (const el of candidates.reverse()) {
                                    const txt = (el.innerText || '').trim().toLowerCase();
                                    if (txt === 'copy link to post' || txt.startsWith('copy link to post')) {
                                        const target = el.closest('button, [role="menuitem"], [role="button"], li, div') || el;
                                        target.click();
                                        return true;
                                    }
                                }
                                return false;
                            }"""
                        )

                    if clicked_copy:
                        for _ in range(5):
                            await asyncio.sleep(0.2)
                            copied = await page.evaluate("() => window.__freeLabLastCopied || ''")
                            if copied:
                                raw_cards[idx]["copied_post_url"] = copied
                                break
                    await page.keyboard.press("Escape")
                    await asyncio.sleep(0.2)
                    if raw_cards[idx].get("copied_post_url"):
                        break
            except Exception as exc:
                logger.debug("Free Lab copy-link extraction skipped for card %s: %s", idx, exc)
                try:
                    await page.keyboard.press("Escape")
                except Exception:
                    pass

        final_url = page.url
        main_len = await page.evaluate("() => (document.querySelector('main')?.innerText || '').length")

    parsed_posts = [_parse_feed_card(c) for c in raw_cards]
    record_scraper_usage(resolved_session, kind="search")
    if not parsed_posts and main_len > 300:
        record_canary_zero_cards(resolved_session, clean_query)
    elif parsed_posts:
        reset_canary_zero_cards(resolved_session)

    return {
        "mode": "posts",
        "query": clean_query,
        "sort_by": sort_by,
        "scraper_identity": resolved_session,
        "is_outreach_fallback": guard_meta.get("is_outreach_fallback", False),
        "proxy_used": bool(proxy_url),
        "search_url": final_url,
        "duration_sec": round(time.monotonic() - started, 1),
        "count": len(parsed_posts),
        "captured_graphql_urns": captured_urns[:20],
        "items": parsed_posts,
    }


async def free_search_people(
    keywords: str,
    max_results: int = 5,
    session_name: str = "",
    enforce_guard: bool = False,
) -> dict[str, Any]:
    """Search LinkedIn people profiles via StealthBrowser without calling Apify."""
    clean_kw = (keywords or "").strip()
    if not clean_kw:
        raise ValueError("People search keywords cannot be empty.")

    resolved_session, proxy_url, guard_meta = _resolve_guarded_session(
        kind="search",
        session_name=session_name,
        enforce_guard=enforce_guard,
    )
    limit = max(1, min(int(max_results or 5), 10))
    started = time.monotonic()
    url = f"https://www.linkedin.com/search/results/people/?keywords={quote_plus(clean_kw)}"

    async with StealthBrowser() as sb:
        await sb.launch_session(
            resolved_session,
            proxy_url=proxy_url,
            load_saved_cookies=True,
        )
        page = sb.browser.page
        await _attach_bandwidth_filter(page)
        try:
            await sb.navigate_to(url)
        except BlockDetected as exc:
            trip_scraper_lock(resolved_session, f"BlockDetected on people search: {exc}", hours=24.0)
            raise
        await asyncio.sleep(random.uniform(2.8, 4.0))
        _assert_authenticated(page.url, await page.title(), identity_name=resolved_session)

        await _human_scroll(page, steps=2)

        raw_cards = await page.evaluate(
            """(maxCards) => {
                const items = Array.from(document.querySelectorAll('main [role="listitem"], li.reusable-search__result-container'));
                return items.slice(0, maxCards).map((el) => ({
                    profile_links: Array.from(el.querySelectorAll('a[href*="/in/"]')).map(a => ({
                        href: (a.href || '').split('?')[0],
                        text: (a.innerText || '').trim().slice(0, 140),
                    })),
                    raw_text: (el.innerText || '').trim().slice(0, 600),
                }));
            }""",
            limit,
        )
        final_url = page.url

    people = [_parse_people_card(c) for c in raw_cards]
    record_scraper_usage(resolved_session, kind="search")
    return {
        "mode": "people",
        "keywords": clean_kw,
        "scraper_identity": resolved_session,
        "is_outreach_fallback": guard_meta.get("is_outreach_fallback", False),
        "proxy_used": bool(proxy_url),
        "search_url": final_url,
        "duration_sec": round(time.monotonic() - started, 1),
        "count": len(people),
        "open_profiles": sum(1 for p in people if not p["is_masked"]),
        "masked_profiles": sum(1 for p in people if p["is_masked"]),
        "items": people,
    }


async def free_enrich_profile(
    profile_url: str,
    session_name: str = "",
    enforce_guard: bool = False,
) -> dict[str, Any]:
    """Visit a single LinkedIn /in/... profile via StealthBrowser and extract profile details."""
    clean_url = (profile_url or "").strip().split("?")[0]
    if not clean_url.startswith("http") or "/in/" not in clean_url:
        raise ValueError("Enter a valid LinkedIn profile URL containing /in/ (e.g. https://www.linkedin.com/in/...).")

    resolved_session, proxy_url, guard_meta = _resolve_guarded_session(
        kind="profile",
        session_name=session_name,
        enforce_guard=enforce_guard,
    )
    started = time.monotonic()

    async with StealthBrowser() as sb:
        await sb.launch_session(
            resolved_session,
            proxy_url=proxy_url,
            load_saved_cookies=True,
        )
        page = sb.browser.page
        await _attach_bandwidth_filter(page)
        try:
            await sb.navigate_to(clean_url)
        except BlockDetected as exc:
            trip_scraper_lock(resolved_session, f"BlockDetected on profile visit: {exc}", hours=24.0)
            raise
        await asyncio.sleep(random.uniform(2.8, 4.0))
        title = await page.title()
        _assert_authenticated(page.url, title, identity_name=resolved_session)

        await _human_scroll(page, steps=2)

        raw_profile = await page.evaluate(
            """() => {
                const h1 = document.querySelector('main h1, h1');
                const companyLinks = Array.from(document.querySelectorAll('main a[href*="/company/"]')).map(a => ({
                    href: (a.href || '').split('?')[0],
                    text: (a.innerText || '').trim().slice(0, 200),
                })).filter(x => x.text);
                const sections = Array.from(document.querySelectorAll('main section'))
                    .map(s => (s.innerText || '').trim())
                    .filter(Boolean)
                    .slice(0, 8);
                const mailtos = Array.from(document.querySelectorAll('main a[href^="mailto:"]')).map(a => a.href);
                return {
                    url: location.href,
                    page_title: document.title || '',
                    h1: h1 ? h1.innerText.trim() : '',
                    company_links: companyLinks.slice(0, 8),
                    sections,
                    mailtos,
                };
            }"""
        )

    page_title = raw_profile.get("page_title") or ""
    title_name = re.sub(r"^\(\d+\)\s*", "", page_title).split("| LinkedIn")[0].strip()
    full_name = (raw_profile.get("h1") or title_name or "").strip()

    sections = raw_profile.get("sections") or []
    top_text = sections[1] if len(sections) > 1 and len(sections[1]) < len(sections[0]) else (sections[0] if sections else "")
    top_lines = [ln.strip() for ln in top_text.splitlines() if ln.strip()]

    headline = ""
    location = ""
    connections = ""
    for i, ln in enumerate(top_lines):
        if i == 0 and full_name and ln.lower() == full_name.lower():
            continue
        if not headline and not any(tok in ln.lower() for tok in ("contact info", "connections", "connect", "message")):
            headline = ln
            continue
        if not location and ("," in ln or "india" in ln.lower() or "united" in ln.lower() or "region" in ln.lower()):
            location = ln
            continue
        if "connection" in ln.lower():
            connections = ln

    about = ""
    experience = ""
    for sec in sections:
        low = sec.lower()
        if low.startswith("about\n") and not about:
            about = sec[6:].strip()
        elif low.startswith("experience\n") and not experience:
            experience = sec[11:].strip()[:1200]

    company_links = raw_profile.get("company_links") or []
    current_company = company_links[0]["text"].splitlines()[0].strip() if company_links else ""
    current_company_url = company_links[0]["href"] if company_links else ""

    all_text = "\n".join([headline, about, experience])
    emails = _extract_emails_from_text_and_links(all_text, raw_profile.get("mailtos") or [])
    record_scraper_usage(resolved_session, kind="profile")

    email_waterfall = await enrich_company_email_waterfall(
        company_name=current_company,
        author_name=full_name,
        post_text=all_text,
    )

    return {
        "mode": "profile",
        "scraper_identity": resolved_session,
        "is_outreach_fallback": guard_meta.get("is_outreach_fallback", False),
        "proxy_used": bool(proxy_url),
        "profile_url": raw_profile.get("url") or clean_url,
        "duration_sec": round(time.monotonic() - started, 1),
        "full_name": full_name,
        "headline": headline,
        "location": location,
        "connections": connections,
        "current_company": current_company,
        "current_company_url": current_company_url,
        "about": about[:800],
        "experience": experience,
        "extracted_emails": emails or ([email_waterfall["best_email"]] if email_waterfall.get("best_email") else []),
        "email_waterfall": email_waterfall,
        "company_links": company_links[:5],
    }

