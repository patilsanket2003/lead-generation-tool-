"""Watcher task: discovers LinkedIn hiring/vendor posts, deduplicates, checks freshness, and queues analysis."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import redis
import yaml
from sqlalchemy import text

from app.celery_app import celery_app
from app.models import get_sync_session, is_feature_enabled, write_audit_log_sync
from app.services.apify_client import MissingCredentialError, run_linkedin_post_scraper
from app.services.free_scraper import free_search_posts
from app.services.keyword_intelligence import generate_smart_search_queries
from app.services.lead_scoring import (
    normalize_canonical_url,
    normalize_content_hash,
    parse_post_age_to_datetime,
    token_jaccard_similarity,
)
from app.services.scraper_guard import get_scraper_provider
from app.tasks.analyser import analyse_post

logger = logging.getLogger(__name__)

SEARCHES_PATH = Path(__file__).resolve().parent.parent.parent / "config" / "searches.yaml"


def load_search_queries(path: Path = SEARCHES_PATH) -> list[str]:
    """Load LinkedIn search queries from Redis override or config/searches.yaml."""
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            raw_json = client.get("bd_agent:searches")
            if raw_json:
                items = json.loads(raw_json)
                if isinstance(items, list) and items:
                    return [str(q).strip() for q in items if str(q).strip()]
        except Exception:
            pass

    if path.exists():
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            return [str(q).strip() for q in raw if str(q).strip()]
        if isinstance(raw, dict):
            queries = raw.get("queries", [])
            if queries:
                return [str(q).strip() for q in queries if str(q).strip()]
    return generate_smart_search_queries(include_locations=True, max_queries=14, syntax="plain")


def _extract_post_fields(item: dict[str, Any]) -> dict[str, Any]:
    """Normalize Apify or StealthBrowser LinkedIn post item fields."""
    author_obj = item.get("author") if isinstance(item.get("author"), dict) else {}

    post_url = (
        item.get("postUrl")
        or item.get("url")
        or item.get("post_url")
        or ""
    )
    source_post_id = (
        post_url
        or item.get("urn")
        or item.get("postId")
        or item.get("id")
        or ""
    )
    post_text = (
        item.get("text")
        or item.get("postText")
        or item.get("commentary")
        or item.get("post_text")
        or ""
    )
    author_name = (
        item.get("authorName")
        or item.get("author_name")
        or author_obj.get("name")
        or author_obj.get("fullName")
    )
    author_profile_url = (
        item.get("authorProfileUrl")
        or item.get("authorUrl")
        or item.get("author_url")
        or author_obj.get("profileUrl")
        or author_obj.get("url")
    )
    author_headline = (
        item.get("authorHeadline")
        or item.get("author_headline")
        or author_obj.get("headline")
        or author_obj.get("occupation")
    )
    company = (
        item.get("company")
        or item.get("authorCompany")
        or author_obj.get("company")
    )
    posted_at_raw: Optional[str] = (
        item.get("postedAt")
        or item.get("posted_at")
        or item.get("post_age")
        or item.get("time")
    )

    now = datetime.now(timezone.utc)
    published_at = parse_post_age_to_datetime(posted_at_raw, reference_dt=now)
    canonical_url = normalize_canonical_url(str(post_url or source_post_id))
    c_hash = normalize_content_hash(str(post_text))

    return {
        "source": "linkedin",
        "source_post_id": str(source_post_id).strip(),
        "canonical_post_url": canonical_url or None,
        "content_hash": c_hash or None,
        "post_url": str(post_url).strip() or None,
        "author_name": author_name,
        "author_url": author_profile_url,
        "author_headline": author_headline,
        "company": company,
        "post_text": str(post_text).strip(),
        "detected_at": now,
        "post_published_at": published_at,
    }


def insert_post_if_new(post_data: dict[str, Any]) -> Optional[int]:
    """Deduplicate by ID/URL/hash/semantic overlap; insert or update if content changed."""
    source_id = post_data.get("source_post_id")
    post_text = post_data.get("post_text")
    if not source_id or not post_text:
        return None

    canonical_url = post_data.get("canonical_post_url")
    c_hash = post_data.get("content_hash")

    with get_sync_session() as session:
        # 1. Exact source_post_id or canonical_post_url check
        existing = session.execute(
            text(
                "SELECT id, content_hash FROM posts "
                "WHERE source_post_id = :sid OR (:curl IS NOT NULL AND canonical_post_url = :curl) "
                "ORDER BY id ASC LIMIT 1"
            ),
            {"sid": source_id, "curl": canonical_url},
        ).mappings().first()

        if existing is not None:
            if c_hash and existing.get("content_hash") != c_hash:
                session.execute(
                    text(
                        "UPDATE posts SET post_text = :post_text, content_hash = :c_hash, "
                        "post_published_at = COALESCE(:pub_at, post_published_at), "
                        "status = 'new', updated_at = NOW() "
                        "WHERE id = :pid"
                    ),
                    {
                        "post_text": post_text,
                        "c_hash": c_hash,
                        "pub_at": post_data.get("post_published_at"),
                        "pid": int(existing["id"]),
                    },
                )
                return int(existing["id"])
            return None

        # 2. Content hash or semantic similarity check across last 30 days
        duplicate_of_id: Optional[int] = None
        if c_hash:
            hash_hit = session.execute(
                text(
                    "SELECT id FROM posts WHERE content_hash = :c_hash AND is_duplicate = FALSE "
                    "ORDER BY id ASC LIMIT 1"
                ),
                {"c_hash": c_hash},
            ).first()
            if hash_hit:
                duplicate_of_id = int(hash_hit[0])

        if duplicate_of_id is None:
            recent_rows = session.execute(
                text(
                    "SELECT id, post_text FROM posts "
                    "WHERE is_duplicate = FALSE AND detected_at >= NOW() - INTERVAL '30 days' "
                    "ORDER BY id DESC LIMIT 120"
                )
            ).mappings().all()
            for r in recent_rows:
                if token_jaccard_similarity(post_text, str(r["post_text"] or "")) >= 0.85:
                    duplicate_of_id = int(r["id"])
                    break

        if duplicate_of_id is not None:
            session.execute(
                text(
                    "INSERT INTO posts "
                    "(source, source_post_id, canonical_post_url, content_hash, author_name, author_url, "
                    "author_headline, company, post_text, detected_at, post_published_at, is_duplicate, duplicate_of_post_id, status) "
                    "VALUES (:source, :source_post_id, :canonical_post_url, :content_hash, :author_name, :author_url, "
                    ":author_headline, :company, :post_text, :detected_at, :post_published_at, TRUE, :dup_id, 'duplicate') "
                    "ON CONFLICT (source_post_id) DO NOTHING"
                ),
                {
                    "source": post_data.get("source", "linkedin"),
                    "source_post_id": source_id,
                    "canonical_post_url": canonical_url,
                    "content_hash": c_hash,
                    "author_name": post_data.get("author_name"),
                    "author_url": post_data.get("author_url"),
                    "author_headline": post_data.get("author_headline"),
                    "company": post_data.get("company"),
                    "post_text": post_text,
                    "detected_at": post_data.get("detected_at") or datetime.now(timezone.utc),
                    "post_published_at": post_data.get("post_published_at") or datetime.now(timezone.utc),
                    "dup_id": duplicate_of_id,
                },
            )
            return None

        # 3. Genuine unique new post
        result = session.execute(
            text(
                "INSERT INTO posts "
                "(source, source_post_id, canonical_post_url, content_hash, author_name, author_url, "
                "author_headline, company, post_text, detected_at, post_published_at, is_duplicate, status) "
                "VALUES (:source, :source_post_id, :canonical_post_url, :content_hash, :author_name, :author_url, "
                ":author_headline, :company, :post_text, :detected_at, :post_published_at, FALSE, 'new') "
                "ON CONFLICT (source_post_id) DO NOTHING "
                "RETURNING id"
            ),
            {
                "source": post_data.get("source", "linkedin"),
                "source_post_id": source_id,
                "canonical_post_url": canonical_url,
                "content_hash": c_hash,
                "author_name": post_data.get("author_name"),
                "author_url": post_data.get("author_url"),
                "author_headline": post_data.get("author_headline"),
                "company": post_data.get("company"),
                "post_text": post_text,
                "detected_at": post_data.get("detected_at") or datetime.now(timezone.utc),
                "post_published_at": post_data.get("post_published_at") or datetime.now(timezone.utc),
            },
        )
        row = result.first()
        return int(row[0]) if row else None


@celery_app.task(name="app.tasks.watcher.watch_for_posts")
def watch_for_posts() -> dict[str, Any]:
    """Fetch new LinkedIn posts via configured provider (apify / stealth / hybrid), deduplicate, and score."""
    if not is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", default=False):
        write_audit_log_sync(
            "INFO",
            "watcher",
            "LinkedIn scraping disabled (ENABLE_LINKEDIN_SCRAPING!=true).",
        )
        return {"status": "disabled", "inserted": 0, "fetched": 0}

    base_queries = load_search_queries()
    # Combine user queries with dynamic expansions learned from qualified leads
    with get_sync_session() as session:
        q_rows = session.execute(
            text(
                "SELECT p.post_text FROM posts p "
                "JOIN analyses a ON a.post_id = p.id "
                "WHERE a.priority IN ('HOT', 'WARM') ORDER BY p.id DESC LIMIT 10"
            )
        ).scalars().all()
    dynamic_queries = generate_smart_search_queries(
        qualified_posts_texts=[str(t) for t in q_rows],
        include_locations=True,
        max_queries=16,
        syntax="plain",
    )
    all_queries = list(dict.fromkeys([*base_queries, *dynamic_queries]))
    if not all_queries:
        write_audit_log_sync("WARNING", "watcher", "No search queries configured.")
        return {"inserted": 0, "fetched": 0}

    provider = get_scraper_provider()
    items: list[dict[str, Any]] = []

    if provider in {"stealth", "hybrid"}:
        idx = 0
        redis_url = os.getenv("REDIS_URL", "").strip()
        if redis_url:
            try:
                client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
                idx = int(client.incr("bd_agent:watcher:query_cursor") or 1) - 1
            except Exception:
                pass
        target_query = all_queries[idx % len(all_queries)]
        try:
            res = asyncio.run(
                free_search_posts(
                    query=target_query,
                    max_results=12,
                    sort_by="date_posted",
                    expand_more=True,
                    enforce_guard=True,
                )
            )
            items = list(res.get("items") or [])
        except Exception as exc:
            write_audit_log_sync(
                level="INFO",
                service="watcher",
                message=f"Stealth watcher paused/skipped for query '{target_query}': {exc}",
                meta={"provider": provider, "query": target_query},
            )
            return {"status": "guarded_skip", "provider": provider, "reason": str(exc), "inserted": 0, "fetched": 0}
    else:
        try:
            items = asyncio.run(run_linkedin_post_scraper(base_queries[:6], max_results=5))
        except MissingCredentialError as exc:
            write_audit_log_sync("ERROR", "watcher", str(exc))
            raise

        if not items:
            write_audit_log_sync(
                level="WARNING",
                service="watcher",
                message="apify_free_tier_limit_reached",
                meta={"queries": base_queries},
            )
            return {"inserted": 0, "fetched": 0}

    inserted_ids: list[int] = []
    for item in items:
        extracted = _extract_post_fields(item)
        new_post_id = insert_post_if_new(extracted)
        if new_post_id is not None:
            inserted_ids.append(new_post_id)
            analyse_post.delay(new_post_id)

    write_audit_log_sync(
        level="INFO",
        service="watcher",
        message=f"Watcher ({provider}) fetched {len(items)} post(s), inserted {len(inserted_ids)} unique new.",
        meta={"provider": provider, "fetched": len(items), "inserted_ids": inserted_ids},
    )
    return {"provider": provider, "fetched": len(items), "inserted": len(inserted_ids), "post_ids": inserted_ids}
