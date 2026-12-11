"""Watcher task: polls Apify LinkedIn post scraper and enqueues new posts for analysis."""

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

    if not path.exists():
        raise FileNotFoundError(f"Search config not found: {path}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if isinstance(raw, list):
        return [str(q).strip() for q in raw if str(q).strip()]
    if isinstance(raw, dict):
        queries = raw.get("queries", [])
        return [str(q).strip() for q in queries if str(q).strip()]
    return []


def _extract_post_fields(item: dict[str, Any]) -> dict[str, Any]:
    """Normalize Apify LinkedIn post item fields across common actor output shapes."""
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
    posted_at_raw: Optional[str] = item.get("postedAt") or item.get("posted_at") or item.get("time")

    detected_at = datetime.now(timezone.utc)
    if posted_at_raw:
        try:
            detected_at = datetime.fromisoformat(str(posted_at_raw).replace("Z", "+00:00"))
        except ValueError:
            pass

    return {
        "source": "linkedin",
        "source_post_id": str(source_post_id).strip(),
        "post_url": str(post_url).strip() or None,
        "author_name": author_name,
        "author_url": author_profile_url,
        "author_headline": author_headline,
        "company": company,
        "post_text": str(post_text).strip(),
        "detected_at": detected_at,
    }


def insert_post_if_new(post_data: dict[str, Any]) -> Optional[int]:
    """Insert a post into posts with ON CONFLICT (source_post_id) DO NOTHING and return new id."""
    if not post_data.get("source_post_id") or not post_data.get("post_text"):
        return None

    with get_sync_session() as session:
        result = session.execute(
            text(
                "INSERT INTO posts "
                "(source, source_post_id, author_name, author_url, author_headline, company, post_text, detected_at, status) "
                "VALUES (:source, :source_post_id, :author_name, :author_url, :author_headline, :company, :post_text, :detected_at, 'new') "
                "ON CONFLICT (source_post_id) DO NOTHING "
                "RETURNING id"
            ),
            {
                "source": post_data.get("source", "linkedin"),
                "source_post_id": post_data["source_post_id"],
                "author_name": post_data.get("author_name"),
                "author_url": post_data.get("author_url"),
                "author_headline": post_data.get("author_headline"),
                "company": post_data.get("company"),
                "post_text": post_data["post_text"],
                "detected_at": post_data.get("detected_at") or datetime.now(timezone.utc),
            },
        )
        row = result.first()
        return int(row[0]) if row else None


@celery_app.task(name="app.tasks.watcher.watch_for_posts")
def watch_for_posts() -> dict[str, Any]:
    """Fetch new LinkedIn posts via Apify, deduplicate, insert, and enqueue analysis."""
    if not is_feature_enabled("ENABLE_LINKEDIN_SCRAPING", default=False):
        write_audit_log_sync(
            "INFO",
            "watcher",
            "LinkedIn scraping disabled (ENABLE_LINKEDIN_SCRAPING!=true).",
        )
        return {"status": "disabled", "inserted": 0, "fetched": 0}

    queries = load_search_queries()
    if not queries:
        write_audit_log_sync("WARNING", "watcher", "No search queries configured in searches.yaml.")
        return {"inserted": 0, "fetched": 0}

    try:
        items = asyncio.run(run_linkedin_post_scraper(queries, max_results=5))
    except MissingCredentialError as exc:
        write_audit_log_sync("ERROR", "watcher", str(exc))
        raise

    if not items:
        write_audit_log_sync(
            level="WARNING",
            service="watcher",
            message="apify_free_tier_limit_reached",
            meta={"queries": queries},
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
        message=f"Watcher fetched {len(items)} post(s), inserted {len(inserted_ids)} new.",
        meta={"fetched": len(items), "inserted_ids": inserted_ids},
    )
    return {"fetched": len(items), "inserted": len(inserted_ids), "post_ids": inserted_ids}

