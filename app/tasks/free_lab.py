"""Isolated Celery tasks for testing free StealthBrowser LinkedIn scraping in Free Lab."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Optional

import redis

from app.celery_app import celery_app
from app.services.free_scraper import (
    free_enrich_profile,
    free_search_people,
    free_search_posts,
)

logger = logging.getLogger(__name__)

FREE_LAB_STATE_KEY = "bd_agent:free_lab:state"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _redis_client() -> Optional[redis.Redis]:
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        return None
    try:
        return redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=2)
    except Exception:
        return None


def load_free_lab_state() -> dict[str, Any]:
    """Read current Free Lab sandbox state from Redis."""
    default_state: dict[str, Any] = {
        "job": {
            "run_id": "",
            "action": "",
            "status": "idle",
            "message": "",
            "error": "",
            "started_at": "",
            "finished_at": "",
        },
        "posts_result": None,
        "people_result": None,
        "profile_result": None,
    }
    client = _redis_client()
    if not client:
        return default_state
    try:
        raw = client.get(FREE_LAB_STATE_KEY)
        if raw:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                default_state.update(parsed)
    except Exception as exc:
        logger.warning("Failed to load Free Lab state: %s", exc)
    return default_state


def save_free_lab_state(state: dict[str, Any]) -> None:
    """Persist Free Lab sandbox state in Redis (7-day TTL, zero Postgres writes)."""
    client = _redis_client()
    if not client:
        return
    try:
        client.set(FREE_LAB_STATE_KEY, json.dumps(state), ex=86400 * 7)
    except Exception as exc:
        logger.warning("Failed to save Free Lab state: %s", exc)


def clear_free_lab_state() -> None:
    client = _redis_client()
    if not client:
        return
    try:
        client.delete(FREE_LAB_STATE_KEY)
    except Exception as exc:
        logger.warning("Failed to clear Free Lab state: %s", exc)


@celery_app.task(name="app.tasks.free_lab.run_free_lab_task")
def run_free_lab_task(run_id: str, action: str, params: dict[str, Any]) -> dict[str, Any]:
    """Execute one isolated Free Lab test (posts, people, or profile) via StealthBrowser."""
    state = load_free_lab_state()
    state["job"] = {
        "run_id": run_id,
        "action": action,
        "status": "running",
        "message": f"Running free {action} scrape via StealthBrowser (respecting LinkedIn rate limits)...",
        "error": "",
        "started_at": state.get("job", {}).get("started_at") or _now_iso(),
        "finished_at": "",
    }
    save_free_lab_state(state)

    try:
        if action == "posts":
            result = asyncio.run(
                free_search_posts(
                    query=str(params.get("query") or ""),
                    max_results=int(params.get("max_results") or 5),
                    sort_by=str(params.get("sort_by") or "date_posted"),
                    expand_more=bool(params.get("expand_more", True)),
                )
            )
            state = load_free_lab_state()
            state["posts_result"] = {**result, "ran_at": _now_iso()}
            summary = f"Found {result['count']} post(s) in {result['duration_sec']}s"
        elif action == "people":
            result = asyncio.run(
                free_search_people(
                    keywords=str(params.get("keywords") or ""),
                    max_results=int(params.get("max_results") or 5),
                )
            )
            state = load_free_lab_state()
            state["people_result"] = {**result, "ran_at": _now_iso()}
            summary = (
                f"Found {result['count']} people ({result['open_profiles']} open, "
                f"{result['masked_profiles']} masked) in {result['duration_sec']}s"
            )
        elif action == "profile":
            result = asyncio.run(
                free_enrich_profile(profile_url=str(params.get("profile_url") or ""))
            )
            state = load_free_lab_state()
            state["profile_result"] = {**result, "ran_at": _now_iso()}
            summary = f"Extracted profile '{result.get('full_name') or 'Profile'}' in {result['duration_sec']}s"
        else:
            raise ValueError(f"Unsupported Free Lab action: {action}")

        state["job"] = {
            "run_id": run_id,
            "action": action,
            "status": "completed",
            "message": summary,
            "error": "",
            "started_at": state.get("job", {}).get("started_at") or _now_iso(),
            "finished_at": _now_iso(),
        }
        save_free_lab_state(state)
        return {"status": "completed", "action": action, "summary": summary}

    except Exception as exc:
        logger.exception("Free Lab task failed (%s)", action)
        state = load_free_lab_state()
        state["job"] = {
            "run_id": run_id,
            "action": action,
            "status": "failed",
            "message": "",
            "error": str(exc),
            "started_at": state.get("job", {}).get("started_at") or _now_iso(),
            "finished_at": _now_iso(),
        }
        save_free_lab_state(state)
        return {"status": "failed", "action": action, "error": str(exc)}

