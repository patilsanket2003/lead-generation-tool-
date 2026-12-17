"""Anti-detection guardrails, identity isolation, proxy checks, and quota tracking for Stealth scraping."""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import redis

from app.models import get_active_identity_name, write_audit_log_sync
from app.services.stealth_browser import SESSIONS_COOKIE_DIR
from app.services.telegram_client import send_text_alert_sync

logger = logging.getLogger(__name__)

IST_TZ = ZoneInfo("Asia/Kolkata")
CONFIG_REDIS_KEY = "bd_agent:scraper:config"
LOCK_PREFIX = "bd_agent:scraper:lock:"
COOLDOWN_PREFIX = "bd_agent:scraper:cooldown:"
HOUR_PREFIX = "bd_agent:scraper:hour:"
DAY_PREFIX = "bd_agent:scraper:day:"
PROFILE_DAY_PREFIX = "bd_agent:scraper:profile_day:"
CANARY_PREFIX = "bd_agent:scraper:canary:"

VALID_PROVIDERS = {"apify", "stealth", "hybrid"}


def _redis_client() -> Optional[redis.Redis]:
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        return None
    try:
        return redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=2)
    except Exception:
        return None


def _parse_bool(val: Any, default: bool = False) -> bool:
    if isinstance(val, bool):
        return val
    if val is None or str(val).strip() == "":
        return default
    return str(val).strip().lower() in {"1", "true", "yes", "on"}


def _parse_csv_identities(raw: str) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for part in (raw or "").split(","):
        clean = part.strip()
        if clean and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out


def _env_default_config() -> dict[str, Any]:
    provider = os.getenv("SCRAPER_PROVIDER", "apify").strip().lower()
    if provider not in VALID_PROVIDERS:
        provider = "apify"
    return {
        "provider": provider,
        "scraper_identities": _parse_csv_identities(os.getenv("SCRAPER_IDENTITIES", "scraper-bot-1")),
        "strict_isolation": _parse_bool(os.getenv("SCRAPER_STRICT_ISOLATION"), default=False),
        "require_proxy": _parse_bool(os.getenv("REQUIRE_SCRAPER_PROXY"), default=False),
        "scraper_proxy_url": os.getenv("SCRAPER_PROXY_URL", "").strip(),
        "active_start_hour_ist": max(0, min(23, int(os.getenv("SCRAPER_ACTIVE_START_HOUR", "9") or 9))),
        "active_end_hour_ist": max(1, min(24, int(os.getenv("SCRAPER_ACTIVE_END_HOUR", "21") or 21))),
        "max_searches_per_hour": max(1, min(20, int(os.getenv("SCRAPER_MAX_SEARCHES_HOUR", "3") or 3))),
        "max_searches_per_day": max(1, min(50, int(os.getenv("SCRAPER_MAX_SEARCHES_DAY", "8") or 8))),
        "max_profiles_per_day": max(1, min(60, int(os.getenv("SCRAPER_MAX_PROFILES_DAY", "12") or 12))),
        "min_cooldown_sec": max(30, min(1800, int(os.getenv("SCRAPER_MIN_COOLDOWN_SEC", "120") or 120))),
    }


def get_scraper_config() -> dict[str, Any]:
    """Return merged scraper configuration from Redis overrides + environment defaults."""
    cfg = _env_default_config()
    client = _redis_client()
    if client:
        try:
            raw = client.get(CONFIG_REDIS_KEY)
            if raw:
                saved = json.loads(raw)
                if isinstance(saved, dict):
                    for k, v in saved.items():
                        if k == "provider" and str(v).lower() in VALID_PROVIDERS:
                            cfg["provider"] = str(v).lower()
                        elif k == "scraper_identities" and isinstance(v, list):
                            cfg["scraper_identities"] = [str(x).strip() for x in v if str(x).strip()]
                        elif k in cfg and v is not None:
                            cfg[k] = v
        except Exception as exc:
            logger.warning("Failed to read scraper config from Redis: %s", exc)
    return cfg


def save_scraper_config(updates: dict[str, Any]) -> dict[str, Any]:
    """Persist scraper safety configuration to Redis and return updated config."""
    cfg = get_scraper_config()
    if "provider" in updates and str(updates["provider"]).lower() in VALID_PROVIDERS:
        cfg["provider"] = str(updates["provider"]).lower()
    if "scraper_identities" in updates:
        raw_ids = updates["scraper_identities"]
        if isinstance(raw_ids, str):
            cfg["scraper_identities"] = _parse_csv_identities(raw_ids)
        elif isinstance(raw_ids, list):
            cfg["scraper_identities"] = [str(x).strip() for x in raw_ids if str(x).strip()]
    for bool_key in ("strict_isolation", "require_proxy"):
        if bool_key in updates and updates[bool_key] is not None:
            cfg[bool_key] = _parse_bool(updates[bool_key])
    if "scraper_proxy_url" in updates and updates["scraper_proxy_url"] is not None:
        cfg["scraper_proxy_url"] = str(updates["scraper_proxy_url"]).strip()
    int_bounds = {
        "active_start_hour_ist": (0, 23),
        "active_end_hour_ist": (1, 24),
        "max_searches_per_hour": (1, 20),
        "max_searches_per_day": (1, 50),
        "max_profiles_per_day": (1, 60),
        "min_cooldown_sec": (30, 1800),
    }
    for k, (lo, hi) in int_bounds.items():
        if k in updates and updates[k] is not None:
            cfg[k] = max(lo, min(hi, int(updates[k])))

    client = _redis_client()
    if client:
        try:
            client.set(CONFIG_REDIS_KEY, json.dumps(cfg))
        except Exception as exc:
            logger.warning("Failed to persist scraper config in Redis: %s", exc)
    return cfg


def add_scraper_identity(identity_name: str) -> dict[str, Any]:
    """Ensure a dedicated burner identity is registered in scraper_identities."""
    clean = (identity_name or "").strip()
    cfg = get_scraper_config()
    if clean and clean not in cfg["scraper_identities"]:
        cfg["scraper_identities"].append(clean)
        save_scraper_config({"scraper_identities": cfg["scraper_identities"]})
    return cfg


def get_scraper_provider() -> str:
    return str(get_scraper_config().get("provider") or "apify")


def get_scraper_proxy() -> str:
    """Return dedicated scraper proxy URL if configured, otherwise shared PROXY_URL."""
    cfg = get_scraper_config()
    return str(cfg.get("scraper_proxy_url") or os.getenv("PROXY_URL", "")).strip()


def _cookie_exists(identity_name: str) -> bool:
    return (Path(SESSIONS_COOKIE_DIR) / f"{identity_name}.cookies.json").exists()


def is_within_active_hours(cfg: Optional[dict[str, Any]] = None) -> bool:
    conf = cfg or get_scraper_config()
    start_h = int(conf.get("active_start_hour_ist", 9))
    end_h = int(conf.get("active_end_hour_ist", 21))
    now_ist = datetime.now(IST_TZ)
    hour = now_ist.hour
    if start_h <= end_h:
        return start_h <= hour < end_h
    return hour >= start_h or hour < end_h


def _get_lock_info(client: Optional[redis.Redis], identity_name: str) -> Optional[dict[str, Any]]:
    if not client:
        return None
    raw = client.get(f"{LOCK_PREFIX}{identity_name}")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        return {"reason": str(raw), "until_ts": time.time() + 3600}


def trip_scraper_lock(
    identity_name: str,
    reason: str,
    hours: float = 24.0,
    level: str = "CRITICAL",
) -> None:
    """Lock a specific scraper identity (default 24h) after checkpoint/block/DOM canary."""
    ttl = max(60, int(hours * 3600))
    until_iso = (datetime.now(timezone.utc) + timedelta(seconds=ttl)).isoformat()
    client = _redis_client()
    if client:
        try:
            client.set(
                f"{LOCK_PREFIX}{identity_name}",
                json.dumps({"reason": reason, "until_iso": until_iso, "until_ts": time.time() + ttl}),
                ex=ttl,
            )
        except Exception as exc:
            logger.warning("Failed storing scraper lock for %s: %s", identity_name, exc)

    write_audit_log_sync(
        level=level,
        service="scraper_guard",
        message=f"Scraper '{identity_name}' locked for {hours:.1f}h: {reason}",
        meta={"identity_name": identity_name, "until_iso": until_iso},
    )
    try:
        send_text_alert_sync(
            f"[{level}] Free Scraper Guard locked '{identity_name}' for {hours:.1f}h.\n"
            f"Reason: {reason}\nMain outreach account remains isolated."
        )
    except Exception:
        pass


def clear_scraper_lock(identity_name: str) -> None:
    client = _redis_client()
    if client:
        try:
            client.delete(
                f"{LOCK_PREFIX}{identity_name}",
                f"{COOLDOWN_PREFIX}{identity_name}",
                f"{CANARY_PREFIX}{identity_name}",
            )
        except Exception:
            pass


def record_canary_zero_cards(identity_name: str, query: str) -> None:
    """Trip a 2h canary lock if two consecutive searches return 0 cards on a live LinkedIn page."""
    client = _redis_client()
    if not client:
        return
    try:
        cnt = int(client.incr(f"{CANARY_PREFIX}{identity_name}"))
        client.expire(f"{CANARY_PREFIX}{identity_name}", 7200)
        if cnt >= 2:
            trip_scraper_lock(
                identity_name,
                f"DOM canary triggered: 0 cards extracted twice in a row (last query='{query}'). Selector update may be needed.",
                hours=2.0,
                level="WARNING",
            )
    except Exception:
        pass


def reset_canary_zero_cards(identity_name: str) -> None:
    client = _redis_client()
    if client:
        try:
            client.delete(f"{CANARY_PREFIX}{identity_name}")
        except Exception:
            pass


def _usage_counts(client: Optional[redis.Redis], identity_name: str) -> dict[str, int]:
    if not client:
        return {"searches_1h": 0, "searches_24h": 0, "profiles_24h": 0, "cooldown_sec": 0}
    now = time.time()
    hour_key = f"{HOUR_PREFIX}{identity_name}:{datetime.now(IST_TZ).strftime('%Y%m%d%H')}"
    day_key = f"{DAY_PREFIX}{identity_name}:{datetime.now(IST_TZ).strftime('%Y%m%d')}"
    prof_key = f"{PROFILE_DAY_PREFIX}{identity_name}:{datetime.now(IST_TZ).strftime('%Y%m%d')}"
    cd_raw = client.get(f"{COOLDOWN_PREFIX}{identity_name}")
    cooldown_sec = max(0, int(float(cd_raw) - now)) if cd_raw else 0
    return {
        "searches_1h": int(client.get(hour_key) or 0),
        "searches_24h": int(client.get(day_key) or 0),
        "profiles_24h": int(client.get(prof_key) or 0),
        "cooldown_sec": cooldown_sec,
    }


def record_scraper_usage(identity_name: str, kind: str = "search") -> None:
    """Increment hourly/daily counters and arm randomized cooldown for this scraper identity."""
    client = _redis_client()
    if not client:
        return
    cfg = get_scraper_config()
    now_ist = datetime.now(IST_TZ)
    try:
        if kind == "profile":
            prof_key = f"{PROFILE_DAY_PREFIX}{identity_name}:{now_ist.strftime('%Y%m%d')}"
            client.incr(prof_key)
            client.expire(prof_key, 86400 * 2)
        else:
            hour_key = f"{HOUR_PREFIX}{identity_name}:{now_ist.strftime('%Y%m%d%H')}"
            day_key = f"{DAY_PREFIX}{identity_name}:{now_ist.strftime('%Y%m%d')}"
            client.incr(hour_key)
            client.expire(hour_key, 7200)
            client.incr(day_key)
            client.expire(day_key, 86400 * 2)
            # Store next eligible timestamp (min_cooldown + jitter up to +45s)
            import random

            cooldown = int(cfg["min_cooldown_sec"]) + random.randint(0, 45)
            client.set(
                f"{COOLDOWN_PREFIX}{identity_name}",
                str(time.time() + cooldown),
                ex=max(60, cooldown),
            )
    except Exception as exc:
        logger.warning("Failed updating scraper quota for %s: %s", identity_name, exc)


def pick_healthy_scraper_identity(
    kind: str = "search",
    respect_schedule: bool = True,
    enforce_quota: bool = True,
    preferred_identity: str = "",
) -> tuple[str, dict[str, Any]]:
    """Select the healthiest eligible scraper identity while protecting outreach & OCI IP."""
    cfg = get_scraper_config()
    proxy_url = get_scraper_proxy()
    outreach_identity = get_active_identity_name()

    if cfg.get("require_proxy") and not proxy_url:
        raise RuntimeError(
            "REQUIRE_SCRAPER_PROXY is ON, but SCRAPER_PROXY_URL / PROXY_URL is empty. "
            "Configure a residential or Tailscale home proxy before scraping from a cloud server."
        )

    if respect_schedule and not is_within_active_hours(cfg):
        raise RuntimeError(
            f"Outside configured active IST scraping hours ({cfg['active_start_hour_ist']:02d}:00–"
            f"{cfg['active_end_hour_ist']:02d}:00 IST). Sleeping safely."
        )

    if preferred_identity.strip():
        candidates = [preferred_identity.strip()]
    else:
        burners = [x for x in cfg["scraper_identities"] if x != outreach_identity]
        connected_burners = [x for x in burners if _cookie_exists(x)]
        if connected_burners:
            candidates = connected_burners
        elif cfg.get("strict_isolation"):
            raise RuntimeError(
                "Strict Scraper Isolation is ON, and no dedicated burner account "
                f"({', '.join(burners) or 'scraper-bot-1'}) has saved cookies yet. "
                "Connect a burner scraper account under Setup first."
            )
        else:
            candidates = [outreach_identity]

    client = _redis_client()
    eligible: list[tuple[int, str, dict[str, Any]]] = []
    reasons: list[str] = []

    for ident in candidates:
        if not _cookie_exists(ident):
            reasons.append(f"{ident}: no cookies")
            continue
        lock = _get_lock_info(client, ident)
        if lock:
            reasons.append(f"{ident}: locked ({lock.get('reason', 'circuit breaker')})")
            continue
        counts = _usage_counts(client, ident)
        if enforce_quota:
            if kind == "profile":
                if counts["profiles_24h"] >= int(cfg["max_profiles_per_day"]):
                    reasons.append(f"{ident}: daily profile cap ({counts['profiles_24h']}/{cfg['max_profiles_per_day']})")
                    continue
            else:
                if counts["cooldown_sec"] > 0:
                    reasons.append(f"{ident}: cooldown ({counts['cooldown_sec']}s left)")
                    continue
                if counts["searches_1h"] >= int(cfg["max_searches_per_hour"]):
                    reasons.append(f"{ident}: hourly search cap ({counts['searches_1h']}/{cfg['max_searches_per_hour']})")
                    continue
                if counts["searches_24h"] >= int(cfg["max_searches_per_day"]):
                    reasons.append(f"{ident}: daily search cap ({counts['searches_24h']}/{cfg['max_searches_per_day']})")
                    continue

        load_score = counts["searches_24h"] * 10 + counts["profiles_24h"]
        eligible.append((load_score, ident, {
            "identity": ident,
            "is_outreach_fallback": ident == outreach_identity,
            "proxy_configured": bool(proxy_url),
            "counts": counts,
        }))

    if not eligible:
        raise RuntimeError("No healthy scraper session available: " + ("; ".join(reasons) or "not configured"))

    eligible.sort(key=lambda item: item[0])
    _, chosen, meta = eligible[0]
    return chosen, meta


def get_scraper_health_snapshot() -> dict[str, Any]:
    """Return full Scraper Guard config and per-identity quota/health status for UI display."""
    cfg = get_scraper_config()
    outreach_identity = get_active_identity_name()
    proxy_url = get_scraper_proxy()
    client = _redis_client()

    all_ids: list[str] = []
    for ident in [*cfg["scraper_identities"], outreach_identity]:
        if ident and ident not in all_ids:
            all_ids.append(ident)

    identities_status: list[dict[str, Any]] = []
    for ident in all_ids:
        lock = _get_lock_info(client, ident)
        counts = _usage_counts(client, ident)
        identities_status.append({
            "identity": ident,
            "role": "outreach" if ident == outreach_identity else "burner_scraper",
            "cookies_present": _cookie_exists(ident),
            "locked": bool(lock),
            "lock_reason": lock.get("reason", "") if lock else "",
            "lock_until": lock.get("until_iso", "") if lock else "",
            **counts,
        })

    has_connected_burner = any(
        item["role"] == "burner_scraper" and item["cookies_present"]
        for item in identities_status
    )

    return {
        "config": {
            **cfg,
            "scraper_proxy_configured": bool(proxy_url),
            "scraper_proxy_masked": (proxy_url.split("@")[-1] if "@" in proxy_url else proxy_url) if proxy_url else "",
        },
        "outreach_identity": outreach_identity,
        "has_connected_burner": has_connected_burner,
        "within_active_hours_ist": is_within_active_hours(cfg),
        "ist_time": datetime.now(IST_TZ).strftime("%Y-%m-%d %H:%M IST"),
        "oci_ready": has_connected_burner and bool(proxy_url) and bool(cfg["strict_isolation"]),
        "identities": identities_status,
    }

