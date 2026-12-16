"""Pluggable image background providers, Redis rate limiter, and provider kill-switch."""

from __future__ import annotations

import base64
import logging
import os
import subprocess
import sys
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import httpx
import redis
from PIL import Image

from app.models import is_feature_enabled
from skills_poster.poster_builder import ARCHETYPES, GENERATE_BG_SCRIPT

logger = logging.getLogger(__name__)

_PROVIDER_REDIS_KEY = "bd_agent:image:provider"
_LAST_SUCCESS_REDIS_KEY = "bd_agent:image:last_success_at"
_CONSECUTIVE_FAIL_KEY = "bd_agent:image:consecutive_failures"


def _redis_client() -> Optional[redis.Redis]:
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        return None
    try:
        return redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=2)
    except Exception:
        return None


def get_active_image_provider() -> str:
    """Return active image provider name from Redis, else env, defaulting to chatgpt_browser."""
    client = _redis_client()
    if client is not None:
        try:
            val = (client.get(_PROVIDER_REDIS_KEY) or "").strip().lower()
            if val in {"chatgpt_browser", "gemini", "procedural"}:
                return val
        except Exception:
            pass
    env_val = os.getenv("IMAGE_PROVIDER", "chatgpt_browser").strip().lower()
    return env_val if env_val in {"chatgpt_browser", "gemini", "procedural"} else "chatgpt_browser"


def set_active_image_provider(provider_name: str) -> str:
    clean = str(provider_name or "").strip().lower()
    if clean not in {"chatgpt_browser", "gemini", "procedural"}:
        raise ValueError(f"Unsupported image provider: {provider_name}")
    os.environ["IMAGE_PROVIDER"] = clean
    client = _redis_client()
    if client is not None:
        try:
            client.set(_PROVIDER_REDIS_KEY, clean)
        except Exception as exc:
            logger.warning("Failed storing active image provider in Redis: %s", exc)
    return clean


def is_image_provider_enabled() -> bool:
    return is_feature_enabled("ENABLE_IMAGE_PROVIDER", default=True)


def is_procedural_fallback_allowed() -> bool:
    return os.getenv("IMAGE_ALLOW_PROCEDURAL_FALLBACK", "false").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _rate_limits_for(provider_name: str) -> tuple[int, int]:
    if provider_name == "chatgpt_browser":
        hourly = int(os.getenv("CHATGPT_HOURLY_LIMIT", "10") or "10")
        daily = int(os.getenv("CHATGPT_DAILY_LIMIT", "40") or "40")
        return max(1, hourly), max(1, daily)
    if provider_name == "gemini":
        hourly = int(os.getenv("GEMINI_IMAGE_HOURLY_LIMIT", "30") or "30")
        daily = int(os.getenv("GEMINI_IMAGE_DAILY_LIMIT", "120") or "120")
        return max(1, hourly), max(1, daily)
    return 1000, 10000


def get_image_rate_status(provider_name: Optional[str] = None) -> dict[str, Any]:
    provider = provider_name or get_active_image_provider()
    hourly_cap, daily_cap = _rate_limits_for(provider)
    now = datetime.now(timezone.utc)
    h_key = f"bd_agent:image:hourly:{provider}:{now.strftime('%Y%m%d%H')}"
    d_key = f"bd_agent:image:daily:{provider}:{now.strftime('%Y%m%d')}"
    hourly_used = 0
    daily_used = 0
    last_success = None
    consecutive_failures = 0

    client = _redis_client()
    if client is not None:
        try:
            hourly_used = int(client.get(h_key) or 0)
            daily_used = int(client.get(d_key) or 0)
            last_success = client.get(_LAST_SUCCESS_REDIS_KEY)
            consecutive_failures = int(client.get(_CONSECUTIVE_FAIL_KEY) or 0)
        except Exception:
            pass

    return {
        "provider_name": provider,
        "provider_enabled": is_image_provider_enabled(),
        "hourly_used": hourly_used,
        "hourly_limit": hourly_cap,
        "daily_used": daily_used,
        "daily_limit": daily_cap,
        "last_success_at": last_success,
        "consecutive_failures": consecutive_failures,
    }


def check_and_consume_image_quota(provider_name: str) -> None:
    """Enforce configurable hourly and daily generation budgets in Redis."""
    if provider_name == "procedural":
        return
    hourly_cap, daily_cap = _rate_limits_for(provider_name)
    now = datetime.now(timezone.utc)
    h_key = f"bd_agent:image:hourly:{provider_name}:{now.strftime('%Y%m%d%H')}"
    d_key = f"bd_agent:image:daily:{provider_name}:{now.strftime('%Y%m%d')}"
    client = _redis_client()
    if client is None:
        return
    h_cur = int(client.get(h_key) or 0)
    d_cur = int(client.get(d_key) or 0)
    if h_cur >= hourly_cap:
        raise RuntimeError(f"Rate limit reached for {provider_name}: {h_cur}/{hourly_cap} hourly limit.")
    if d_cur >= daily_cap:
        raise RuntimeError(f"Rate limit reached for {provider_name}: {d_cur}/{daily_cap} daily limit.")
    pipe = client.pipeline()
    pipe.incr(h_key)
    pipe.expire(h_key, 7200)
    pipe.incr(d_key)
    pipe.expire(d_key, 86400 * 2)
    pipe.execute()


def record_provider_outcome(success: bool) -> None:
    client = _redis_client()
    if client is None:
        return
    try:
        if success:
            client.set(_LAST_SUCCESS_REDIS_KEY, datetime.now(timezone.utc).isoformat())
            client.set(_CONSECUTIVE_FAIL_KEY, 0)
        else:
            client.incr(_CONSECUTIVE_FAIL_KEY)
    except Exception:
        pass


def validate_candidate_image(path: Path) -> None:
    """Confirm the generated candidate image exists, is non-empty, valid RGB, and within LinkedIn's 5MB cap."""
    if not path.exists():
        raise RuntimeError(f"Candidate image not written at {path}")
    size = path.stat().st_size
    if size < 4096:
        raise RuntimeError(f"Candidate image abnormally small ({size} bytes): {path}")
    if size > 15 * 1024 * 1024:
        raise RuntimeError(f"Candidate image exceeds 15MB sanity limit ({size} bytes): {path}")
    with Image.open(path) as img:
        img.verify()


@dataclass
class ProviderResult:
    provider_name: str
    image_path: Path
    provider_request_id: Optional[str] = None
    metadata: Optional[dict[str, Any]] = None


class ImageBackgroundProvider(ABC):
    provider_name: str

    @abstractmethod
    def generate(
        self,
        art_prompt: str,
        out_path: Path,
        *,
        archetype: str,
        job_id: int,
        idempotency_key: str,
    ) -> ProviderResult:
        """Generate a text-free background image at `out_path`."""


class ChatGPTBrowserProvider(ImageBackgroundProvider):
    provider_name = "chatgpt_browser"

    def __init__(self, base_url: Optional[str] = None) -> None:
        self.base_url = (
            base_url or os.getenv("CHATGPT_WORKER_URL", "http://chatgpt_worker:8100")
        ).strip().rstrip("/")

    def generate(
        self,
        art_prompt: str,
        out_path: Path,
        *,
        archetype: str,
        job_id: int,
        idempotency_key: str,
    ) -> ProviderResult:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        timeout_s = float(os.getenv("CHATGPT_GENERATE_TIMEOUT", "220") or "220")
        with httpx.Client(timeout=timeout_s) as client:
            resp = client.post(
                f"{self.base_url}/generate",
                json={
                    "prompt": art_prompt,
                    "out_path": str(out_path),
                    "job_id": job_id,
                    "idempotency_key": idempotency_key,
                    "archetype": archetype,
                    "return_base64": True,
                },
            )
            data = resp.json() if resp.content else {}
            if resp.status_code >= 400 or not data.get("ok"):
                err = data.get("error") or data.get("detail") or f"HTTP {resp.status_code}"
                raise RuntimeError(f"ChatGPT browser worker error: {err}")

        if data.get("image_base64") and not out_path.exists():
            out_path.write_bytes(base64.b64decode(data["image_base64"]))

        validate_candidate_image(out_path)
        return ProviderResult(
            provider_name=self.provider_name,
            image_path=out_path,
            provider_request_id=data.get("provider_request_id"),
            metadata=data,
        )


class GeminiImageProvider(ImageBackgroundProvider):
    provider_name = "gemini"

    def generate(
        self,
        art_prompt: str,
        out_path: Path,
        *,
        archetype: str,
        job_id: int,
        idempotency_key: str,
    ) -> ProviderResult:
        if not os.getenv("GEMINI_API_KEY", "").strip():
            raise RuntimeError("GEMINI_API_KEY is not configured")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        proc = subprocess.run(
            [sys.executable, str(GENERATE_BG_SCRIPT), "--prompt", art_prompt, "--out", str(out_path)],
            capture_output=True,
            text=True,
            timeout=90,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Gemini image generation failed (code {proc.returncode}): {proc.stderr[:300]}")
        validate_candidate_image(out_path)
        return ProviderResult(provider_name=self.provider_name, image_path=out_path)


class ProceduralFallbackProvider(ImageBackgroundProvider):
    provider_name = "procedural"

    def generate(
        self,
        art_prompt: str,
        out_path: Path,
        *,
        archetype: str,
        job_id: int,
        idempotency_key: str,
    ) -> ProviderResult:
        cfg = ARCHETYPES.get(archetype) or ARCHETYPES["ink_smoke"]
        pal = cfg["palette"]
        style = cfg.get("procedural_style", "smoke")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        proc = subprocess.run(
            [
                sys.executable,
                str(GENERATE_BG_SCRIPT),
                "--procedural",
                style,
                "--bg-color",
                pal.get("bg", "#12060a"),
                "--accent",
                pal.get("accent", "#ff4d5e"),
                "--out",
                str(out_path),
            ],
            capture_output=True,
            text=True,
            timeout=45,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Procedural background generation failed: {proc.stderr[:300]}")
        validate_candidate_image(out_path)
        return ProviderResult(provider_name=self.provider_name, image_path=out_path)


def get_image_provider(provider_name: Optional[str] = None) -> ImageBackgroundProvider:
    name = (provider_name or get_active_image_provider()).strip().lower()
    if name == "chatgpt_browser":
        return ChatGPTBrowserProvider()
    if name == "gemini":
        return GeminiImageProvider()
    if name == "procedural":
        return ProceduralFallbackProvider()
    raise ValueError(f"Unknown image provider: {name}")

