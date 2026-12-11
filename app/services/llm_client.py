"""OpenAI-compatible LLM client and runtime prompt loader."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Optional

import httpx
from dotenv import load_dotenv

from app.models import write_audit_log_async

load_dotenv()

logger = logging.getLogger(__name__)

PROMPTS_DIR = Path(__file__).resolve().parent.parent.parent / "config" / "prompts"


class MissingCredentialError(RuntimeError):
    """Raised when OPENAI_API_KEY is missing."""


def load_prompt(template_name: str, **variables: Any) -> str:
    """Load a prompt template from config/prompts/ at runtime and substitute {{var}} placeholders."""
    prompt_path = PROMPTS_DIR / template_name
    if not prompt_path.exists():
        raise FileNotFoundError(f"Prompt template not found: {prompt_path}")

    content = prompt_path.read_text(encoding="utf-8")
    for key, value in variables.items():
        placeholder = "{{" + str(key) + "}}"
        content = content.replace(placeholder, "" if value is None else str(value))
    return content


DEFAULT_OPENROUTER_FALLBACKS = [
    "meta/muse-ember-1.1:free",
    "nvidia/nemotron-3.5-super-vl:free",
    "nvidia/nemotron-3.5-lightning:free",
    "liquid/lfm-3-1.7b:free",
    "openrouter/free",
]


async def call_llm(
    prompt: str,
    *,
    temperature: float = 0.2,
    response_format: Optional[dict[str, Any]] = None,
    model: Optional[str] = None,
    max_tokens: int = 1200,
) -> str:
    """Call an OpenAI-compatible chat completions endpoint and return the assistant text."""
    load_dotenv(override=True)
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not api_key:
        await write_audit_log_async(
            level="ERROR",
            service="llm_client",
            message="MISSING_CREDENTIAL_OPENAI_API_KEY",
            meta={},
        )
        raise MissingCredentialError("MISSING_CREDENTIAL_OPENAI_API_KEY")

    base_url = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1").strip().rstrip("/")
    resolved_model = (model or os.getenv("LLM_MODEL", "gpt-4o-mini")).strip()

    models_to_try = [resolved_model]
    if "openrouter.ai" in base_url and model is None:
        for fb in DEFAULT_OPENROUTER_FALLBACKS:
            if fb not in models_to_try:
                models_to_try.append(fb)

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    if "openrouter.ai" in base_url:
        headers["HTTP-Referer"] = "http://localhost:8000"
        headers["X-Title"] = "BD Agent"

    last_exc: Optional[Exception] = None
    async with httpx.AsyncClient(timeout=60.0) as client:
        for candidate_model in models_to_try:
            payload: dict[str, Any] = {
                "model": candidate_model,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": temperature,
                "max_tokens": max(max_tokens, 800),
            }
            if "openrouter.ai" in base_url:
                payload["reasoning"] = {"enabled": False}
            if response_format is not None:
                payload["response_format"] = response_format

            response = await client.post(
                f"{base_url}/chat/completions",
                headers=headers,
                json=payload,
            )
            if response.status_code in {429, 502, 503}:
                logger.warning(
                    "LLM model '%s' returned HTTP %s; trying next fallback if available.",
                    candidate_model,
                    response.status_code,
                )
                last_exc = httpx.HTTPStatusError(
                    f"HTTP {response.status_code} for {candidate_model}: {response.text[:200]}",
                    request=response.request,
                    response=response,
                )
                continue
            response.raise_for_status()
            data = response.json()
            choices = data.get("choices") or []
            content = choices[0].get("message", {}).get("content") if choices else None
            if isinstance(content, str) and content.strip():
                return content.strip()
            logger.warning(
                "LLM model '%s' returned empty/null content; trying next fallback.",
                candidate_model,
            )
            last_exc = ValueError(f"Empty content from model {candidate_model}")
            continue

    assert last_exc is not None
    raise last_exc

