"""Database helpers, URL normalization, and audit logging utilities."""

from __future__ import annotations

import json
import logging
import os
from contextlib import asynccontextmanager, contextmanager
from typing import Any, AsyncIterator, Iterator, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from dotenv import load_dotenv
import redis
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker

load_dotenv()

logger = logging.getLogger(__name__)

_sync_engine: Optional[Engine] = None
_async_engine: Optional[AsyncEngine] = None


def _raw_database_url() -> str:
    url = os.getenv("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError("MISSING_CREDENTIAL_DATABASE_URL")
    return url


def _needs_ssl(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    params = dict(parse_qsl(parsed.query, keep_blank_values=True))
    if params.get("sslmode") in {"require", "verify-ca", "verify-full"}:
        return True
    return host.endswith(".supabase.co") or host.endswith(".supabase.com")


def get_sync_database_url() -> str:
    """Normalize DATABASE_URL for synchronous SQLAlchemy/psycopg2 usage."""
    url = _raw_database_url()
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if "+asyncpg" in url:
        url = url.replace("+asyncpg", "+psycopg2", 1)
    elif url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg2://", 1)
    parsed = urlparse(url)
    params = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k.lower() != "pgbouncer"]
    if _needs_ssl(url) and not any(k.lower() == "sslmode" for k, _ in params):
        params.append(("sslmode", "require"))
    return urlunparse(parsed._replace(query=urlencode(params)))


def get_async_database_url() -> str:
    """Normalize DATABASE_URL for asynchronous SQLAlchemy/asyncpg usage."""
    url = _raw_database_url()
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if "+psycopg2" in url:
        url = url.replace("+psycopg2", "+asyncpg", 1)
    elif url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    parsed = urlparse(url)
    params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() not in {"sslmode", "pgbouncer"}
    ]
    return urlunparse(parsed._replace(query=urlencode(params)))


def get_sync_engine() -> Engine:
    """Return a cached synchronous SQLAlchemy engine."""
    global _sync_engine
    if _sync_engine is None:
        _sync_engine = create_engine(get_sync_database_url(), pool_pre_ping=True)
    return _sync_engine


def get_async_engine() -> AsyncEngine:
    """Return a cached asynchronous SQLAlchemy engine."""
    global _async_engine
    if _async_engine is None:
        raw_url = _raw_database_url()
        parsed = urlparse(raw_url)
        connect_args: dict[str, Any] = {}
        if _needs_ssl(raw_url):
            connect_args["ssl"] = "require"
        if parsed.port == 6543 or (parsed.hostname or "").lower().endswith(".pooler.supabase.com"):
            connect_args["statement_cache_size"] = 0
        _async_engine = create_async_engine(
            get_async_database_url(),
            pool_pre_ping=True,
            connect_args=connect_args,
        )
    return _async_engine


@contextmanager
def get_sync_session() -> Iterator[Session]:
    """Yield a transactional synchronous SQLAlchemy session."""
    SessionLocal = sessionmaker(bind=get_sync_engine(), expire_on_commit=False)
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


@asynccontextmanager
async def get_async_session() -> AsyncIterator[AsyncSession]:
    """Yield a transactional asynchronous SQLAlchemy session."""
    AsyncSessionLocal = async_sessionmaker(bind=get_async_engine(), expire_on_commit=False)
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


def write_audit_log_sync(
    level: str,
    service: str,
    message: str,
    meta: Optional[dict[str, Any]] = None,
) -> None:
    """Insert an audit_log row synchronously without raising on DB failure."""
    try:
        with get_sync_session() as session:
            session.execute(
                text(
                    "INSERT INTO audit_log (level, service, message, meta) "
                    "VALUES (:level, :service, :message, CAST(:meta AS jsonb))"
                ),
                {
                    "level": level.upper(),
                    "service": service,
                    "message": message,
                    "meta": json.dumps(meta or {}),
                },
            )
    except Exception as exc:
        logger.warning("Failed to write audit_log (%s/%s): %s", level, service, exc)


async def write_audit_log_async(
    level: str,
    service: str,
    message: str,
    meta: Optional[dict[str, Any]] = None,
) -> None:
    """Insert an audit_log row asynchronously without raising on DB failure."""
    try:
        async with get_async_session() as session:
            await session.execute(
                text(
                    "INSERT INTO audit_log (level, service, message, meta) "
                    "VALUES (:level, :service, :message, CAST(:meta AS jsonb))"
                ),
                {
                    "level": level.upper(),
                    "service": service,
                    "message": message,
                    "meta": json.dumps(meta or {}),
                },
            )
    except Exception as exc:
        logger.warning("Failed to write async audit_log (%s/%s): %s", level, service, exc)


def is_feature_enabled(flag_name: str, default: bool = False) -> bool:
    """Check runtime feature toggle in Redis first, falling back to environment variable."""
    env_val = os.getenv(flag_name)
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            val = client.get(f"bd_agent:flag:{flag_name}")
            if val is not None:
                return str(val).strip().lower() in {"1", "true", "yes", "on"}
        except Exception:
            pass
    if env_val is not None:
        return str(env_val).strip().lower() in {"1", "true", "yes", "on"}
    return default


def set_feature_flag(flag_name: str, enabled: bool) -> None:
    """Persist runtime feature toggle in Redis and os.environ."""
    val_str = "true" if enabled else "false"
    os.environ[flag_name] = val_str
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            client.set(f"bd_agent:flag:{flag_name}", val_str)
        except Exception as exc:
            logger.warning("Failed to persist flag %s in Redis: %s", flag_name, exc)


def get_active_identity_name() -> str:
    """Return active LinkedIn identity name from Redis, falling back to env or bd-bot-1."""
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            val = (client.get("bd_agent:linkedin:active_identity") or "").strip()
            if val:
                return val
        except Exception:
            pass
    return os.getenv("STEALTH_IDENTITY_NAME", "bd-bot-1").strip() or "bd-bot-1"


def set_active_identity_name(identity_name: str) -> str:
    """Persist active LinkedIn identity name across API and Celery workers via Redis."""
    clean = (identity_name or "").strip() or "bd-bot-1"
    os.environ["STEALTH_IDENTITY_NAME"] = clean
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            client.set("bd_agent:linkedin:active_identity", clean)
        except Exception as exc:
            logger.warning("Failed to persist active identity in Redis: %s", exc)
    return clean


def get_connected_linkedin_profile(identity_name: Optional[str] = None) -> dict[str, str]:
    """Return cached LinkedIn profile info (name, headline, profile_url) for an identity."""
    ident = (identity_name or get_active_identity_name()).strip() or "bd-bot-1"
    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        try:
            client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
            raw = client.get(f"bd_agent:linkedin:profile:{ident}")
            if raw:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    return {str(k): str(v or "") for k, v in parsed.items()}
        except Exception:
            pass
    return {}


def set_connected_linkedin_profile(
    identity_name: str,
    name: str = "",
    headline: str = "",
    profile_url: str = "",
) -> None:
    """Store verified LinkedIn profile info in Redis for display in Setup and WhatsApp /status."""
    ident = (identity_name or "bd-bot-1").strip() or "bd-bot-1"
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        return
    try:
        client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
        payload = {
            "name": name.strip(),
            "headline": headline.strip(),
            "profile_url": profile_url.strip(),
        }
        client.set(f"bd_agent:linkedin:profile:{ident}", json.dumps(payload), ex=86400 * 30)
    except Exception as exc:
        logger.warning("Failed to store LinkedIn profile summary in Redis: %s", exc)


def clear_connected_linkedin_profile(identity_name: Optional[str] = None) -> None:
    """Delete cached LinkedIn profile summary when switching or disconnecting accounts."""
    ident = (identity_name or get_active_identity_name()).strip() or "bd-bot-1"
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        return
    try:
        client = redis.Redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
        client.delete(f"bd_agent:linkedin:profile:{ident}")
    except Exception:
        pass


def ensure_post_studio_schema() -> None:
    """Idempotently ensure core BD tables, Post Studio, and Lead Intelligence columns exist."""
    try:
        from pathlib import Path

        init_sql_path = Path(__file__).resolve().parent.parent.parent / "db" / "migrations" / "001_init.sql"
        with get_sync_session() as session:
            if init_sql_path.exists():
                raw_sql = init_sql_path.read_text(encoding="utf-8")
                for stmt in [s.strip() for s in raw_sql.split(";") if s.strip()]:
                    session.execute(text(stmt))
            session.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS post_drafts (
                        id SERIAL PRIMARY KEY,
                        source_channel TEXT NOT NULL DEFAULT 'web',
                        user_prompt TEXT NOT NULL,
                        pillar TEXT NOT NULL DEFAULT 'job_opening',
                        goal TEXT NOT NULL DEFAULT 'comments',
                        chosen_formula TEXT,
                        hooks_json JSONB NOT NULL DEFAULT '[]'::jsonb,
                        chosen_hook TEXT,
                        ai_draft TEXT,
                        draft_text TEXT,
                        approved_text TEXT,
                        judge_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        status TEXT NOT NULL DEFAULT 'planned',
                        approved_at TIMESTAMPTZ,
                        published_at TIMESTAMPTZ,
                        published_url TEXT,
                        error TEXT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """
                )
            )
            session.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS image_generation_jobs (
                        id SERIAL PRIMARY KEY,
                        draft_id INTEGER REFERENCES post_drafts(id) ON DELETE CASCADE,
                        job_type TEXT NOT NULL DEFAULT 'job_poster_bg',
                        prompt_version TEXT NOT NULL DEFAULT 'v1',
                        provider_name TEXT NOT NULL DEFAULT 'chatgpt_browser',
                        provider_request_id TEXT,
                        idempotency_key TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'DRAFT',
                        input_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
                        raw_image_path TEXT,
                        composed_image_path TEXT,
                        qa_report_json JSONB NOT NULL DEFAULT '{}'::jsonb,
                        error TEXT,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        UNIQUE (job_type, prompt_version, idempotency_key)
                    )
                    """
                )
            )
            session.execute(
                text("CREATE INDEX IF NOT EXISTS idx_image_jobs_status ON image_generation_jobs (status)")
            )
            session.execute(
                text("CREATE INDEX IF NOT EXISTS idx_image_jobs_draft_id ON image_generation_jobs (draft_id)")
            )
            session.execute(
                text(
                    """
                    ALTER TABLE post_drafts
                        ADD COLUMN IF NOT EXISTS with_image BOOLEAN NOT NULL DEFAULT FALSE,
                        ADD COLUMN IF NOT EXISTS image_job_id INTEGER REFERENCES image_generation_jobs(id) ON DELETE SET NULL,
                        ADD COLUMN IF NOT EXISTS image_path TEXT,
                        ADD COLUMN IF NOT EXISTS image_status TEXT NOT NULL DEFAULT 'none',
                        ADD COLUMN IF NOT EXISTS poster_spec_json JSONB NOT NULL DEFAULT '{}'::jsonb
                    """
                )
            )
            session.execute(
                text(
                    "ALTER TABLE account_health "
                    "ADD COLUMN IF NOT EXISTS posts_sent INTEGER NOT NULL DEFAULT 0"
                )
            )
            session.execute(
                text(
                    """
                    ALTER TABLE posts
                        ADD COLUMN IF NOT EXISTS canonical_post_url TEXT,
                        ADD COLUMN IF NOT EXISTS content_hash TEXT,
                        ADD COLUMN IF NOT EXISTS post_published_at TIMESTAMPTZ,
                        ADD COLUMN IF NOT EXISTS is_duplicate BOOLEAN NOT NULL DEFAULT FALSE,
                        ADD COLUMN IF NOT EXISTS duplicate_of_post_id INTEGER REFERENCES posts(id) ON DELETE SET NULL,
                        ADD COLUMN IF NOT EXISTS follow_up_status TEXT NOT NULL DEFAULT 'new',
                        ADD COLUMN IF NOT EXISTS follow_up_notes TEXT,
                        ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    """
                )
            )
            session.execute(
                text(
                    """
                    ALTER TABLE analyses
                        ADD COLUMN IF NOT EXISTS priority TEXT,
                        ADD COLUMN IF NOT EXISTS service_category TEXT,
                        ADD COLUMN IF NOT EXISTS required_service TEXT,
                        ADD COLUMN IF NOT EXISTS location TEXT,
                        ADD COLUMN IF NOT EXISTS urgency TEXT,
                        ADD COLUMN IF NOT EXISTS hiring_volume TEXT,
                        ADD COLUMN IF NOT EXISTS buyer_intent TEXT,
                        ADD COLUMN IF NOT EXISTS evidence_quote TEXT,
                        ADD COLUMN IF NOT EXISTS contact_info TEXT,
                        ADD COLUMN IF NOT EXISTS score_breakdown JSONB NOT NULL DEFAULT '{}'::jsonb,
                        ADD COLUMN IF NOT EXISTS matched_keywords TEXT[] NOT NULL DEFAULT '{}'
                    """
                )
            )
            session.execute(
                text("CREATE INDEX IF NOT EXISTS idx_posts_content_hash ON posts (content_hash)")
            )
            session.execute(
                text("CREATE INDEX IF NOT EXISTS idx_posts_canonical_url ON posts (canonical_post_url)")
            )
            session.execute(
                text("CREATE INDEX IF NOT EXISTS idx_posts_is_duplicate ON posts (is_duplicate)")
            )
            session.execute(
                text("CREATE INDEX IF NOT EXISTS idx_analyses_priority ON analyses (priority)")
            )
            migration_005 = Path(__file__).resolve().parent.parent.parent / "db" / "migrations" / "005_jd_mail_and_rbac.sql"
            if migration_005.exists():
                raw_005 = migration_005.read_text(encoding="utf-8")
                for stmt in [s.strip() for s in raw_005.split(";") if s.strip()]:
                    session.execute(text(stmt))
    except Exception as exc:
        logger.warning("ensure_post_studio_schema skipped/failed: %s", exc)

