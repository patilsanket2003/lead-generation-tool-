"""Database helpers, URL normalization, and audit logging utilities."""

from __future__ import annotations

import json
import logging
import os
from contextlib import asynccontextmanager, contextmanager
from typing import Any, AsyncIterator, Iterator, Optional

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


def get_sync_database_url() -> str:
    """Normalize DATABASE_URL for synchronous SQLAlchemy/psycopg2 usage."""
    url = _raw_database_url()
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if "+asyncpg" in url:
        url = url.replace("+asyncpg", "+psycopg2", 1)
    elif url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return url


def get_async_database_url() -> str:
    """Normalize DATABASE_URL for asynchronous SQLAlchemy/asyncpg usage."""
    url = _raw_database_url()
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if "+psycopg2" in url:
        url = url.replace("+psycopg2", "+asyncpg", 1)
    elif url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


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
        _async_engine = create_async_engine(get_async_database_url(), pool_pre_ping=True)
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

