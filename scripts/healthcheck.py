"""Standalone healthcheck script for PostgreSQL, Redis, and required env vars."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import redis
from dotenv import load_dotenv
from sqlalchemy import text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.models import get_sync_engine  # noqa: E402

load_dotenv()


def check_database() -> bool:
    engine = get_sync_engine()
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return True


def check_redis() -> bool:
    redis_url = os.getenv("REDIS_URL", "").strip()
    if not redis_url:
        raise RuntimeError("MISSING_CREDENTIAL_REDIS_URL")
    client = redis.Redis.from_url(redis_url, socket_connect_timeout=3)
    return bool(client.ping())


def main() -> int:
    ok = True
    try:
        check_database()
        print("database: ok")
    except Exception as exc:
        print(f"database: failed ({exc})", file=sys.stderr)
        ok = False

    try:
        check_redis()
        print("redis: ok")
    except Exception as exc:
        print(f"redis: failed ({exc})", file=sys.stderr)
        ok = False

    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())

