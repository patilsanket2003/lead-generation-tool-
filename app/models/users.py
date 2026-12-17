"""RBAC user store and password hashing for Admin and Team Lead accounts."""

from __future__ import annotations

import base64
import hashlib
import hmac
import logging
import os
import secrets
from typing import Any, Optional

from sqlalchemy import text

from app.models import get_async_session, get_sync_session

logger = logging.getLogger(__name__)


def hash_password(password: str, salt: Optional[bytes] = None) -> str:
    """Hash a password using salted scrypt (stdlib)."""
    raw_salt = salt or secrets.token_bytes(16)
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=raw_salt,
        n=16384,
        r=8,
        p=1,
        dklen=32,
    )
    return (
        "scrypt$"
        + base64.b64encode(raw_salt).decode("ascii")
        + "$"
        + base64.b64encode(digest).decode("ascii")
    )


def verify_password(password: str, encoded_hash: str) -> bool:
    """Verify a password against a stored scrypt hash in constant time."""
    try:
        scheme, salt_b64, digest_b64 = encoded_hash.split("$", 2)
        if scheme != "scrypt":
            return False
        raw_salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(digest_b64)
        actual = hashlib.scrypt(
            password.encode("utf-8"),
            salt=raw_salt,
            n=16384,
            r=8,
            p=1,
            dklen=len(expected),
        )
        return hmac.compare_digest(actual, expected)
    except Exception:
        return False


def _serialize_user(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    out.pop("password_hash", None)
    for k in ("last_login_at", "created_at", "updated_at"):
        if out.get(k) is not None and hasattr(out[k], "isoformat"):
            out[k] = out[k].isoformat()
    return out


def seed_default_admin_sync() -> None:
    """Ensure the primary admin account exists and stays synchronized with DASHBOARD_USERNAME/PASSWORD."""
    admin_email = (os.getenv("DASHBOARD_USERNAME", "sanketmacs28@gmail.com") or "sanketmacs28@gmail.com").strip().lower()
    admin_pw = (os.getenv("DASHBOARD_PASSWORD", "") or "").strip()
    if not admin_email:
        return
    central_identity = (os.getenv("STEALTH_IDENTITY_NAME", "bd-bot-1") or "bd-bot-1").strip() or "bd-bot-1"
    pw_hash = hash_password(admin_pw) if admin_pw else "!open-dev-mode!"

    try:
        with get_sync_session() as session:
            existing = session.execute(
                text("SELECT id, email, password_hash FROM users WHERE LOWER(email) = :email"),
                {"email": admin_email},
            ).mappings().first()
            if existing is None:
                session.execute(
                    text(
                        "INSERT INTO users (email, full_name, password_hash, role, linkedin_identity_name, is_active) "
                        "VALUES (:email, :full_name, :pw_hash, 'admin', :ident, TRUE)"
                    ),
                    {
                        "email": admin_email,
                        "full_name": "Primary Admin",
                        "pw_hash": pw_hash,
                        "ident": central_identity,
                    },
                )
            elif admin_pw and not verify_password(admin_pw, str(existing.get("password_hash") or "")):
                session.execute(
                    text(
                        "UPDATE users SET password_hash = :pw_hash, role = 'admin', "
                        "linkedin_identity_name = :ident, is_active = TRUE, updated_at = NOW() "
                        "WHERE id = :id"
                    ),
                    {"id": int(existing["id"]), "pw_hash": pw_hash, "ident": central_identity},
                )
    except Exception as exc:
        logger.warning("seed_default_admin_sync skipped/failed: %s", exc)


async def authenticate_user(email: str, password: str) -> Optional[dict[str, Any]]:
    """Authenticate an active Admin or Team Lead account and record login timestamp."""
    clean_email = (email or "").strip().lower()
    if not clean_email or not password:
        return None
    async with get_async_session() as session:
        row = (
            await session.execute(
                text("SELECT * FROM users WHERE LOWER(email) = :email"),
                {"email": clean_email},
            )
        ).mappings().first()
        if not row or not bool(row.get("is_active", True)):
            return None
        if not verify_password(password, str(row.get("password_hash") or "")):
            return None
        await session.execute(
            text("UPDATE users SET last_login_at = NOW(), updated_at = NOW() WHERE id = :id"),
            {"id": int(row["id"])},
        )
        return _serialize_user(dict(row))


async def get_user_by_id(user_id: int) -> Optional[dict[str, Any]]:
    async with get_async_session() as session:
        row = (
            await session.execute(
                text("SELECT * FROM users WHERE id = :id AND is_active = TRUE"),
                {"id": user_id},
            )
        ).mappings().first()
        return _serialize_user(dict(row)) if row else None


async def get_user_by_email(email: str) -> Optional[dict[str, Any]]:
    clean = (email or "").strip().lower()
    if not clean:
        return None
    async with get_async_session() as session:
        row = (
            await session.execute(
                text("SELECT * FROM users WHERE LOWER(email) = :email"),
                {"email": clean},
            )
        ).mappings().first()
        return _serialize_user(dict(row)) if row else None


async def list_users() -> list[dict[str, Any]]:
    async with get_async_session() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT id, email, full_name, role, linkedin_identity_name, "
                    "is_active, last_login_at, created_at, updated_at "
                    "FROM users ORDER BY role ASC, id ASC"
                )
            )
        ).mappings().all()
        return [_serialize_user(dict(r)) for r in rows]


async def create_user(
    email: str,
    full_name: str,
    password: str,
    role: str = "tl",
) -> dict[str, Any]:
    """Create a Team Lead or Admin user with its own isolated LinkedIn identity key."""
    clean_email = email.strip().lower()
    clean_role = "admin" if role == "admin" else "tl"
    pw_hash = hash_password(password)
    central_identity = (os.getenv("STEALTH_IDENTITY_NAME", "bd-bot-1") or "bd-bot-1").strip() or "bd-bot-1"

    async with get_async_session() as session:
        existing = (
            await session.execute(
                text("SELECT id FROM users WHERE LOWER(email) = :email"),
                {"email": clean_email},
            )
        ).first()
        if existing:
            raise ValueError(f"User with email '{clean_email}' already exists.")

        res = (
            await session.execute(
                text(
                    "INSERT INTO users (email, full_name, password_hash, role, linkedin_identity_name, is_active) "
                    "VALUES (:email, :full_name, :pw_hash, :role, :ident, TRUE) RETURNING *"
                ),
                {
                    "email": clean_email,
                    "full_name": full_name.strip(),
                    "pw_hash": pw_hash,
                    "role": clean_role,
                    "ident": central_identity if clean_role == "admin" else "pending",
                },
            )
        ).mappings().first()
        row = dict(res or {})
        uid = int(row["id"])
        if clean_role == "tl":
            tl_ident = f"tl-{uid}"
            upd = (
                await session.execute(
                    text(
                        "UPDATE users SET linkedin_identity_name = :ident, updated_at = NOW() "
                        "WHERE id = :id RETURNING *"
                    ),
                    {"id": uid, "ident": tl_ident},
                )
            ).mappings().first()
            row = dict(upd or row)
        return _serialize_user(row)


async def update_user(
    user_id: int,
    full_name: Optional[str] = None,
    password: Optional[str] = None,
    is_active: Optional[bool] = None,
) -> dict[str, Any]:
    """Update a user's display name, password, or active status."""
    fields: list[str] = ["updated_at = NOW()"]
    params: dict[str, Any] = {"id": user_id}
    if full_name is not None and full_name.strip():
        fields.append("full_name = :full_name")
        params["full_name"] = full_name.strip()
    if password is not None and password:
        fields.append("password_hash = :pw_hash")
        params["pw_hash"] = hash_password(password)
    if is_active is not None:
        fields.append("is_active = :is_active")
        params["is_active"] = bool(is_active)

    async with get_async_session() as session:
        res = (
            await session.execute(
                text(f"UPDATE users SET {', '.join(fields)} WHERE id = :id RETURNING *"),
                params,
            )
        ).mappings().first()
        if not res:
            raise ValueError(f"User #{user_id} not found.")
        return _serialize_user(dict(res))

