"""Request dependencies: authentication and role checks."""

from __future__ import annotations

from typing import Any

from fastapi import Depends, Header, Request

from .config import settings
from .db import connection, transaction
from .errors import Problem
from .security import token_hash


class User(dict):
    """Lightweight authenticated principal."""


def current_user(
    request: Request, authorization: str | None = Header(default=None)
) -> User:
    # X-User-Id is deliberately ignored since lab 3.
    parts = (authorization or "").split()
    challenge = {"WWW-Authenticate": "Bearer"}
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise Problem(401, "Unauthorized", "Bearer token is required", code="unauthorized", headers=challenge)
    hashed = token_hash(parts[1])
    with connection() as conn:
        row = conn.execute(
            """
            SELECT u.id, u.login, u.role, u.district
            FROM sessions s JOIN users u ON u.id = s.user_id
            WHERE s.token_hash = %s AND s.expires_at > now()
            """,
            (hashed,),
        ).fetchone()
    if row is None:
        raise Problem(401, "Unauthorized", "Invalid or expired token", code="unauthorized", headers=challenge)
    request.state.token_hash = hashed
    return User(row)


async def staff_user(user: User = Depends(current_user)) -> User:
    if user["role"] != "staff":
        raise Problem(403, "Forbidden", "Staff role is required", code="forbidden")
    return user


def require_idempotency_key(value: str | None) -> str:
    if not value or not value.strip():
        raise Problem(
            400,
            "Bad Request",
            "Idempotency-Key header is required",
            code="missing_idempotency_key",
        )
    return value.strip()


def feature_tariffs_enabled(conn: Any) -> bool:
    row = conn.execute(
        "SELECT enabled FROM feature_flags WHERE name = 'tariffs_v2'"
    ).fetchone()
    master = bool(row and row["enabled"])
    # Canary is a deployment setting, not a hard-coded instance name:
    # docker-compose gives app-a FEATURE_TARIFFS_V2=1 and app-b =0.
    return master and settings.feature_tariffs_v2


def cleanup_expired_keys(batch: int = 500) -> int:
    """Delete expired idempotency keys in bounded batches (O2.2)."""
    with transaction() as conn:
        cursor = conn.execute(
            """
            DELETE FROM idempotency_records
            WHERE (user_id, operation, key) IN (
                SELECT user_id, operation, key FROM idempotency_records
                WHERE expires_at <= now() ORDER BY expires_at LIMIT %s
                FOR UPDATE SKIP LOCKED
            )
            """,
            (batch,),
        )
        return cursor.rowcount or 0
