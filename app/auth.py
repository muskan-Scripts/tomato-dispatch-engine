from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import jwt
from fastapi import Depends, Request
from passlib.context import CryptContext

from app.config import get_settings
from app.errors import APIError

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


def hash_password(password: str) -> str:
    return pwd_context.hash(password)


def verify_password(plain_password: str, hashed_password: str) -> bool:
    return pwd_context.verify(plain_password, hashed_password)


def create_access_token(user_id: str, role: str, extra: dict[str, Any] | None = None) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "sub": user_id,
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(hours=settings.JWT_EXPIRE_HOURS)).timestamp()),
    }
    if extra:
        payload.update(extra)
    return jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)


def decode_access_token(token: str) -> dict[str, Any]:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET,
            algorithms=[settings.JWT_ALGORITHM],
        )
        if "sub" not in payload or "role" not in payload:
            raise APIError(401, "INVALID_TOKEN", "Token payload missing required claims")
        return payload
    except jwt.ExpiredSignatureError:
        raise APIError(401, "TOKEN_EXPIRED", "Authentication token has expired")
    except jwt.InvalidTokenError:
        raise APIError(401, "INVALID_TOKEN", "Invalid authentication token")


async def get_current_user(request: Request) -> dict[str, Any]:
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        raise APIError(401, "UNAUTHORIZED", "Missing or invalid Authorization header")
    token = auth_header.split(" ", 1)[1].strip()
    if not token:
        raise APIError(401, "UNAUTHORIZED", "Empty bearer token")
    payload = decode_access_token(token)
    return {
        "id": payload["sub"],
        "role": payload["role"],
    }


def require_roles(*allowed_roles: str) -> Callable:
    async def _guard(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
        if user["role"] not in allowed_roles:
            raise APIError(
                403,
                "FORBIDDEN",
                f"Role '{user['role']}' is not allowed to perform this action",
            )
        return user

    return _guard
