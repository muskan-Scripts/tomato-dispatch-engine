import logging
import time
from typing import Optional

from fastapi import Request, Response

from app.auth import decode_access_token
from app.errors import APIError
from app.redis_client import get_redis

logger = logging.getLogger("tomato_live.rate_limit")


def get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        first = forwarded.split(",", 1)[0].strip()
        if first:
            return first
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def get_user_or_ip_identifier(request: Request) -> str:
    """Return authenticated user ID when a valid bearer token is present, else client IP."""
    auth_header = request.headers.get("Authorization")
    if auth_header and auth_header.startswith("Bearer "):
        token = auth_header.split(" ", 1)[1].strip()
        if token:
            try:
                payload = decode_access_token(token)
                return f"user:{payload['sub']}"
            except APIError:
                pass
    return f"ip:{get_client_ip(request)}"


async def check_rate_limit(
    scope: str,
    identifier: str,
    limit: int,
    window_seconds: int = 60,
    response: Optional[Response] = None,
) -> dict[str, str]:
    """Enforce a fixed-window rate limit backed by Redis.

    Returns X-RateLimit-* headers. Fails open if Redis raises an error.
    Raises APIError(429, "RATE_LIMIT_EXCEEDED", ...) when limit is exceeded.
    """
    now = int(time.time())
    window_bucket = now // window_seconds
    reset_ts = (window_bucket + 1) * window_seconds
    key = f"ratelimit:{scope}:{identifier}:{window_bucket}"

    try:
        redis = get_redis()
        pipe = redis.pipeline()
        pipe.incr(key)
        pipe.expire(key, window_seconds + 5)
        results = await pipe.execute()
        count = int(results[0])
    except Exception as exc:
        logger.warning(
            "Rate limiter failing open for scope=%s id=%s due to Redis error: %s",
            scope,
            identifier,
            exc,
        )
        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(limit),
            "X-RateLimit-Reset": str(reset_ts),
        }
        if response is not None:
            response.headers.update(headers)
        return headers

    remaining = max(0, limit - count)
    headers = {
        "X-RateLimit-Limit": str(limit),
        "X-RateLimit-Remaining": str(remaining),
        "X-RateLimit-Reset": str(reset_ts),
    }
    if response is not None:
        response.headers.update(headers)

    if count > limit:
        retry_after = max(1, reset_ts - now)
        raise APIError(
            status_code=429,
            code="RATE_LIMIT_EXCEEDED",
            message=f"Rate limit exceeded ({limit} requests per {window_seconds}s). Retry in {retry_after}s.",
            headers=headers,
        )

    return headers
