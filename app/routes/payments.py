import hashlib
import hmac
import json
import time
from typing import Any

from fastapi import APIRouter, Depends, Request
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.database import get_db
from app.errors import APIError
from app.models import Order, OrderEvent, WebhookEvent
from app.redis_client import get_redis
from app.utils import publish_tracking_event

router = APIRouter(prefix="/api/payments", tags=["payments"])


def _parse_signature_header(header_value: str) -> tuple[int, str]:
    parts: dict[str, str] = {}
    for item in header_value.split(","):
        if "=" not in item:
            continue
        k, v = item.strip().split("=", 1)
        parts[k.strip()] = v.strip()

    t_str = parts.get("t")
    v1 = parts.get("v1")
    if not t_str or not v1:
        raise APIError(401, "INVALID_SIGNATURE", "Malformed X-Signature header")
    try:
        timestamp = int(t_str)
    except ValueError:
        raise APIError(401, "INVALID_SIGNATURE", "Invalid timestamp in X-Signature header")
    return timestamp, v1


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    settings = get_settings()
    sig_header = request.headers.get("X-Signature")
    if not sig_header:
        raise APIError(401, "MISSING_SIGNATURE", "Missing X-Signature header")

    raw_body: bytes = await request.body()
    timestamp, received_sig = _parse_signature_header(sig_header)

    # Replay protection: reject timestamps outside tolerance window
    now_ts = int(time.time())
    if abs(now_ts - timestamp) > settings.WEBHOOK_REPLAY_TOLERANCE_SECONDS:
        raise APIError(401, "TIMESTAMP_EXPIRED", "Webhook signature timestamp is outside tolerance window")

    # Compute expected HMAC-SHA256 over "<t>.<raw body>"
    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        settings.WEBHOOK_SECRET.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected_sig, received_sig):
        raise APIError(401, "INVALID_SIGNATURE", "Webhook signature verification failed")

    try:
        payload: dict[str, Any] = json.loads(raw_body.decode("utf-8"))
    except Exception:
        raise APIError(400, "INVALID_JSON", "Invalid JSON payload")

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data") or {}
    if not event_id or not event_type:
        raise APIError(400, "INVALID_WEBHOOK_EVENT", "Webhook event must include 'id' and 'type'")

    # Idempotency check via unique primary key on webhook_events
    existing = await db.get(WebhookEvent, str(event_id))
    if existing is not None:
        return {"status": "already_processed", "event_id": event_id}

    webhook_row = WebhookEvent(
        id=str(event_id),
        event_type=str(event_type),
        payload=payload,
    )
    db.add(webhook_row)

    updated_order_id = None
    if event_type == "payment.succeeded":
        order_id = data.get("order_id")
        if order_id:
            order = await db.get(Order, str(order_id))
            if order is None:
                raise APIError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
            order.payment_status = "SUCCEEDED"
            updated_order_id = order.id
            db.add(
                OrderEvent(
                    order_id=order.id,
                    from_status=order.status,
                    to_status=order.status,
                    actor_id="payment_webhook",
                    actor_role="system",
                    note=f"Payment succeeded (event_id={event_id})",
                )
            )
    elif event_type == "payment.failed":
        order_id = data.get("order_id")
        if order_id:
            order = await db.get(Order, str(order_id))
            if order is not None:
                order.payment_status = "FAILED"
                updated_order_id = order.id

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        return {"status": "already_processed", "event_id": event_id}

    if updated_order_id:
        redis = get_redis()
        await publish_tracking_event(
            redis,
            updated_order_id,
            {
                "type": "payment_update",
                "order_id": updated_order_id,
                "event_type": event_type,
                "payment_status": "SUCCEEDED" if event_type == "payment.succeeded" else "FAILED",
            },
        )

    return {"status": "processed", "event_id": event_id}
