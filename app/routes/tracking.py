import asyncio
import json
from typing import AsyncGenerator

from fastapi import APIRouter, Depends
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.errors import APIError
from app.models import Order
from app.redis_client import get_redis
from app.utils import estimate_eta_minutes
from app.workers.dispatcher import RIDERS_GEO_KEY

router = APIRouter(prefix="/api/orders", tags=["tracking"])


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: str,
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if order is None:
        raise APIError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    redis = get_redis()

    # Build initial snapshot
    rider_loc = None
    eta_min = None
    if order.rider_id:
        try:
            pos = await redis.geopos(RIDERS_GEO_KEY, order.rider_id)
            if pos and pos[0] is not None:
                lng, lat = float(pos[0][0]), float(pos[0][1])
                rider_loc = {"lat": lat, "lng": lng}
                eta_min = estimate_eta_minutes(
                    lat, lng, order.delivery_lat, order.delivery_lng
                )
        except Exception:
            pass

    initial_event = {
        "type": "snapshot",
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "rider_id": order.rider_id,
        "rider_location": rider_loc,
        "eta_minutes": eta_min,
    }

    async def event_stream() -> AsyncGenerator[str, None]:
        yield f"data: {json.dumps(initial_event)}\n\n"

        pubsub = redis.pubsub()
        channel = f"order:track:{order_id}"
        await pubsub.subscribe(channel)
        try:
            while True:
                msg = await pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=15.0
                )
                if msg is not None and msg.get("data"):
                    data = msg["data"]
                    if isinstance(data, bytes):
                        data = data.decode("utf-8")
                    yield f"data: {data}\n\n"
                else:
                    # Keepalive comment so Render proxy does not drop idle SSE stream
                    yield ": keepalive\n\n"
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            pass
        finally:
            try:
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            except Exception:
                pass

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
