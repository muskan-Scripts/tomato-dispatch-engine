from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy import and_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import require_roles
from app.config import get_settings
from app.database import get_db
from app.errors import APIError
from app.models import Offer, Order, OrderEvent, User
from app.redis_client import get_redis
from app.utils import estimate_eta_minutes, publish_tracking_event
from app.workers.dispatcher import DISPATCH_QUEUE_KEY, RIDERS_GEO_KEY

router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationUpdateRequest(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


def _assert_rider_access(user: dict[str, Any], rider_id: str) -> None:
    if user["role"] == "admin":
        return
    if user["role"] == "rider" and user["id"] == rider_id:
        return
    raise APIError(403, "FORBIDDEN", "Not authorized to act on behalf of this rider")


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    body: LocationUpdateRequest,
    user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
):
    _assert_rider_access(user, rider_id)
    settings = get_settings()
    redis = get_redis()

    # Store exclusively in Redis (never write location pings to PostgreSQL)
    pipe = redis.pipeline()
    pipe.geoadd(RIDERS_GEO_KEY, (float(body.lng), float(body.lat), rider_id))
    pipe.setex(f"rider:online:{rider_id}", settings.RIDER_ONLINE_TTL_SECONDS, "1")
    await pipe.execute()

    # Read active orders for this rider and publish live location + ETA
    active_res = await db.execute(
        select(Order).where(
            and_(
                Order.rider_id == rider_id,
                Order.status.in_(("ACCEPTED", "READY", "PICKED_UP")),
            )
        )
    )
    active_orders = active_res.scalars().all()
    for order in active_orders:
        eta_min = estimate_eta_minutes(
            body.lat, body.lng, order.delivery_lat, order.delivery_lng
        )
        await publish_tracking_event(
            redis,
            order.id,
            {
                "type": "location_update",
                "order_id": order.id,
                "rider_id": rider_id,
                "status": order.status,
                "rider_location": {"lat": body.lat, "lng": body.lng},
                "eta_minutes": eta_min,
            },
        )

    return {
        "rider_id": rider_id,
        "lat": body.lat,
        "lng": body.lng,
        "online_ttl_seconds": settings.RIDER_ONLINE_TTL_SECONDS,
    }


@router.get("/{rider_id}/offers")
async def get_rider_offers(
    rider_id: str,
    user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
):
    _assert_rider_access(user, rider_id)
    now = datetime.now(timezone.utc)

    res = await db.execute(
        select(Offer).where(
            and_(
                Offer.rider_id == rider_id,
                Offer.status == "PENDING",
                Offer.expires_at >= now,
            )
        ).order_by(Offer.created_at.asc())
    )
    offers = res.scalars().all()
    return {
        "offers": [
            {"offer_id": o.id, "order_id": o.order_id}
            for o in offers
        ]
    }


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_offer(
    rider_id: str,
    offer_id: str,
    user: dict[str, Any] = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
):
    _assert_rider_access(user, rider_id)
    now = datetime.now(timezone.utc)

    # First read offer.order_id unlocked so we can acquire row locks in deterministic order:
    # orders -> users (rider) -> offers (prevents deadlocks under high contention)
    meta_res = await db.execute(
        select(Offer.id, Offer.order_id, Offer.rider_id).where(Offer.id == offer_id)
    )
    meta = meta_res.first()
    if meta is None:
        raise APIError(404, "OFFER_NOT_FOUND", f"Offer {offer_id} not found")
    _, order_id, offer_rider_id = meta
    if offer_rider_id != rider_id:
        raise APIError(403, "FORBIDDEN", "This offer belongs to a different rider")

    # 1. Lock order row
    order_res = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise APIError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    # 2. Lock rider row
    rider_res = await db.execute(
        select(User).where(User.id == rider_id).with_for_update()
    )
    rider = rider_res.scalar_one_or_none()
    if rider is None or rider.role != "rider":
        raise APIError(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")

    # 3. Lock offer row
    offer_res = await db.execute(
        select(Offer).where(Offer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise APIError(404, "OFFER_NOT_FOUND", f"Offer {offer_id} not found")

    # Verify invariants inside the locked transaction
    if offer.rider_id != rider_id or offer.status != "PENDING":
        raise APIError(
            409,
            "OFFER_NOT_PENDING",
            f"Offer is no longer pending (status={offer.status})",
        )

    expires_at = offer.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    if expires_at < now:
        offer.status = "EXPIRED"
        should_requeue = order.status == "READY" and order.rider_id is None
        await db.commit()
        if should_requeue:
            await get_redis().rpush(DISPATCH_QUEUE_KEY, order.id)
        raise APIError(409, "OFFER_EXPIRED", "Offer has expired")

    if order.rider_id is not None:
        raise APIError(
            409,
            "ORDER_ALREADY_ASSIGNED",
            "Order has already been assigned to another rider",
        )

    if rider.active_orders >= rider.capacity:
        offer.status = "EXPIRED"
        should_requeue = order.status == "READY" and order.rider_id is None
        await db.commit()
        if should_requeue:
            await get_redis().rpush(DISPATCH_QUEUE_KEY, order.id)
        raise APIError(
            409,
            "RIDER_AT_CAPACITY",
            f"Rider is already at capacity ({rider.active_orders}/{rider.capacity})",
        )

    # Atomically assign
    offer.status = "ACCEPTED"
    order.rider_id = rider_id
    rider.active_orders += 1

    # Expire any other pending offers for this order
    await db.execute(
        update(Offer)
        .where(
            and_(
                Offer.order_id == order.id,
                Offer.id != offer.id,
                Offer.status == "PENDING",
            )
        )
        .values(status="EXPIRED")
    )

    db.add(
        OrderEvent(
            order_id=order.id,
            from_status=order.status,
            to_status=order.status,
            actor_id=rider_id,
            actor_role="rider",
            note=f"Offer {offer.id} accepted; rider {rider_id} assigned",
        )
    )

    await db.commit()

    redis = get_redis()
    # Fetch rider location for tracking update
    rider_loc = None
    eta_min = None
    try:
        pos = await redis.geopos(RIDERS_GEO_KEY, rider_id)
        if pos and pos[0] is not None:
            lng, lat = float(pos[0][0]), float(pos[0][1])
            rider_loc = {"lat": lat, "lng": lng}
            eta_min = estimate_eta_minutes(lat, lng, order.delivery_lat, order.delivery_lng)
    except Exception:
        pass

    await publish_tracking_event(
        redis,
        order.id,
        {
            "type": "rider_assigned",
            "order_id": order.id,
            "status": order.status,
            "rider_id": rider_id,
            "rider_location": rider_loc,
            "eta_minutes": eta_min,
        },
    )

    return {
        "status": "ACCEPTED",
        "offer_id": offer.id,
        "order_id": order.id,
        "rider_id": rider_id,
        "active_orders": rider.active_orders,
        "capacity": rider.capacity,
    }
