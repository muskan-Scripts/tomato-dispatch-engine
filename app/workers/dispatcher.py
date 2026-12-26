import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import and_, func, select

from app.config import get_settings
from app.database import AsyncSessionLocal
from app.models import Offer, Order, User
from app.redis_client import get_redis

logger = logging.getLogger("tomato_live.dispatcher")

DISPATCH_QUEUE_KEY = "dispatch:queue"
RIDERS_GEO_KEY = "riders:geo"


async def dispatch_order(order_id: str) -> Optional[str]:
    """Find the best eligible nearby rider and create a PENDING offer.

    Counts active PENDING offers toward rider capacity so offers spread across
    available riders instead of piling onto the same nearest few riders.
    Uses row-level locking (FOR UPDATE SKIP LOCKED) so concurrent workers
    never over-offer the same rider.

    Returns the created offer_id if an offer was created, else None.
    """
    settings = get_settings()
    redis = get_redis()

    async with AsyncSessionLocal() as session:
        order = await session.get(Order, order_id)
        if not order:
            logger.debug("dispatch_order: order %s not found", order_id)
            return None
        if order.status != "READY" or order.rider_id is not None:
            logger.debug(
                "dispatch_order: order %s not dispatchable (status=%s, rider_id=%s)",
                order_id,
                order.status,
                order.rider_id,
            )
            return None

        now = datetime.now(timezone.utc)
        # Single query for all prior offers on this order:
        # - abort if a live PENDING offer already exists
        # - exclude riders who already received an offer for this order
        offers_res = await session.execute(
            select(Offer.rider_id, Offer.status, Offer.expires_at).where(
                Offer.order_id == order_id
            )
        )
        excluded_riders: set[str] = set()
        for r_id, status, expires_at in offers_res.all():
            excluded_riders.add(r_id)
            if expires_at is not None and expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if status == "PENDING" and expires_at is not None and expires_at >= now:
                return None

        # Determine search origin from restaurant coordinates
        restaurant = await session.get(User, order.restaurant_id)
        origin_lat = restaurant.lat if restaurant else None
        origin_lng = restaurant.lng if restaurant else None
        if origin_lat is None or origin_lng is None:
            origin_lat = order.delivery_lat if order.delivery_lat is not None else 0.0
            origin_lng = order.delivery_lng if order.delivery_lng is not None else 0.0

        # Expanding radius GEOSEARCH around restaurant
        chosen_rider_id: Optional[str] = None
        saw_locked = False
        for radius_km in settings.DISPATCH_RADII_KM:
            try:
                nearby = await redis.geosearch(
                    RIDERS_GEO_KEY,
                    longitude=float(origin_lng),
                    latitude=float(origin_lat),
                    radius=float(radius_km),
                    unit="km",
                    sort="ASC",
                    count=500,
                )
            except Exception as exc:
                logger.warning("GEOSEARCH failed for order %s: %s", order_id, exc)
                return None

            candidates = [rid for rid in nearby if rid not in excluded_riders]
            if not candidates:
                continue

            # Single Redis MGET round-trip to filter online riders
            online_keys = [f"rider:online:{rid}" for rid in candidates]
            online_flags = await redis.mget(online_keys)
            online_candidates = [
                rid for rid, flag in zip(candidates, online_flags) if flag is not None
            ]
            if not online_candidates:
                continue

            # Count active PENDING offers per candidate rider so we spread load
            pending_subq = (
                select(
                    Offer.rider_id.label("rider_id"),
                    func.count(Offer.id).label("pending_count"),
                )
                .where(
                    and_(
                        Offer.rider_id.in_(online_candidates),
                        Offer.status == "PENDING",
                        Offer.expires_at >= now,
                    )
                )
                .group_by(Offer.rider_id)
                .subquery()
            )

            riders_res = await session.execute(
                select(
                    User.id,
                    User.active_orders,
                    User.capacity,
                    func.coalesce(pending_subq.c.pending_count, 0).label("pending_count"),
                )
                .outerjoin(pending_subq, User.id == pending_subq.c.rider_id)
                .where(
                    and_(
                        User.id.in_(online_candidates),
                        User.role == "rider",
                        (User.active_orders + func.coalesce(pending_subq.c.pending_count, 0))
                        < User.capacity,
                    )
                )
            )
            eligible_info = {
                row.id: (row.active_orders, row.capacity, row.pending_count)
                for row in riders_res.all()
            }
            if not eligible_info:
                continue

            # Prefer nearest riders with the lowest current load (active + pending),
            # locking with SKIP LOCKED so concurrent dispatch workers spread immediately
            # instead of blocking or double-offering the same rider.
            ordered_eligible = sorted(
                (rid for rid in online_candidates if rid in eligible_info),
                key=lambda rid: (eligible_info[rid][0] + eligible_info[rid][2]),
            )

            for rid in ordered_eligible:
                lock_res = await session.execute(
                    select(User)
                    .where(
                        and_(
                            User.id == rid,
                            User.role == "rider",
                        )
                    )
                    .with_for_update(skip_locked=True)
                )
                locked_rider = lock_res.scalar_one_or_none()
                if locked_rider is None:
                    saw_locked = True
                    continue

                # Re-verify capacity including live PENDING offers under row lock
                live_pending_res = await session.execute(
                    select(func.count(Offer.id)).where(
                        and_(
                            Offer.rider_id == rid,
                            Offer.status == "PENDING",
                            Offer.expires_at >= now,
                        )
                    )
                )
                live_pending = int(live_pending_res.scalar_one() or 0)
                if locked_rider.active_orders + live_pending < locked_rider.capacity:
                    chosen_rider_id = rid
                    break

            if chosen_rider_id is not None:
                break

        if chosen_rider_id is None:
            if saw_locked:
                logger.debug("All eligible riders temporarily locked for order %s; re-queueing", order_id)
                await asyncio.sleep(0.05)
                await redis.rpush(DISPATCH_QUEUE_KEY, order_id)
            else:
                logger.info("No eligible rider found for order %s right now", order_id)
            return None

        # Re-verify order is still unassigned right before committing offer
        order_lock_res = await session.execute(
            select(Order).where(Order.id == order_id)
        )
        fresh_order = order_lock_res.scalar_one_or_none()
        if fresh_order is None or fresh_order.status != "READY" or fresh_order.rider_id is not None:
            await session.rollback()
            return None

        offer = Offer(
            order_id=order_id,
            rider_id=chosen_rider_id,
            status="PENDING",
            created_at=now,
            expires_at=now + timedelta(seconds=settings.OFFER_EXPIRY_SECONDS),
        )
        session.add(offer)
        await session.commit()
        logger.info(
            "Created offer %s for order %s -> rider %s (expires %s)",
            offer.id,
            order_id,
            chosen_rider_id,
            offer.expires_at.isoformat(),
        )
        return offer.id


async def sweep_expired_offers() -> int:
    """Mark expired PENDING offers as EXPIRED and re-queue unassigned READY orders."""
    redis = get_redis()
    now = datetime.now(timezone.utc)
    requeue_order_ids: set[str] = set()

    async with AsyncSessionLocal() as session:
        expired_res = await session.execute(
            select(Offer).where(
                and_(
                    Offer.status == "PENDING",
                    Offer.expires_at < now,
                )
            )
        )
        expired_offers = expired_res.scalars().all()
        if not expired_offers:
            return 0

        order_ids = {o.order_id for o in expired_offers}
        for offer in expired_offers:
            offer.status = "EXPIRED"

        # Check which orders still need dispatch
        orders_res = await session.execute(
            select(Order).where(
                and_(
                    Order.id.in_(order_ids),
                    Order.status == "READY",
                    Order.rider_id.is_(None),
                )
            )
        )
        for order in orders_res.scalars().all():
            requeue_order_ids.add(order.id)

        await session.commit()

    if requeue_order_ids:
        try:
            await redis.rpush(DISPATCH_QUEUE_KEY, *list(requeue_order_ids))
        except Exception as exc:
            logger.warning("Failed to re-queue expired orders: %s", exc)

    return len(expired_offers)


async def dispatch_consumer_loop(worker_id: int = 0) -> None:
    """Background worker consuming order IDs from Redis dispatch:queue."""
    logger.info("Dispatch queue consumer #%d started", worker_id)
    redis = get_redis()
    while True:
        try:
            item = await redis.blpop(DISPATCH_QUEUE_KEY, timeout=2)
            if item is None:
                continue
            _, order_id = item
            if order_id:
                await dispatch_order(order_id)
        except asyncio.CancelledError:
            logger.info("Dispatch queue consumer #%d stopping", worker_id)
            raise
        except Exception as exc:
            logger.warning("Dispatch consumer #%d error: %s", worker_id, exc)
            await asyncio.sleep(1)


async def offer_expiry_sweeper_loop() -> None:
    """Background worker sweeping expired offers every few seconds."""
    settings = get_settings()
    interval = settings.DISPATCH_SWEEP_INTERVAL_SECONDS
    logger.info("Offer expiry sweeper started (interval=%.1fs)", interval)
    while True:
        try:
            count = await sweep_expired_offers()
            if count:
                logger.info("Swept %d expired offer(s)", count)
            await asyncio.sleep(interval)
        except asyncio.CancelledError:
            logger.info("Offer expiry sweeper stopping")
            raise
        except Exception as exc:
            logger.warning("Offer expiry sweeper error: %s", exc)
            await asyncio.sleep(interval)
