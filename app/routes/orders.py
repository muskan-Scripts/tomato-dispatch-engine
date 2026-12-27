from typing import Any, Optional

from fastapi import APIRouter, Depends, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user, require_roles
from app.database import get_db
from app.errors import APIError
from app.models import IdempotencyKey, Order, OrderEvent, User, new_id
from app.rate_limit import check_rate_limit
from app.redis_client import get_redis
from app.utils import publish_tracking_event
from app.workers.dispatcher import DISPATCH_QUEUE_KEY

router = APIRouter(prefix="/api/orders", tags=["orders"])

LEGAL_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


class CreateOrderRequest(BaseModel):
    restaurant_id: str
    items: list[dict[str, Any]] = Field(default_factory=list)
    total: Optional[float] = Field(default=None, ge=0)
    delivery_lat: Optional[float] = None
    delivery_lng: Optional[float] = None


class UpdateOrderStatusRequest(BaseModel):
    status: str
    note: Optional[str] = None


@router.post("")
async def create_order(
    body: CreateOrderRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    user: dict[str, Any] = Depends(require_roles("customer")),
    db: AsyncSession = Depends(get_db),
):
    rl_headers = await check_rate_limit(
        scope="orders_create",
        identifier=f"customer:{user['id']}",
        limit=60,
        window_seconds=60,
    )

    if not idempotency_key or not idempotency_key.strip():
        raise APIError(
            400,
            "MISSING_IDEMPOTENCY_KEY",
            "Idempotency-Key header is required to create an order",
            headers=rl_headers,
        )
    idem_key = f"orders:{user['id']}:{idempotency_key.strip()}"

    # Check if already stored
    existing = await db.get(IdempotencyKey, idem_key)
    if existing is not None:
        return JSONResponse(
            status_code=existing.status_code,
            content=existing.response_body,
            headers=rl_headers,
        )

    # Validate restaurant exists
    restaurant = await db.get(User, body.restaurant_id)
    if restaurant is None or restaurant.role != "restaurant":
        raise APIError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found", headers=rl_headers)

    # Compute total if not explicitly supplied
    computed_total = body.total
    if computed_total is None:
        computed_total = 0.0
        for item in body.items:
            price = float(item.get("price", 0) or 0)
            qty = float(item.get("qty", item.get("quantity", 1)) or 1)
            computed_total += price * qty

    delivery_lat = body.delivery_lat if body.delivery_lat is not None else restaurant.lat
    delivery_lng = body.delivery_lng if body.delivery_lng is not None else restaurant.lng

    order = Order(
        id=new_id(),
        customer_id=user["id"],
        restaurant_id=body.restaurant_id,
        status="PLACED",
        payment_status="PENDING",
        total=round(float(computed_total), 2),
        items=body.items,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
    )
    event = OrderEvent(
        order_id=order.id,
        from_status=None,
        to_status="PLACED",
        actor_id=user["id"],
        actor_role=user["role"],
        note="Order placed",
    )
    response_body = order.to_dict()
    idem_record = IdempotencyKey(
        key=idem_key,
        user_id=user["id"],
        endpoint="POST /api/orders",
        status_code=201,
        response_body=response_body,
    )

    try:
        db.add(order)
        db.add(event)
        db.add(idem_record)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        existing = await db.get(IdempotencyKey, idem_key)
        if existing is not None:
            return JSONResponse(
                status_code=existing.status_code,
                content=existing.response_body,
                headers=rl_headers,
            )
        raise APIError(409, "CONFLICT", "Duplicate order request conflict", headers=rl_headers)

    redis = get_redis()
    await publish_tracking_event(
        redis,
        order.id,
        {
            "type": "status_update",
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "rider_id": order.rider_id,
        },
    )
    return JSONResponse(status_code=201, content=response_body, headers=rl_headers)


@router.get("/{order_id}")
async def get_order(
    order_id: str,
    user: dict[str, Any] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if order is None:
        raise APIError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    return order.to_dict()


@router.post("/{order_id}/status")
async def update_order_status(
    order_id: str,
    body: UpdateOrderStatusRequest,
    user: dict[str, Any] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    target = body.status.strip().upper()
    role = user["role"]
    actor_id = user["id"]

    # Lock order row for safe state transition
    result = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise APIError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    current = order.status
    allowed_next = LEGAL_TRANSITIONS.get(current, set())
    if target not in allowed_next:
        raise APIError(
            409,
            "ILLEGAL_TRANSITION",
            f"Cannot transition order from {current} to {target}",
        )

    # Authorization and business rules per transition
    if target == "ACCEPTED":
        if role not in ("restaurant", "admin"):
            raise APIError(403, "FORBIDDEN", "Only restaurant or admin can accept an order")
        if role == "restaurant" and order.restaurant_id != actor_id:
            raise APIError(403, "FORBIDDEN", "Not authorized for this restaurant's order")
        if order.payment_status != "SUCCEEDED":
            raise APIError(
                409,
                "PAYMENT_REQUIRED",
                "Order cannot be accepted until payment_status is SUCCEEDED",
            )
    elif target == "READY":
        if role not in ("restaurant", "admin"):
            raise APIError(403, "FORBIDDEN", "Only restaurant or admin can mark order READY")
        if role == "restaurant" and order.restaurant_id != actor_id:
            raise APIError(403, "FORBIDDEN", "Not authorized for this restaurant's order")
    elif target in ("PICKED_UP", "DELIVERED"):
        if role not in ("rider", "admin"):
            raise APIError(403, "FORBIDDEN", f"Only assigned rider or admin can mark order {target}")
        if role == "rider" and order.rider_id != actor_id:
            raise APIError(403, "FORBIDDEN", "Only the assigned rider can perform this transition")
    elif target == "CANCELLED":
        if role not in ("customer", "restaurant", "admin"):
            raise APIError(403, "FORBIDDEN", "Not authorized to cancel this order")
        if role == "customer" and order.customer_id != actor_id:
            raise APIError(403, "FORBIDDEN", "Not authorized to cancel another customer's order")
        if role == "restaurant" and order.restaurant_id != actor_id:
            raise APIError(403, "FORBIDDEN", "Not authorized to cancel another restaurant's order")

    # Apply transition
    order.status = target

    # Decrement rider active_orders atomically on DELIVERED (or CANCELLED if already assigned)
    if target in ("DELIVERED", "CANCELLED") and order.rider_id is not None:
        rider_res = await db.execute(
            select(User).where(User.id == order.rider_id).with_for_update()
        )
        rider = rider_res.scalar_one_or_none()
        if rider is not None and rider.active_orders > 0:
            rider.active_orders -= 1

    db.add(
        OrderEvent(
            order_id=order.id,
            from_status=current,
            to_status=target,
            actor_id=actor_id,
            actor_role=role,
            note=body.note or f"Status changed from {current} to {target}",
        )
    )

    await db.commit()
    await db.refresh(order)

    redis = get_redis()
    # Async dispatch trigger on READY (never dispatch synchronously inside HTTP request)
    if target == "READY":
        await redis.rpush(DISPATCH_QUEUE_KEY, order.id)

    await publish_tracking_event(
        redis,
        order.id,
        {
            "type": "status_update",
            "order_id": order.id,
            "from_status": current,
            "status": target,
            "rider_id": order.rider_id,
            "payment_status": order.payment_status,
        },
    )
    return order.to_dict()
