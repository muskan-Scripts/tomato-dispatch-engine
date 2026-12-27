import json
import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Request, Response
from openai import AsyncOpenAI
from pydantic import BaseModel
from sqlalchemy import select

from app.config import get_settings
from app.database import AsyncSessionLocal
from app.errors import APIError
from app.models import Order, OrderEvent
from app.rate_limit import check_rate_limit, get_user_or_ip_identifier
from app.redis_client import get_redis
from app.utils import estimate_eta_minutes
from app.workers.dispatcher import RIDERS_GEO_KEY

logger = logging.getLogger("tomato_live.support")
router = APIRouter(prefix="/api/support", tags=["support"])


class SupportAskRequest(BaseModel):
    order_id: str
    question: str


async def get_order_details(order_id: str) -> dict[str, Any]:
    async with AsyncSessionLocal() as session:
        order = await session.get(Order, order_id)
        if order is None:
            return {"error": f"Order {order_id} not found"}
        return order.to_dict()


async def get_rider_location_and_eta(order_id: str) -> dict[str, Any]:
    async with AsyncSessionLocal() as session:
        order = await session.get(Order, order_id)
        if order is None:
            return {"error": f"Order {order_id} not found"}
        if not order.rider_id:
            return {
                "order_id": order_id,
                "rider_id": None,
                "location": None,
                "eta_minutes": None,
                "note": "No rider assigned yet",
            }
        redis = get_redis()
        location = None
        eta_min = None
        try:
            pos = await redis.geopos(RIDERS_GEO_KEY, order.rider_id)
            if pos and pos[0] is not None:
                lng, lat = float(pos[0][0]), float(pos[0][1])
                location = {"lat": lat, "lng": lng}
                eta_min = estimate_eta_minutes(
                    lat, lng, order.delivery_lat, order.delivery_lng
                )
        except Exception as exc:
            logger.warning("Redis geopos failed in support tool: %s", exc)

        return {
            "order_id": order_id,
            "rider_id": order.rider_id,
            "location": location,
            "eta_minutes": eta_min,
        }


async def get_order_events(order_id: str) -> dict[str, Any]:
    async with AsyncSessionLocal() as session:
        res = await session.execute(
            select(OrderEvent)
            .where(OrderEvent.order_id == order_id)
            .order_by(OrderEvent.created_at.asc())
        )
        events = [e.to_dict() for e in res.scalars().all()]
        return {"order_id": order_id, "events": events}


TOOL_DEFINITIONS = [
    {
        "type": "function",
        "function": {
            "name": "get_order_details",
            "description": "Fetch live order details including status, payment_status, total, rider_id, and timestamps.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string", "description": "The order ID to look up"}
                },
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_rider_location_and_eta",
            "description": "Fetch the assigned rider's current GPS coordinates from Redis and estimated ETA in minutes.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string", "description": "The order ID to look up"}
                },
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_events",
            "description": "Fetch the full chronological status transition history for the order.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string", "description": "The order ID to look up"}
                },
                "required": ["order_id"],
            },
        },
    },
]


def _classify_delay_reason(order_data: dict[str, Any], rider_data: dict[str, Any]) -> str:
    status = order_data.get("status")
    payment_status = order_data.get("payment_status")
    rider_id = order_data.get("rider_id")

    if status == "CANCELLED":
        return "CANCELLED"
    if status == "DELIVERED":
        return "ON_TIME"
    if payment_status != "SUCCEEDED":
        return "PAYMENT_PENDING"

    created_str = order_data.get("created_at")
    age_minutes = 0.0
    if created_str:
        try:
            created_dt = datetime.fromisoformat(created_str.replace("Z", "+00:00"))
            age_minutes = (datetime.now(timezone.utc) - created_dt).total_seconds() / 60.0
        except Exception:
            pass

    if status in ("PLACED", "ACCEPTED"):
        return "RESTAURANT_PREP_DELAY" if age_minutes > 15 else "ON_TIME"
    if status == "READY" and not rider_id:
        return "WAITING_FOR_RIDER"
    if status == "PICKED_UP":
        eta = rider_data.get("eta_minutes")
        if eta is not None and eta > 25:
            return "IN_TRANSIT_DELAY"
        return "ON_TIME"
    return "ON_TIME"


def _deterministic_fallback(
    order_data: dict[str, Any],
    rider_data: dict[str, Any],
    delay_reason: str,
) -> str:
    status = order_data.get("status", "UNKNOWN")
    payment_status = order_data.get("payment_status", "UNKNOWN")
    total = order_data.get("total", 0)
    rider_id = order_data.get("rider_id")
    eta = rider_data.get("eta_minutes")

    parts = [
        f"Your order ({order_data.get('id')}) is currently {status} (payment: {payment_status}, total: {total})."
    ]
    if rider_id:
        if eta is not None:
            parts.append(f"Rider {rider_id} is assigned with an estimated ETA of {eta} minutes.")
        else:
            parts.append(f"Rider {rider_id} is assigned (live GPS location not yet reported).")
    elif status == "READY":
        parts.append("We are currently assigning the nearest available rider.")
    elif status == "PLACED" and payment_status != "SUCCEEDED":
        parts.append("Waiting for payment confirmation before the restaurant can accept your order.")
    elif status == "CANCELLED":
        parts.append("This order has been cancelled.")
    elif status == "DELIVERED":
        parts.append("This order has been delivered.")

    parts.append(f"Status classification: {delay_reason}.")
    return " ".join(parts)


async def _run_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
    oid = str(args.get("order_id", ""))
    if name == "get_order_details":
        return await get_order_details(oid)
    if name == "get_rider_location_and_eta":
        return await get_rider_location_and_eta(oid)
    if name == "get_order_events":
        return await get_order_events(oid)
    return {"error": f"Unknown tool: {name}"}


@router.post("/ask")
async def ask_support(
    body: SupportAskRequest,
    request: Request,
    response: Response,
):
    rl_headers = await check_rate_limit(
        scope="support_ask",
        identifier=get_user_or_ip_identifier(request),
        limit=20,
        window_seconds=60,
        response=response,
    )

    order_data = await get_order_details(body.order_id)
    if "error" in order_data:
        raise APIError(404, "ORDER_NOT_FOUND", order_data["error"], headers=rl_headers)

    rider_data = await get_rider_location_and_eta(body.order_id)
    delay_reason = _classify_delay_reason(order_data, rider_data)

    settings = get_settings()
    if not settings.LLM_API_KEY:
        return {
            "order_id": body.order_id,
            "answer": _deterministic_fallback(order_data, rider_data, delay_reason),
            "delay_reason": delay_reason,
            "source": "fallback",
            "tools_used": ["get_order_details", "get_rider_location_and_eta"],
        }

    client = AsyncOpenAI(
        api_key=settings.LLM_API_KEY,
        base_url=settings.LLM_BASE_URL,
        timeout=15.0,
    )

    messages: list[dict[str, Any]] = [
        {
            "role": "system",
            "content": (
                "You are Tomato Live's order support assistant. "
                "Always use the provided tools to look up real database/Redis facts for the order. "
                "Never invent statuses, ETAs, or rider details. Be concise and helpful."
            ),
        },
        {
            "role": "user",
            "content": f"Order ID: {body.order_id}\nCustomer question: {body.question}",
        },
    ]
    tools_used: list[str] = []

    try:
        for _ in range(3):
            resp = await client.chat.completions.create(
                model=settings.LLM_MODEL,
                messages=messages,
                tools=TOOL_DEFINITIONS,
                tool_choice="auto",
                temperature=0.1,
            )
            msg = resp.choices[0].message
            if not msg.tool_calls:
                answer = msg.content or _deterministic_fallback(order_data, rider_data, delay_reason)
                return {
                    "order_id": body.order_id,
                    "answer": answer,
                    "delay_reason": delay_reason,
                    "source": "llm",
                    "tools_used": tools_used,
                }

            messages.append(msg.model_dump(exclude_none=True))
            for tc in msg.tool_calls:
                fn_name = tc.function.name
                try:
                    fn_args = json.loads(tc.function.arguments or "{}")
                except Exception:
                    fn_args = {"order_id": body.order_id}
                tools_used.append(fn_name)
                tool_result = await _run_tool(fn_name, fn_args)
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "content": json.dumps(tool_result),
                    }
                )

        # If model kept calling tools without final text, fall back cleanly
        return {
            "order_id": body.order_id,
            "answer": _deterministic_fallback(order_data, rider_data, delay_reason),
            "delay_reason": delay_reason,
            "source": "fallback",
            "tools_used": tools_used,
        }
    except Exception as exc:
        logger.warning("LLM support call failed (%s), using deterministic fallback", exc)
        return {
            "order_id": body.order_id,
            "answer": _deterministic_fallback(order_data, rider_data, delay_reason),
            "delay_reason": delay_reason,
            "source": "fallback",
            "tools_used": tools_used or ["get_order_details", "get_rider_location_and_eta"],
        }
