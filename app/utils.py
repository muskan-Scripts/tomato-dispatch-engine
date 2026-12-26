import json
import math
from typing import Any, Optional

from app.config import get_settings


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Calculate great-circle distance in kilometers between two coordinates."""
    r = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)

    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return r * c


def estimate_eta_minutes(
    from_lat: Optional[float],
    from_lng: Optional[float],
    to_lat: Optional[float],
    to_lng: Optional[float],
    speed_kmh: Optional[float] = None,
) -> Optional[float]:
    if None in (from_lat, from_lng, to_lat, to_lng):
        return None
    if speed_kmh is None:
        speed_kmh = get_settings().AVG_CITY_SPEED_KMH
    distance_km = haversine_km(from_lat, from_lng, to_lat, to_lng)
    if speed_kmh <= 0:
        return None
    eta_min = (distance_km / speed_kmh) * 60.0
    return round(eta_min, 1)


async def publish_tracking_event(redis_client: Any, order_id: str, payload: dict[str, Any]) -> None:
    channel = f"order:track:{order_id}"
    try:
        await redis_client.publish(channel, json.dumps(payload))
    except Exception:
        # Don't fail primary HTTP/worker transactions if Pub/Sub transiently fails
        pass
