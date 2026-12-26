import random
from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import create_access_token
from app.config import get_settings
from app.database import get_db
from app.errors import APIError
from app.models import User, new_id
from app.redis_client import get_redis

router = APIRouter(prefix="/api/eval", tags=["eval"])


class NearCoords(BaseModel):
    lat: float
    lng: float


class CreateActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: NearCoords
    rider_capacity: int = Field(default=2, ge=1, le=20)


@router.post("/actors")
async def create_eval_actors(
    body: CreateActorsRequest,
    db: AsyncSession = Depends(get_db),
):
    settings = get_settings()
    if not settings.ENABLE_EVAL_HOOKS:
        raise APIError(404, "NOT_FOUND", "Eval hooks are disabled")

    redis = get_redis()

    riders_out = []
    restaurants_out = []
    customers_out = []
    db_users: list[User] = []
    rider_coords: list[tuple[str, float, float]] = []

    for i in range(body.riders):
        rid = new_id()
        jitter_lat = body.near.lat + random.uniform(-0.005, 0.005)
        jitter_lng = body.near.lng + random.uniform(-0.005, 0.005)
        db_users.append(
            User(
                id=rid,
                role="rider",
                name=f"Eval Rider {i + 1}",
                capacity=body.rider_capacity,
                active_orders=0,
                lat=jitter_lat,
                lng=jitter_lng,
            )
        )
        token = create_access_token(rid, "rider")
        riders_out.append({"id": rid, "token": token, "capacity": body.rider_capacity})
        rider_coords.append((rid, jitter_lat, jitter_lng))

    for i in range(body.restaurants):
        rest_id = new_id()
        db_users.append(
            User(
                id=rest_id,
                role="restaurant",
                name=f"Eval Restaurant {i + 1}",
                lat=body.near.lat,
                lng=body.near.lng,
            )
        )
        token = create_access_token(rest_id, "restaurant")
        restaurants_out.append({"id": rest_id, "token": token})

    for i in range(body.customers):
        cust_id = new_id()
        db_users.append(
            User(
                id=cust_id,
                role="customer",
                name=f"Eval Customer {i + 1}",
                lat=body.near.lat,
                lng=body.near.lng,
            )
        )
        token = create_access_token(cust_id, "customer")
        customers_out.append({"id": cust_id, "token": token})

    if db_users:
        db.add_all(db_users)
        await db.commit()

    if rider_coords:
        pipe = redis.pipeline()
        for rid, lat, lng in rider_coords:
            pipe.geoadd("riders:geo", (float(lng), float(lat), rid))
            pipe.setex(f"rider:online:{rid}", settings.RIDER_ONLINE_TTL_SECONDS, "1")
        await pipe.execute()

    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }
