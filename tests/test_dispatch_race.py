import asyncio
import hashlib
import hmac
import json
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.database import AsyncSessionLocal, close_db, init_db
from app.main import app
from app.models import Offer, Order
from app.redis_client import close_redis, get_redis, init_redis
from app.workers.dispatcher import DISPATCH_QUEUE_KEY, dispatch_order


def sign_webhook(body_bytes: bytes, secret: str) -> str:
    ts = int(time.time())
    payload = f"{ts}.".encode("utf-8") + body_bytes
    sig = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client():
    await init_db()
    await init_redis()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    await close_redis()
    await close_db()


async def _create_ready_order(client: AsyncClient, cust: dict, rest: dict) -> str:
    settings = get_settings()
    r = await client.post(
        "/api/orders",
        json={"restaurant_id": rest["id"], "total": 350.0},
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"race-{uuid.uuid4()}",
        },
    )
    assert r.status_code == 201
    oid = r.json()["id"]

    wh_body = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": 350.0},
        }
    ).encode("utf-8")
    wh_r = await client.post(
        "/api/payments/webhook",
        content=wh_body,
        headers={
            "X-Signature": sign_webhook(wh_body, settings.WEBHOOK_SECRET),
            "Content-Type": "application/json",
        },
    )
    assert wh_r.status_code == 200

    rest_headers = {"Authorization": f"Bearer {rest['token']}"}
    assert (
        await client.post(
            f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=rest_headers
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{oid}/status", json={"status": "READY"}, headers=rest_headers
        )
    ).status_code == 200
    return oid


@pytest.mark.asyncio
async def test_ten_parallel_accepts_exactly_one_wins(client: AsyncClient):
    """10 riders race to accept offers for the same order -> exactly 1 succeeds."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 10,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 28.5355, "lng": 77.3910},
                "rider_capacity": 2,
            },
        )
    ).json()
    riders = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order_id = await _create_ready_order(client, cust, rest)

    # Create 10 live PENDING offers directly in DB to simulate simultaneous race
    now = datetime.now(timezone.utc)
    offer_pairs = []
    async with AsyncSessionLocal() as session:
        for r in riders:
            offer = Offer(
                order_id=order_id,
                rider_id=r["id"],
                status="PENDING",
                created_at=now,
                expires_at=now + timedelta(seconds=30),
            )
            session.add(offer)
            await session.flush()
            offer_pairs.append((r, offer.id))
        await session.commit()

    async def try_accept(rider: dict, offer_id: str) -> int:
        resp = await client.post(
            f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        return resp.status_code

    statuses = await asyncio.gather(
        *(try_accept(r, oid) for r, oid in offer_pairs)
    )

    successes = [s for s in statuses if s == 200]
    conflicts = [s for s in statuses if s == 409]
    assert len(successes) == 1, f"Expected exactly 1 winner, got {statuses}"
    assert len(conflicts) == 9, f"Expected 9 conflicts, got {statuses}"

    async with AsyncSessionLocal() as session:
        order = await session.get(Order, order_id)
        assert order is not None and order.rider_id is not None


@pytest.mark.asyncio
async def test_rider_capacity_enforcement(client: AsyncClient, monkeypatch):
    """A rider with capacity=1 cannot accept a second active order."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9352, "lng": 77.6245},
                "rider_capacity": 1,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order1 = await _create_ready_order(client, cust, rest)
    order2 = await _create_ready_order(client, cust, rest)

    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        o1 = Offer(
            order_id=order1,
            rider_id=rider["id"],
            status="PENDING",
            created_at=now,
            expires_at=now + timedelta(seconds=30),
        )
        o2 = Offer(
            order_id=order2,
            rider_id=rider["id"],
            status="PENDING",
            created_at=now,
            expires_at=now + timedelta(seconds=30),
        )
        session.add_all([o1, o2])
        await session.commit()
        o1_id, o2_id = o1.id, o2.id

    # Spy on Redis rpush so a live worker sharing the same Upstash queue can't flake this assertion
    real_redis = get_redis()
    pushed: list[tuple[str, tuple]] = []

    class _RedisSpy:
        async def rpush(self, key: str, *values):
            pushed.append((key, values))
            return await real_redis.rpush(key, *values)

        def __getattr__(self, name: str):
            return getattr(real_redis, name)

    monkeypatch.setattr("app.routes.riders.get_redis", lambda: _RedisSpy())

    headers = {"Authorization": f"Bearer {rider['token']}"}
    r1 = await client.post(f"/api/riders/{rider['id']}/offers/{o1_id}/accept", headers=headers)
    assert r1.status_code == 200

    r2 = await client.post(f"/api/riders/{rider['id']}/offers/{o2_id}/accept", headers=headers)
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "RIDER_AT_CAPACITY"

    # Offer should be immediately expired and order2 re-queued to dispatch:queue
    async with AsyncSessionLocal() as session:
        refreshed_o2 = await session.get(Offer, o2_id)
        assert refreshed_o2 is not None and refreshed_o2.status == "EXPIRED"

    assert any(key == DISPATCH_QUEUE_KEY and order2 in vals for key, vals in pushed)


@pytest.mark.asyncio
async def test_pending_offers_count_toward_rider_capacity(client: AsyncClient):
    """Dispatcher excludes riders whose active_orders + PENDING offers >= capacity."""
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 13.0827, "lng": 80.2707},
                "rider_capacity": 2,
            },
        )
    ).json()
    r1, r2 = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Place r1 closer than r2 to the restaurant
    await client.post(
        f"/api/riders/{r1['id']}/location",
        json={"lat": 13.0827, "lng": 80.2707},
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        json={"lat": 13.0840, "lng": 80.2720},
        headers={"Authorization": f"Bearer {r2['token']}"},
    )

    # Insert orders directly in DB as READY (without pushing to the shared queue)
    # so an external live worker sharing Upstash Redis cannot pre-consume order3.
    order1, order2, order3 = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        session.add_all(
            [
                Order(
                    id=oid,
                    customer_id=cust["id"],
                    restaurant_id=rest["id"],
                    status="READY",
                    payment_status="SUCCEEDED",
                    total=200.0,
                    delivery_lat=13.0827,
                    delivery_lng=80.2707,
                )
                for oid in (order1, order2, order3)
            ]
        )
        await session.flush()
        # Give r1 two active PENDING offers (filling capacity=2 before acceptance)
        session.add_all(
            [
                Offer(
                    order_id=order1,
                    rider_id=r1["id"],
                    status="PENDING",
                    created_at=now,
                    expires_at=now + timedelta(seconds=30),
                ),
                Offer(
                    order_id=order2,
                    rider_id=r1["id"],
                    status="PENDING",
                    created_at=now,
                    expires_at=now + timedelta(seconds=30),
                ),
            ]
        )
        await session.commit()

    offer3_id = await dispatch_order(order3)
    assert offer3_id is not None
    async with AsyncSessionLocal() as session:
        offer3 = await session.get(Offer, offer3_id)
        assert offer3 is not None
        assert offer3.rider_id != r1["id"], "Dispatcher piled a 3rd pending offer onto full rider r1!"
