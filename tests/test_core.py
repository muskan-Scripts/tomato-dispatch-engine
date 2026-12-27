import asyncio
import hashlib
import hmac
import json
import time
import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.database import close_db, init_db
from app.main import app
from app.redis_client import close_redis, init_redis


def sign_webhook(body_bytes: bytes, secret: str, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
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


@pytest.mark.asyncio
async def test_health_and_eval_actors(client: AsyncClient):
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"

    actors_resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 28.6139, "lng": 77.2090},
            "rider_capacity": 2,
        },
    )
    assert actors_resp.status_code == 200
    data = actors_resp.json()
    assert len(data["riders"]) == 1
    assert len(data["restaurants"]) == 1
    assert len(data["customers"]) == 1
    assert data["riders"][0]["capacity"] == 2
    assert "token" in data["riders"][0]


@pytest.mark.asyncio
async def test_idempotent_order_creation_and_state_machine(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()

    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    idem_key = f"idem-{uuid.uuid4()}"

    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Masala Dosa", "price": 120, "qty": 2}],
    }
    headers = {"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key}

    r1 = await client.post("/api/orders", json=payload, headers=headers)
    assert r1.status_code == 201
    o1 = r1.json()
    assert o1["status"] == "PLACED"
    assert o1["payment_status"] == "PENDING"
    assert o1["total"] == 240.0

    # Reuse same Idempotency-Key -> exact same order, no duplicate
    r2 = await client.post("/api/orders", json=payload, headers=headers)
    assert r2.status_code == 201
    o2 = r2.json()
    assert o2["id"] == o1["id"]

    # Illegal transition: PLACED -> ACCEPTED before payment succeeds
    rest_headers = {"Authorization": f"Bearer {rest['token']}"}
    bad_accept = await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "ACCEPTED"},
        headers=rest_headers,
    )
    assert bad_accept.status_code == 409
    assert bad_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Illegal transition: PLACED -> DELIVERED
    bad_skip = await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "DELIVERED"},
        headers=rest_headers,
    )
    assert bad_skip.status_code == 409
    assert bad_skip.json()["error"]["code"] == "ILLEGAL_TRANSITION"

    # Pay via signed webhook
    settings = get_settings()
    event_id = f"evt_{uuid.uuid4().hex}"
    wh_body = json.dumps(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": o1["id"], "amount": 240.0},
        }
    ).encode("utf-8")

    # Missing signature -> 401
    r_missing = await client.post("/api/payments/webhook", content=wh_body)
    assert r_missing.status_code == 401

    # Forged signature -> 401
    r_forged = await client.post(
        "/api/payments/webhook",
        content=wh_body,
        headers={"X-Signature": f"t={int(time.time())},v1=deadbeef"},
    )
    assert r_forged.status_code == 401

    # Expired timestamp -> 401
    old_ts = int(time.time()) - 600
    r_expired = await client.post(
        "/api/payments/webhook",
        content=wh_body,
        headers={"X-Signature": sign_webhook(wh_body, settings.WEBHOOK_SECRET, old_ts)},
    )
    assert r_expired.status_code == 401

    # Valid signature -> 200
    valid_sig = sign_webhook(wh_body, settings.WEBHOOK_SECRET)
    r_ok = await client.post(
        "/api/payments/webhook",
        content=wh_body,
        headers={"X-Signature": valid_sig, "Content-Type": "application/json"},
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["status"] == "processed"

    # Replay same event.id -> 200 idempotent
    r_replay = await client.post(
        "/api/payments/webhook",
        content=wh_body,
        headers={"X-Signature": valid_sig, "Content-Type": "application/json"},
    )
    assert r_replay.status_code == 200
    assert r_replay.json()["status"] == "already_processed"

    # Now PLACED -> ACCEPTED succeeds
    ok_accept = await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "ACCEPTED"},
        headers=rest_headers,
    )
    assert ok_accept.status_code == 200
    assert ok_accept.json()["status"] == "ACCEPTED"

    # ACCEPTED -> READY succeeds and queues dispatch
    ok_ready = await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "READY"},
        headers=rest_headers,
    )
    assert ok_ready.status_code == 200
    assert ok_ready.json()["status"] == "READY"

    # GET order verifies fields
    got = await client.get(f"/api/orders/{o1['id']}", headers=headers)
    assert got.status_code == 200
    assert got.json()["id"] == o1["id"]
    assert got.json()["status"] == "READY"
    assert got.json()["total"] == 240.0


@pytest.mark.asyncio
async def test_rider_location_and_support_endpoint(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 19.0760, "lng": 72.8777},
                "rider_capacity": 2,
            },
        )
    ).json()

    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Update rider location
    loc_resp = await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 19.0765, "lng": 72.8780},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert loc_resp.status_code == 200

    # Create order and ask support
    order_resp = await client.post(
        "/api/orders",
        json={"restaurant_id": rest["id"], "total": 199.0},
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"sup-{uuid.uuid4()}",
        },
    )
    assert order_resp.status_code == 201
    oid = order_resp.json()["id"]

    sup_resp = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "What is the status of my order?"},
    )
    assert sup_resp.status_code == 200
    sup_data = sup_resp.json()
    assert sup_data["order_id"] == oid
    assert sup_data["delay_reason"] == "PAYMENT_PENDING"
    assert isinstance(sup_data["answer"], str) and len(sup_data["answer"]) > 5


@pytest.mark.asyncio
async def test_support_ask_rate_limiting(client: AsyncClient):
    """Exceeding 20 req/60s on /api/support/ask returns 429 with rate-limit headers."""
    test_ip = f"198.51.100.{uuid.uuid4().int % 200 + 1}-{uuid.uuid4().hex[:6]}"
    headers = {"X-Forwarded-For": test_ip}
    payload = {"order_id": "nonexistent-rate-limit-check", "question": "ping"}

    for i in range(20):
        resp = await client.post("/api/support/ask", json=payload, headers=headers)
        assert resp.status_code == 404
        assert resp.headers.get("X-RateLimit-Limit") == "20"
        assert resp.headers.get("X-RateLimit-Remaining") == str(19 - i)
        assert int(resp.headers.get("X-RateLimit-Reset", "0")) > 0

    blocked = await client.post("/api/support/ask", json=payload, headers=headers)
    assert blocked.status_code == 429
    assert blocked.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"
    assert blocked.headers.get("X-RateLimit-Limit") == "20"
    assert blocked.headers.get("X-RateLimit-Remaining") == "0"
    assert int(blocked.headers.get("X-RateLimit-Reset", "0")) > 0
