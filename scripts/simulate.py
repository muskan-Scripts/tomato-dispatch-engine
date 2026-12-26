"""Load and invariant simulator for Tomato Live.

Usage:
    python scripts/simulate.py --base-url http://127.0.0.1:8000 --riders 100 --orders 200
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import time
import uuid

import httpx


def sign_webhook(body_bytes: bytes, secret: str) -> str:
    ts = int(time.time())
    payload = f"{ts}.".encode("utf-8") + body_bytes
    sig = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


async def run_simulation(base_url: str, num_riders: int, num_orders: int, webhook_secret: str):
    center_lat, center_lng = 28.6139, 77.2090
    limits = httpx.Limits(max_connections=60, max_keepalive_connections=30)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        print(f"Creating {num_riders} riders, 5 restaurants, 20 customers via /api/eval/actors...")
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": 5,
                "customers": 20,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": 2,
            },
        )
        resp.raise_for_status()
        actors = resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        stop_event = asyncio.Event()
        ping_sem = asyncio.Semaphore(15)

        async def ping_rider(r: dict):
            lat = center_lat + random.uniform(-0.02, 0.02)
            lng = center_lng + random.uniform(-0.02, 0.02)
            async with ping_sem:
                try:
                    await client.post(
                        f"/api/riders/{r['id']}/location",
                        json={"lat": lat, "lng": lng},
                        headers={"Authorization": f"Bearer {r['token']}"},
                    )
                except Exception:
                    pass

        async def move_riders_loop():
            while not stop_event.is_set():
                await asyncio.gather(*(ping_rider(r) for r in riders))
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=8.0)
                except asyncio.TimeoutError:
                    pass

        # Start rider heartbeat pings BEFORE creating orders so none hit the 60s offline TTL
        mover_task = asyncio.create_task(move_riders_loop())
        await asyncio.sleep(0.2)

        assigned_orders: dict[str, str] = {}
        rider_counts: dict[str, int] = {r["id"]: 0 for r in riders}
        double_assignments = 0
        capacity_overflows = 0
        stats_lock = asyncio.Lock()

        order_sem = asyncio.Semaphore(20)
        created_count = 0

        async def place_and_ready_order(idx: int):
            nonlocal created_count
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            async with order_sem:
                r = await client.post(
                    "/api/orders",
                    json={"restaurant_id": rest["id"], "total": round(random.uniform(150, 800), 2)},
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": f"sim-{idx}-{uuid.uuid4().hex[:8]}",
                    },
                )
                r.raise_for_status()
                order_json = r.json()
                oid = order_json["id"]

                wh_body = json.dumps(
                    {
                        "id": f"sim_evt_{uuid.uuid4().hex}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": order_json["total"]},
                    }
                ).encode("utf-8")
                wr = await client.post(
                    "/api/payments/webhook",
                    content=wh_body,
                    headers={
                        "X-Signature": sign_webhook(wh_body, webhook_secret),
                        "Content-Type": "application/json",
                    },
                )
                wr.raise_for_status()

                rest_headers = {"Authorization": f"Bearer {rest['token']}"}
                ar = await client.post(
                    f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=rest_headers
                )
                ar.raise_for_status()
                rr = await client.post(
                    f"/api/orders/{oid}/status", json={"status": "READY"}, headers=rest_headers
                )
                rr.raise_for_status()

                created_count += 1
                if created_count % 50 == 0 or created_count == num_orders:
                    print(f"  Created & marked READY: {created_count}/{num_orders}")
                return oid

        poll_sem = asyncio.Semaphore(20)

        async def poll_and_accept_rider(r: dict):
            nonlocal double_assignments, capacity_overflows
            if rider_counts[r["id"]] >= r["capacity"]:
                return
            async with poll_sem:
                try:
                    offers_resp = await client.get(
                        f"/api/riders/{r['id']}/offers",
                        headers={"Authorization": f"Bearer {r['token']}"},
                    )
                except Exception:
                    return
                if offers_resp.status_code != 200:
                    return
                offers = offers_resp.json().get("offers", [])
                for off in offers:
                    try:
                        acc = await client.post(
                            f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept",
                            headers={"Authorization": f"Bearer {r['token']}"},
                        )
                    except Exception:
                        continue
                    if acc.status_code == 200:
                        oid = off["order_id"]
                        async with stats_lock:
                            if oid in assigned_orders:
                                double_assignments += 1
                            assigned_orders[oid] = r["id"]
                            rider_counts[r["id"]] += 1
                            if rider_counts[r["id"]] > r["capacity"]:
                                capacity_overflows += 1

        print(f"Creating, paying, and marking READY {num_orders} orders concurrently...")
        t_start = time.time()
        all_ready = asyncio.Event()

        async def continuous_poll_loop():
            last_reported = -1
            while len(assigned_orders) < num_orders:
                await asyncio.gather(*(poll_and_accept_rider(r) for r in riders))
                if len(assigned_orders) != last_reported:
                    last_reported = len(assigned_orders)
                    print(
                        f"  Assigned: {len(assigned_orders)}/{num_orders} "
                        f"(elapsed: {time.time() - t_start:.1f}s)"
                    )
                if all_ready.is_set() and (time.time() - ready_finished_at) >= 60.0:
                    break
                if len(assigned_orders) < num_orders:
                    await asyncio.sleep(0.5)

        ready_finished_at = time.time()
        poll_task = asyncio.create_task(continuous_poll_loop())
        await asyncio.gather(*(place_and_ready_order(i) for i in range(num_orders)))
        ready_finished_at = time.time()
        all_ready.set()
        print(f"All {num_orders} orders READY in {ready_finished_at - t_start:.1f}s.")

        print("Waiting for remaining offers to be accepted (up to 60s)...")
        await poll_task

        stop_event.set()
        await mover_task

        print("\n=== SIMULATION SUMMARY ===")
        print(f"Orders created:      {num_orders}")
        print(f"Orders assigned:     {len(assigned_orders)}")
        print(f"Double assignments:  {double_assignments}")
        print(f"Capacity overflows:  {capacity_overflows}")
        print(f"Total elapsed:       {time.time() - t_start:.1f}s")
        assert double_assignments == 0, "Double assignment detected!"
        assert capacity_overflows == 0, "Rider capacity overflow detected!"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--webhook-secret", default=os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test"))
    args = parser.parse_args()
    asyncio.run(run_simulation(args.base_url, args.riders, args.orders, args.webhook_secret))
