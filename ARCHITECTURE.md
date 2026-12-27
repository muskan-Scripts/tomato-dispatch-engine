# Tomato Live — Architecture

## System Overview

Tomato Live runs as a single deployable async FastAPI process that hosts both the HTTP/SSE API and background `asyncio` workers started inside the FastAPI `lifespan`:

1. **Dispatch Queue Consumers** (`DISPATCH_WORKERS = 8` concurrent workers calling `BLPOP dispatch:queue`)
2. **Offer Expiry Sweeper** (runs every 2 seconds to expire offers older than 30s and re-queue unassigned `READY` orders)

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider] --> API[FastAPI Process]
    PG_WH[Payment Provider Webhook] --> API

    subgraph Workers["Background Async Workers (lifespan)"]
        DC["8x Dispatch Consumers"]
        SW[Offer Expiry Sweeper]
    end

    API -->|"Orders, Events, Offers, Idempotency"| PG[(Neon PostgreSQL)]
    API -->|"GEOADD, SETEX, Pub/Sub, RPUSH"| RD[(Upstash Redis)]
    DC -->|"BLPOP dispatch:queue / GEOSEARCH + MGET"| RD
    DC -->|"FOR UPDATE SKIP LOCKED + Create Offer"| PG
    SW -->|"Expire & Re-queue"| PG
    SW -->|"RPUSH dispatch:queue"| RD
    API -->|"Tool-calling Support"| LLM[Groq / OpenAI-compatible LLM]
    RD -->|"order:track:{order_id} SSE"| C
```

## Database Schema (PostgreSQL)

- **`users`**: Stores customers, restaurants (`lat`, `lng`), riders (`capacity`, `active_orders`), and admins.
- **`orders`**: Authoritative order state (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, or `CANCELLED`), `payment_status`, `total`, `items`, and delivery coordinates.
- **`order_events`**: Append-only audit log of every status transition, payment confirmation, and rider assignment.
- **`offers`**: Time-bounded rider dispatch offers (`PENDING`, `ACCEPTED`, `DECLINED`, `EXPIRED`) with composite indexes on `(status, expires_at)` and `(rider_id, status)`.
- **`idempotency_keys`**: Stores original HTTP status and JSON response keyed by `orders:{user_id}:{Idempotency-Key}`.
- **`webhook_events`**: Unique primary key on `event.id` to guarantee idempotent webhook processing.

## Key Engineering Guarantees

### 1. Preventing Double Assignment & Load Spreading
- **Pending-Offer Capacity Accounting**: During dispatch, candidate riders are filtered using `active_orders + active_pending_offers < capacity` (via a single SQL aggregation subquery) and ordered by lowest current load within distance order, preventing offers from piling onto the same nearest riders.
- **Concurrent Worker Locking**: Each of the 8 dispatch workers acquires a candidate rider row using `SELECT ... FOR UPDATE SKIP LOCKED` and re-verifies live pending offer count under lock before inserting an `Offer`. If all eligible riders are momentarily locked, the order is re-queued.
- **Deterministic Accept Locking**: When multiple riders race to accept offers for the same order, `POST /api/riders/:id/offers/:offerId/accept` opens a single PostgreSQL transaction and acquires `SELECT ... FOR UPDATE` locks in strict deterministic order (`orders -> users -> offers`) to prevent deadlocks. Inside the lock it validates:
  1. `offer.rider_id == rider_id` and `offer.status == "PENDING"`
  2. `offer.expires_at >= now()`
  3. `order.rider_id IS NULL`
  4. `rider.active_orders < rider.capacity`
- Only then does it atomically set `offer.status = "ACCEPTED"`, `order.rider_id = rider_id`, increment `rider.active_orders`, and expire competing `PENDING` offers for that order. Exactly one request commits with HTTP `200`; losers receive HTTP `409 Conflict`.

### 2. Handling Post-Timeout & Full-Rider Offer Acceptance
- **Background Sweeper**: Every 2 seconds, `sweep_expired_offers()` marks `PENDING` offers with `expires_at < now()` as `EXPIRED` and re-pushes unassigned `READY` orders to `dispatch:queue`.
- **Immediate Expire & Re-queue on `409`**: If a rider calls `/accept` and hits `409 OFFER_EXPIRED` or `409 RIDER_AT_CAPACITY`, the handler immediately marks the offer `EXPIRED`, commits, and re-pushes `order.id` to `dispatch:queue` (when `order.status == "READY"` and `order.rider_id IS NULL`) instead of waiting 30 seconds for the sweeper.

### 3. Scaling Location Writes (50,000 Orders/Day)
- High-frequency rider GPS pings (`POST /api/riders/:id/location`) **never write to PostgreSQL**.
- Coordinates are stored in Redis via a pipelined `GEOADD riders:geo lng lat rider_id` + `SETEX rider:online:{rider_id} 60 "1"`.
- During dispatch, candidate riders returned by `GEOSEARCH` are filtered for online presence in a single round-trip using Redis `MGET`.
- For riders with active orders, live coordinates and Haversine ETAs (25 km/h city speed) are fanned out via Redis Pub/Sub (`order:track:{order_id}`) directly to connected SSE clients.

### 4. Redis Fixed-Window Rate Limiting (Bonus)
- Implemented in `app/rate_limit.py` using the existing async Upstash Redis client (`INCR` + `EXPIRE` in a single pipeline round-trip per fixed time bucket).
- Applied **only** to abusive/cost-sensitive endpoints:
  - `POST /api/support/ask`: **20 requests / 60s** per authenticated user ID (or client IP fallback via `X-Forwarded-For`).
  - `POST /api/orders`: **60 requests / 60s** per `customer_id`.
- Excluded from rate limiting: `/api/eval/actors`, `/api/riders/*`, `/api/orders/*/status`, `/api/orders/*/track`, and `/api/payments/webhook` so high-volume dispatch and load tests are never throttled.
- Always attaches `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset` headers and returns `429 Too Many Requests` (`RATE_LIMIT_EXCEEDED`) in the standard error envelope when exceeded.
- **Fail-open**: If Redis errors or times out, the limiter logs a warning and allows the request through rather than causing an API outage.

## Trade-offs

- **Single process vs. separate worker service**: Running the 8 dispatch consumers and expiry sweeper inside FastAPI's `lifespan` fits a single free-tier Render instance while decoupling dispatch latency from HTTP requests via Redis queues.
- **Haversine ETA vs. routing API**: Haversine at 25 km/h removes external API cost/rate limits and keeps location fan-out sub-millisecond.
- **SSE vs. WebSockets**: SSE is unidirectional, natively reconnects in browsers, works cleanly over HTTP/2 proxies like Render with `: keepalive` comments, and fits live order tracking directly.
