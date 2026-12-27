# Tomato Live

Production-grade food delivery order dispatch and live tracking backend designed for 50,000 orders/day on free-tier infrastructure (**Neon PostgreSQL**, **Upstash Redis**, **Groq LLM API**, and **Render**).

## Quick Start

1. **Create and activate a virtual environment (Python 3.11+)**
   ```bash
   python3.12 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Configure environment variables**
   Copy `.env.example` to `.env` and fill in your credentials:
   ```bash
   cp .env.example .env
   ```

   Required variables:
   - `DATABASE_URL` — Neon PostgreSQL connection string (`postgresql+asyncpg://...`)
   - `REDIS_URL` — Upstash Redis TLS URL (`rediss://...`)
   - `LLM_API_KEY` — Groq or Gemini OpenAI-compatible API key
   - `LLM_BASE_URL` — e.g. `https://api.groq.com/openai/v1`
   - `LLM_MODEL` — e.g. `llama-3.3-70b-versatile`
   - `JWT_SECRET` — Strong random secret for signing JWTs
   - `WEBHOOK_SECRET` — HMAC secret for payment webhooks (`whsec_aiopen_r2_test`)
   - `ENABLE_EVAL_HOOKS` — `true` to enable `/api/eval/actors`

3. **Run the API server**
   ```bash
   uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
   ```
   - Health check: `GET /health`
   - OpenAPI docs: `GET /docs`

4. **Run tests**
   ```bash
   pytest -v
   ```

5. **Run the load simulator**
   ```bash
   python scripts/simulate.py --base-url http://127.0.0.1:8000 --riders 100 --orders 200
   ```

## Test Login / Eval Actors Usage

When `ENABLE_EVAL_HOOKS=true`, bootstrap riders, restaurants, and customers in a single call:

```bash
curl -X POST http://127.0.0.1:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 2,
    "restaurants": 1,
    "customers": 1,
    "near": {"lat": 28.6139, "lng": 77.2090},
    "rider_capacity": 2
  }'
```

The response returns JWT `token` values for each actor, ready to use in `Authorization: Bearer <token>`.

## Feature Status Checklist

- [x] **M1** — Eval actors test hook (`POST /api/eval/actors`)
- [x] **M2** — Idempotent order creation & strict state machine (`POST /api/orders`, `GET /api/orders/:id`, `POST /api/orders/:id/status`)
- [x] **M3** — Redis GEO rider location pings & TTL presence (`POST /api/riders/:id/location`)
- [x] **M4** — Async dispatch queue consumer, 30s offer expiry sweeper, race-safe offer acceptance (`GET /api/riders/:id/offers`, `POST /api/riders/:id/offers/:offerId/accept`)
- [x] **M5** — Live tracking SSE stream with Haversine ETA (`GET /api/orders/:id/track`)
- [x] **M6** — Raw-body HMAC-SHA256 payment webhook with replay protection & idempotency (`POST /api/payments/webhook`)
- [x] **M7** — Tool-grounded AI support assistant with deterministic fallback (`POST /api/support/ask`)
- [x] **Bonus** — Redis fixed-window rate limiting on `POST /api/support/ask` (20 req/60s per user/IP) and `POST /api/orders` (60 req/60s per `customer_id`) with fail-open resilience and `X-RateLimit-*` headers
- [x] **G1** — Automated tests for core contract & 10-way parallel accept race (`tests/test_core.py`, `tests/test_dispatch_race.py`)
- [x] **G2** — Load & invariant simulator (`scripts/simulate.py`)
- [x] **Deploy** — One-click `render.yaml`

## Deployment (Render)

1. Push this repository to GitHub.
2. Create a new **Blueprint** on Render pointing to `render.yaml` (or a Web Service with start command `uvicorn app.main:app --host 0.0.0.0 --port $PORT`).
3. Set `DATABASE_URL`, `REDIS_URL`, and `LLM_API_KEY` in the Render environment dashboard.

## AI Usage Log

AI tools were used to accelerate FastAPI boilerplate, test scaffolding, and documentation drafts. Concurrency locking (`FOR UPDATE SKIP LOCKED` and deterministic `orders -> users -> offers` lock ordering), raw-body HMAC-SHA256 webhook verification, load-simulator debugging, and live environment verification were reviewed, tuned, and verified manually against Neon PostgreSQL, Upstash Redis, and the Groq API.
