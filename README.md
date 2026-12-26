# Tomato Live

Production-grade food delivery order dispatch and live tracking backend engineered in Go (standard-library `net/http`, modular monolith) for **50,000 orders/day in a single city**.

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider] --> API["HTTP API (net/http ServeMux)"]
    API --> PG[(PostgreSQL 16)]
    API --> RD["Redis 7 (GEO, TTL, Queue, Pub/Sub)"]
    RD --> W["Async Dispatch Worker + 30s Offer Reaper"]
    W --> PG
    RD --> SSE["SSE Tracking Gateway (/api/orders/:id/track)"]
    SSE --> C
```

## Key Guarantees
- **Zero double-assignment:** conditional `UPDATE ... WHERE`, `FOR UPDATE` row locks, and partial unique indexes on `dispatch_offers` (`WHERE status = 'PENDING'` and `WHERE status = 'ACCEPTED'`).
- **Zero capacity overflow:** global lock order (`riders -> dispatch_offers -> orders`), `active_orders < capacity` guard, and DB `CHECK (active_orders <= capacity)`.
- **Strict idempotency & legal FSM:** `Idempotency-Key` replay ledger, raw-body HMAC-SHA256 webhook verification with timestamp freshness and `processed_webhooks` dedup, payment-success gate before `ACCEPTED`, and explicit transition matrix.
- **Realtime tracking at 5s GPS ping rate:** rider pings write to Redis (`GEO` + 60s heartbeat TTL + Pub/Sub), never hitting Postgres on every ping; silent idle riders flip `OFFLINE` automatically.

## Quickstart

1. **Copy env config**
   ```bash
   cp .env.example .env
   ```
   Defaults use `WEBHOOK_SECRET=whsec_aiopen_r2_test` and `ENABLE_EVAL_HOOKS=true`. Adjust `POSTGRES_PORT`, `REDIS_PORT`, and `PORT` if `5432`/`6379`/`8080` are already bound locally.

2. **Start PostgreSQL 16 and Redis 7**
   ```bash
   docker compose up -d
   ```

3. **Apply & verify SQL migrations**
   ```bash
   go run ./cmd/migrate up
   go run ./cmd/migrate verify
   ```
   *(Migrations `001_init.sql` and `002_surge_and_batching.sql` are idempotent.)*

4. **Run the API**
   ```bash
   go run ./cmd/api
   ```

5. **Verify health & docs**
   - Health: `GET http://localhost:8080/health` (returns Postgres + Redis status)
   - OpenAPI UI: `GET http://localhost:8080/docs`
   - Raw OpenAPI YAML: `GET http://localhost:8080/docs/openapi.yaml`

## API Endpoints

| Method & Path | Auth | Notes |
| --- | --- | --- |
| `GET /health` | None | Postgres + Redis health (`200` / `503`). |
| `GET /docs`, `GET /docs/openapi.yaml` | None | Embedded Swagger UI + raw OpenAPI 3.0.3 YAML. |
| `POST /api/auth/register`, `POST /api/auth/login` | None | HS256 JWT auth (rate-limited per IP). |
| `POST /api/eval/actors` | Env-gated | Requires `ENABLE_EVAL_HOOKS=true`. Seeds riders, restaurants (+ menu), and customers. |
| `GET /api/restaurants`, `GET /api/restaurants/:id/menu` | None | Catalog reads. |
| `POST /api/restaurants`, `POST /api/restaurants/:id/menu` | `restaurant` / `admin` | Catalog writes. |
| `POST /api/orders` | `customer` | Requires `Idempotency-Key` header. Order JSON includes `id`, `status`, `total_paise`, and `total` (integer paise). |
| `GET /api/orders/:id`, `GET /api/orders/:id/history` | Owner / `admin` | Order details + chronological audit log. |
| `POST /api/orders/:id/status` | Role-checked | Validated FSM. `PLACED -> ACCEPTED` requires `payments.status = 'SUCCEEDED'` (`409 PAYMENT_REQUIRED` otherwise). `READY` pushes to Redis dispatch queue. |
| `PATCH /api/riders/:id/status` | `rider` / `admin` | Toggle `OFFLINE` / `AVAILABLE` / `BUSY`. |
| `POST /api/riders/:id/location` | `rider` | 5s GPS ping into Redis (`riders:geo`, `rider:alive:<id>` 60s TTL, `rider:pos:<id>`). |
| `GET /api/riders/:id/offers` | `rider` / `admin` | Returns `{"offers": [{"offer_id", "order_id", ...}]}` with optional `surge_multiplier` and `detour_km`. |
| `POST /api/riders/:id/offers/:offerId/accept` | `rider` | Atomic assignment transaction (`riders -> dispatch_offers -> orders`). Sets shared `batch_id` on batched 2nd orders. |
| `POST /api/riders/:id/offers/:offerId/reject` | `rider` | Marks offer `REJECTED` and re-queues the order immediately. |
| `GET /api/orders/:id/track` | Owner / `admin` | Realtime Server-Sent Events (SSE) stream with live coordinates and Haversine ETA. |
| `POST /api/payments/webhook` | HMAC `X-Signature` | Raw-body `t=<unix>,v1=<hex HMAC-SHA256(WEBHOOK_SECRET, "<t>.<raw body>")>`. Exempt from JWT and rate limiting. |
| `POST /api/support/ask` | Owner / `admin` | Read-only tool-grounded AI support + deterministic delay classifier (falls back gracefully when `LLM_API_KEY` is unset). |
| `GET /api/ops/surge?lat=&lng=&radius_km=` | `admin` | Live zone demand/supply ratio, surge multiplier, effective search radius, and retry backoff. |

## Realtime Tracking Channel (SSE)

Subscribe to live order updates over HTTP **Server-Sent Events** at:

```http
GET /api/orders/{id}/track
Authorization: Bearer <customer|restaurant|rider|admin JWT>
```

Example:
```bash
curl -N -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/orders/$ORDER_ID/track
```

Stream format (`Content-Type: text/event-stream`):
- **`event: snapshot`** — sent immediately after subscription with current order status, latest rider coordinates (if assigned), `distance_km`, and `eta_seconds`.
- **`event: update`** — pushed in realtime whenever the order changes status or the assigned rider sends a GPS ping.
- **`: keepalive`** — SSE comment frame sent every 15 seconds so proxies keep the stream open.

Example event payload:
```json
{
  "order_id": "550e8400-e29b-41d4-a716-446655440000",
  "rider_id": "660e8400-e29b-41d4-a716-446655440000",
  "status": "PICKED_UP",
  "lat": 12.9742,
  "lng": 77.5968,
  "distance_km": 1.42,
  "eta_seconds": 233,
  "updated_at": "2026-12-25T10:15:05Z"
}
```

Authorization failures (`401`/`403`/`404`) return standard JSON error envelopes **before** SSE headers are written.

## Bonus Features
- **Rate limiting (`RATE_LIMIT_ENABLED=true`):** Atomic Redis Lua fixed-window limiter with `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` headers on `429 RATE_LIMITED`. Fails open on transient Redis errors. `/health`, `/docs`, and `/api/payments/webhook` are exempt.
- **Surge-aware assignment:** Deterministic `demand / max(supply, 1)` zone ratio (`~2.2 km` grid cells) scales multiplier (`1.0x`, `1.25x`, `1.5x`, `2.0x`), widens starting search radius (`3 km -> 5 km -> 7 km`), shortens retry backoff (`5s -> 3s -> 2s`), and shifts scoring toward idle riders during spikes.
- **Route-aware 2-order batching (`ENABLE_BATCHING=true`):** Riders with `capacity >= 2` holding 1 `ASSIGNED` order can receive a 2nd order only when pickup distance (`<= 1.5 km`), extra distance for the first customer (`<= 2.0 km`), and extra ETA (`<= 600s`) all pass Haversine checks. Both orders share `orders.batch_id` upon atomic accept.

## Testing & Load Simulator

```bash
# Static checks & unit tests
go build ./...
go vet ./...
go test -race ./...

# Full integration tests (requires running Postgres + Redis)
go test -tags=integration -race ./...

# k6 load test: 100 riders (5s pings) + 300 orders over 2m + duplicate-accept races
BASE_URL=http://localhost:8080 WEBHOOK_SECRET=whsec_aiopen_r2_test k6 run tests/load/dispatch.js
psql "$DATABASE_URL" -f tests/load/verify_invariants.sql
```

## Test Logins / Seeding

No default user passwords are hardcoded in the repository. Create test accounts using either flow:

1. **Standard auth flow** (roles: `customer`, `restaurant`, `rider`; `admin` self-registration is blocked):
   ```bash
   curl -X POST http://localhost:8080/api/auth/register \
     -H "Content-Type: application/json" \
     -d '{"email":"demo.customer@example.com","password":"ChangeMe123!","name":"Demo Customer","role":"customer"}'

   curl -X POST http://localhost:8080/api/auth/login \
     -H "Content-Type: application/json" \
     -d '{"email":"demo.customer@example.com","password":"ChangeMe123!"}'
   ```
2. **Bulk actor seeding** (when `ENABLE_EVAL_HOOKS=true`; provisions riders, restaurants with a default menu item, customers, Redis presence keys, and signed JWTs in one call):
   ```bash
   curl -X POST http://localhost:8080/api/eval/actors \
     -H "Content-Type: application/json" \
     -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}'
   ```

## AI Usage Log

- **Tools used:** Antigravity (AI coding assistant) for incremental architecture planning, Go/SQL implementation scaffolding (M1–M7), OpenAPI spec drafting, AWS EC2 deployment templates, and `WALKTHROUGH.md` / `ARCHITECTURE.md` documentation.
- **Human verification & review:** All SQL schemas, global row-lock ordering (`riders -> dispatch_offers -> orders -> payments`), idempotency/webhook signature verification, Redis presence pipelines, OpenAPI YAML parsing, and race-enabled Go tests (`go build ./...`, `go vet ./...`, `go test -race ./...`) were reviewed and audited prior to submission.

