# Tomato Live — Architecture

Tomato Live is a high-concurrency, API-only food delivery order dispatch and live tracking backend built as a **single-binary Go modular monolith** (stdlib `net/http` `ServeMux`) targeting **50,000 orders/day in a single city**.

PostgreSQL 16 is the **durable source of truth** (orders, menu, riders, dispatch offers, payments, idempotency keys, webhook deduplication, audit history). Redis 7 is the **ephemeral hot store, async queue, and Pub/Sub bus** (5s GPS `GEO` index, 60s heartbeat TTLs, FIFO dispatch queue + delayed retry ZSET, distributed rate limits, and realtime SSE fan-out).

---

## System Architecture

```mermaid
flowchart LR
    Clients["Clients (Customer / Restaurant / Rider / Ops)"] --> Caddy["Caddy 2 (TLS / HTTPS, flush_interval -1)"]
    Caddy --> API["Go HTTP API (net/http ServeMux)"]

    API -->|"ACID tx & row locks"| PG[(PostgreSQL 16)]
    API -->|"GEOADD, SET EX 60, HSET, LPUSH, Rate Limit Lua"| RD[(Redis 7 — noeviction)]

    RD -->|"BRPOP dispatch:queue & ZSET retries"| Worker["Dispatch Worker & 1s Offer Reaper"]
    Worker --> PG

    API -.->|"60s batched last_lat/lng flush"| Sync["Snapshot Sync & 15s Stale Rider Reaper"]
    Sync --> PG
    Sync --> RD

    RD -->|"Pub/Sub order:track:<order_id>"| SSE["SSE Tracking Gateway (GET /api/orders/:id/track)"]
    SSE --> Clients

    Webhook["Payment Provider"] -->|"HMAC-SHA256 raw body"| API
```

### Module Boundaries (`internal/`)
- `config`, `database`, `httputil`, `server` — env validation, tuned `pgxpool` + `go-redis` pools, standardized error envelope (`{"error":{"code","message","request_id"}}`), middleware (`requestID -> logging -> recover -> cors`), Redis Lua fixed-window rate limiter, embedded OpenAPI docs (`/docs`, `/docs/openapi.yaml`).
- `auth` (M1) — bcrypt passwords, HS256 JWT, RBAC middleware, env-gated `POST /api/eval/actors`.
- `orders` (M2) — catalog, server-priced idempotent `POST /api/orders`, explicit FSM (`POST /api/orders/:id/status`), payment-gated `PLACED -> ACCEPTED`, post-commit dispatch enqueue.
- `riders` (M3) — status toggles, 5s GPS pings exclusively into Redis, 60s Postgres snapshot flush, dual PG+Redis stale-rider auto-offline reaper.
- `dispatch` (M4) — async queue worker, 30s offer timeout reaper, surge-aware scoring, route-aware 2-order batching, atomic accept transaction.
- `tracking` (M5) — Redis Pub/Sub fan-out, Haversine ETA (default 22 km/h), long-lived SSE stream with `SetWriteDeadline(time.Time{})` and 15s keepalives.
- `payments` (M6) — raw-body HMAC-SHA256 verification (`hmac.Equal`), `-60s..300s` replay window, `processed_webhooks` dedup, exact integer `paise` check.
- `support` (M7) — RBAC-enforced read-only tool calls, deterministic `ClassifyDelay`, optional OpenAI-compatible tool-calling client with rule-based fallback.

### Graceful Shutdown (`cmd/api/main.go`)
On `SIGINT`/`SIGTERM`: cancel worker context (`StartSnapshotSync`, `StartStaleRiderReaper`, `StartWorker`, `StartReaper`) → `http.Server.Shutdown(15s)` → `wg.Wait()` → close Postgres pool → close Redis client.

---

## Core Data Model Summary

Full column-by-column definitions, constraints, and index rationales live in [Schema.md](Schema.md) and migrations [001_init.sql](migrations/001_init.sql) + [002_surge_and_batching.sql](migrations/002_surge_and_batching.sql).

| Table | Role | Key Constraints / Indexes |
| --- | --- | --- |
| `users` | Auth & RBAC actors (M1) | `UNIQUE (email)`, `uq_users_email_lower`, `role CHECK` |
| `restaurants` | Owners & pickup coords (M2/M4/M5) | WGS-84 range `CHECK`, `owner_id` FK |
| `menu_items` | Catalog priced in integer paise (M2) | `price_paise >= 0`, `(restaurant_id, is_available)` index |
| `riders` | Durable state & capacity backstop (M3/M4) | `UNIQUE (user_id)`, `CHECK (active_orders <= capacity)`, partial `idx_riders_available` |
| `orders` | Order lifecycle & stage timestamps (M2–M7) | Explicit `status CHECK`, integer `total_paise`, `batch_id` (M4 bonus), partial `idx_orders_rider_active` |
| `order_items` | Immutable purchase-time snapshots (M2) | `unit_price_paise >= 0`, `quantity > 0` |
| `order_status_history` | Append-only audit log (M2/M4/M6/M7) | `(order_id, created_at, id)` index, `actor_role` check |
| `dispatch_offers` | Async offer state machine (M4) | Partial UNIQUE `one_pending_per_order` & `one_accepted_per_order`, `idx_dispatch_offers_status_expires`, `surge_multiplier >= 1.0`, `detour_km >= 0` |
| `payments` | 1:1 payment ledger (M6) | `UNIQUE (order_id)`, `UNIQUE (provider_payment_id)`, `status CHECK` |
| `idempotency_keys` | Cached replay responses (M2) | `UNIQUE (idempotency_key, user_id, endpoint)`, `request_hash`, `expires_at` |
| `processed_webhooks` | Webhook dedup ledger (M6) | `event_id` PK, `payload_sha256`, `signature_timestamp` |

### Global Lock Order (Deadlock Prevention)
Every multi-row PostgreSQL transaction acquires locks strictly in this DAG order:

`riders` → `dispatch_offers` → `orders` → `payments`

This prevents AB-BA deadlocks across concurrent offer accepts, order cancellations, order deliveries, manual `PLACED -> ACCEPTED` transitions, and payment webhooks.

---

## Key Architectural Trade-Offs

### 1. Preventing Double Assignment & Capacity Overflow
- **Approach:** Dispatch never runs inside an HTTP handler. Marking an order `READY` commits first, then pushes `order_id` onto Redis `dispatch:queue` (`LPUSH`/`BRPOP`). The worker selects nearby alive riders via Redis `GEOSEARCH`, cross-checks Postgres (`status = 'AVAILABLE' AND active_orders < capacity`), and creates a `PENDING` offer. Acceptance (`internal/dispatch/service.go` `AcceptOffer`) runs one PostgreSQL transaction:
  1. `SELECT ... FROM riders WHERE id = $1 FOR UPDATE` — serializes all accepts for a rider and enforces `active_orders < capacity`.
  2. Conditional `UPDATE dispatch_offers SET status = 'ACCEPTED' ... WHERE id = $1 AND rider_id = $2 AND status = 'PENDING' AND expires_at > NOW()` (`RowsAffected() == 1`).
  3. Conditional `UPDATE orders SET rider_id = $1, status = 'ASSIGNED' ... WHERE id = $2 AND status = 'READY' AND rider_id IS NULL` (`RowsAffected() == 1`).
  4. Increment `riders.active_orders` (flip to `BUSY` at capacity) and append `order_status_history`.
- **Database backstops:** Partial unique indexes (`uq_dispatch_offers_one_pending_per_order`, `uq_dispatch_offers_one_accepted_per_order`) and `chk_riders_capacity (active_orders <= capacity)` guarantee invariants even under bugs or parallel workers.
- **Trade-off:** Using Redis `LPUSH` post-commit keeps the HTTP path simple and fast, with a narrow crash window between commit and `LPUSH`. In higher-SLA deployments, a transactional outbox table polled into Redis would close that gap at the cost of extra table writes and polling latency.

### 2. Handling the 30-Second Offer Timeout & Late Accepts
- **Approach:** Both offer creation (`NOW() + 30s`), accept checks (`expires_at > NOW()`), and the 1-second expiry reaper (`expires_at <= NOW()`) rely strictly on **PostgreSQL `NOW()`** as a single shared clock.
  - Even if a rider accepts at `t = 30.05s` before the next reaper tick, the accept query returns 0 rows and fails cleanly with `409 OFFER_EXPIRED_OR_CLAIMED`.
  - The reaper (`internal/dispatch/worker.go` `ReapExpiredOnce`) uses `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 50` so it never blocks behind an in-flight accept transaction, marks overdue offers `EXPIRED`, commits, and re-queues the affected orders onto `dispatch:queue` while excluding riders with prior `REJECTED`/`EXPIRED` offers.
- **Trade-off:** Reaping every 1s adds minor periodic DB polling and up to ~1s delay before re-dispatching an ignored offer, in exchange for zero lock contention and deterministic horizontal scalability across multiple reaper instances.

### 3. Scaling High-Frequency (5-Second) Rider Location Writes
- **Approach:** At thousands of online riders pinging every 5 seconds, writing every GPS update to PostgreSQL would hammer disk WAL, indexes, and MVCC vacuuming. Instead, `POST /api/riders/:id/location` (`internal/riders/store.go` `SaveLocation`) executes a **single-roundtrip Redis pipeline**:
  - `GEOADD riders:geo <lng> <lat> <rider_id>` (live spatial search)
  - `SET rider:alive:<id> 1 EX 60` (presence heartbeat TTL)
  - `HSET rider:pos:<id> ...` + `EXPIRE 120` (latest telemetry for SSE snapshots and support tools)
  - Rider ownership (`rider:owner:<id>`) and active order IDs (`rider:active_orders:<id>` + warm sentinel) are cached in Redis so steady-state pings avoid Postgres reads and writes.
  - Live movement fans out via Redis Pub/Sub (`order:track:<order_id>`) directly to SSE connections across horizontally scaled API nodes (instead of an in-memory map of channels tied to one process).
  - Background durability: `StartSnapshotSync` flushes dirty coordinates from memory to Postgres every 60s (at most 1 write/min/rider), and `StartStaleRiderReaper` runs every 15s flipping idle `AVAILABLE` (`active_orders = 0`) riders `OFFLINE` only when **both** Postgres `last_seen_at < NOW() - 60s` **and** Redis `rider:alive:<id>` is missing.
- **Trade-off:** Redis runs without persistence (`--save "" --appendonly no --maxmemory-policy noeviction`), so a Redis restart loses ephemeral coordinates and unconsumed queue items until the next 5s rider ping repopulates presence; Postgres remains authoritative for orders, offers, payments, and capacity. Haversine ETA (22 km/h default) trades road-network accuracy for zero external API cost and sub-millisecond computation.
