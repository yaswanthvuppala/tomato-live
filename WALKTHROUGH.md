# Tomato Live — Walkthrough Guide

This document is updated after every day's work so every function, method, SQL constraint, and concurrency decision can be explained clearly line by line.

---

## 20-Minute Walkthrough Script

### 1. 2-Minute Architecture Pitch
Tomato Live is a **single-city food delivery dispatch and live-tracking backend** built as a **modular monolith** in Go (stdlib `net/http` `ServeMux`, explicit SQL over PostgreSQL via `pgxpool`, Redis via `go-redis/v9`) engineered for **50,000 orders/day**. A modular monolith gives us clean domain boundaries (`internal/auth`, `orders`, `riders`, `dispatch`, `tracking`, `payments`, `support`) with zero distributed-transaction overhead, one deployable binary, and instant transparency in a code walkthrough.
- **PostgreSQL (durable source of truth):** `users`, `restaurants`, `menu_items`, `riders`, `orders`, `order_items`, `order_status_history`, `dispatch_offers`, `payments`, `idempotency_keys`, `processed_webhooks`. Enforces invariants via `CHECK (active_orders <= capacity)`, partial `UNIQUE` indexes (`PENDING`/`ACCEPTED`), conditional `UPDATE ... WHERE`, and exact `BIGINT` paise arithmetic.
- **Redis (ephemeral hot store):** `riders:geo` (`GEOADD`/`GEOSEARCH`), `rider:alive:<id>` (`EX 60` heartbeat), `rider:pos:<id>` (`EX 120` hash), `rider:owner:<id>` (`EX 600` cache so 5s pings make zero DB queries), `rider:active_orders:<id>` (+ 30s warm sentinel), `dispatch:queue` (`LPUSH`/`BRPOP`), `dispatch:retry` (delayed ZSET), and `order:track:<id>` Pub/Sub channel for stateless SSE fan-out.

### 2. Exact Jump Map (M1–M7 & `/docs`)

| Module | Routes | File(s) | Key Functions |
| --- | --- | --- | --- |
| **Core / Infra** | `GET /health`, `GET /` | `internal/config/config.go`, `internal/database/database.go`, `internal/httputil/httputil.go`, `internal/server/middleware.go`, `cmd/api/main.go` | `config.Load`, `database.New`/`Health`/`ClosePostgres`/`CloseRedis`, `DecodeStrictJSON`, `requestIDMiddleware`/`loggingMiddleware`/`recoverMiddleware`, `run` |
| **M1 Auth & Eval** | `POST /api/auth/register`, `POST /api/auth/login`, `POST /api/eval/actors` | `internal/auth/password.go`, `jwt.go`, `middleware.go`, `service.go`, `handler.go` | `HashPassword`, `Signer.Sign`/`Verify`, `RequireAuth`, `RequireRole`, `Register`, `Login`, `CreateEvalActors` |
| **M2 Orders & FSM** | `GET/POST /api/restaurants`, `GET/POST /api/restaurants/{id}/menu`, `POST /api/orders`, `GET /api/orders/{id}`, `GET /api/orders/{id}/history`, `POST /api/orders/{id}/status` | `internal/orders/fsm.go`, `service.go`, `handler.go` | `ValidateTransition`, `CreateOrder`, `createOrderTx`, `lookupIdempotency`, `TransitionOrderStatus`, `applyConditionalStatusUpdate` |
| **M3 Riders & GPS** | `PATCH /api/riders/{id}/status`, `POST /api/riders/{id}/location` | `internal/riders/store.go`, `service.go`, `handler.go` | `SaveLocation`, `SetOffline`, `NearbyAvailable`, `UpdateStatus`, `UpdateLocation`, `StartSnapshotSync`, `FlushSnapshotsOnce` |
| **M4 Dispatch** | `GET /api/riders/{id}/offers`, `POST /api/riders/{id}/offers/{offerId}/reject`, `POST /api/riders/{id}/offers/{offerId}/accept` | `internal/dispatch/queue.go`, `worker.go`, `service.go`, `handler.go` | `Enqueue`, `Pop`, `ScheduleRetry`, `PromoteDueRetries`, `StartWorker`, `DispatchOnce`, `StartReaper`, `ReapExpiredOnce`, `AcceptOffer`, `RejectOffer` |
| **M5 Live Tracking** | `GET /api/orders/{id}/track` (SSE) | `internal/tracking/eta.go`, `service.go`, `handler.go` | `HaversineDistanceKm`, `ComputeETASeconds`, `PublishRiderLocation`, `PublishStatusEvent`, `Subscribe`, `AuthorizeAndSnapshot`, `HandleTrackOrder` |
| **M6 Webhooks** | `POST /api/payments/webhook` | `internal/payments/webhook.go`, `handler.go` | `ParseAndVerifySignature`, `ProcessWebhook`, `HandleWebhook` |
| **M7 AI Support** | `POST /api/support/ask` | `internal/support/classifier.go`, `tools.go`, `llm.go`, `service.go`, `handler.go` | `ClassifyDelay`, `GetOrderStatus`, `GetDispatchTimeline`, `GetRiderLiveLocation`, `OpenAICompatibleProvider.Answer`, `buildFallbackAnswer`, `Service.Ask` |
| **OpenAPI Docs** | `GET /docs`, `GET /docs/openapi.yaml` | `internal/server/docs.go`, `internal/server/openapi.yaml` | `HandleDocsUI`, `HandleOpenAPISpec` (`//go:embed openapi.yaml`) |

### 3. Top 10 Hard Evaluator Questions (Tight 2-Sentence Answers)

1. **How is zero double-assignment guaranteed?**
   `dispatch.Service.AcceptOffer` executes a single Postgres transaction locking `riders → dispatch_offers → orders`, requiring `RowsAffected() == 1` on both the offer claim (`status = 'PENDING' AND expires_at > NOW()`) and order assignment (`status = 'READY' AND rider_id IS NULL`). As a DB backstop, partial unique indexes `uq_dispatch_offers_one_pending_per_order` and `uq_dispatch_offers_one_accepted_per_order` make two simultaneous `PENDING` or `ACCEPTED` offers physically impossible.
2. **What happens on a late accept after the 30s timeout?**
   `AcceptOffer` checks `AND expires_at > NOW()` against PostgreSQL's clock inside the transaction, so even before the reaper runs, a late accept rolls back with `409 OFFER_EXPIRED_OR_CLAIMED`. On its next 1s tick, `Worker.ReapExpiredOnce` marks it `EXPIRED` and re-queues `order_id`, where `DispatchOnce` excludes that rider and tries the next nearest candidate.
3. **Why does the expiry reaper use `FOR UPDATE SKIP LOCKED`?**
   If a rider is mid-accept right as `expires_at` passes, plain `FOR UPDATE` would block the entire reaper batch and risk lock-order inversion deadlocks. `SKIP LOCKED` in `ReapExpiredOnce` skips locked rows immediately and reaps the rest; if the in-flight accept rolls back, the next 1s sweep catches it cleanly.
4. **How do you prevent webhook tampering and replay attacks?**
   `payments.HandleWebhook` reads exact raw bytes via `io.ReadAll(http.MaxBytesReader(...))` before any JSON decoding, and `ParseAndVerifySignature` verifies `HMAC-SHA256("<t>.<rawBody>")` with constant-time `hmac.Equal` plus a `-60s..+300s` timestamp window. Inside the tx, `INSERT INTO processed_webhooks ... ON CONFLICT (event_id) DO NOTHING` returns `200 duplicate_ignored` on legitimate provider retries within the window.
5. **Why send 5-second rider GPS pings to Redis instead of PostgreSQL?**
   At 1,500 peak riders, Postgres would absorb ~300 `UPDATE`s/sec (~26M dead tuples/day, WAL churn, index bloat) and still need spatial queries. `RedisLocationStore.SaveLocation` pipelines `GEOADD` + `SET EX 60` + `HSET EX 120` in one round-trip, `UpdateLocation` checks `rider:owner:<id>` in Redis (zero DB reads in steady state), and `StartSnapshotSync` flushes coarse snapshots to Postgres only once per minute.
6. **How do you prevent SSE disconnects and workers from leaking goroutines?**
   `tracking.HandleTrackOrder` disables the server write timeout via `http.NewResponseController(w).SetWriteDeadline(time.Time{})`, defers `pubsub.Close()` and `ticker.Stop()`, and returns immediately on `r.Context().Done()`. Background workers (`StartWorker`, `StartReaper`, `StartSnapshotSync`) share a cancellable `workerCtx`, use a 2s `BRPOP` timeout, and are joined via `wg.Wait()` in `cmd/api/main.go` before closing Postgres and Redis.
7. **How do you guarantee zero deadlocks across concurrent endpoints?**
   Every multi-table transaction acquires locks in one global order: `riders → dispatch_offers → orders`. `AcceptOffer` locks `riders` before updating `dispatch_offers` and `orders`, `TransitionOrderStatus` locks `riders` before updating `orders` on delivery/cancel (and expires `dispatch_offers` before `orders` on `READY → CANCELLED`), and the reaper only touches `dispatch_offers` with `SKIP LOCKED`.
8. **What if the API crashes right after `READY` commits, before Redis `LPUSH`?**
   Because Postgres and Redis have no 2PC, a crash in that millisecond gap leaves a `READY` order off `dispatch:queue`; today `TransitionOrderStatus` logs that loudly without rolling back the committed order. Production hardening uses the **Transactional Outbox** pattern: write an `outbox_events` row inside the `READY` tx and have a relay goroutine `FOR UPDATE SKIP LOCKED` and `LPUSH` it with at-least-once delivery (safe because `DispatchOnce` is idempotent).
9. **How does `POST /api/support/ask` prevent AI hallucinations and unauthorized leaks?**
   `support.Service.Ask` authorizes the caller **before** invoking any LLM (`403` on non-owners) and exposes only 3 strictly read-only tools (`GetOrderStatus`, `GetDispatchTimeline`, `GetRiderLiveLocation`) hardcoded to the verified `order_id` — ignoring any hallucinated `order_id` in tool args. When `LLM_API_KEY` is empty (or upstream fails), `buildFallbackAnswer` renders facts directly from tool outputs and deterministic `ClassifyDelay`.
10. **How do concurrent duplicate `POST /api/orders` calls and rider capacity limits hold under load?**
    `CreateOrder` hashes the canonical request body (SHA-256) and relies on `UNIQUE (idempotency_key, user_id, endpoint)`: a racing duplicate hits `23505`, rolls back all tentative rows, and replays the winner's `201` (or returns `422` on payload mismatch). Rider capacity is protected by locking `riders FOR UPDATE`, checking `active_orders < capacity` in `AcceptOffer`, and the unbypassable DB constraint `CHECK (active_orders <= capacity)`.

### 4. End-to-End Demo `curl` Sequence (Locked Contract)

```bash
BASE="http://localhost:8081"
SECRET="whsec_aiopen_r2_test"

# 1. Provision actors (also seeds Redis GEO/alive/pos/owner)
curl -s -X POST "$BASE/api/eval/actors" -H "Content-Type: application/json" \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}' | jq .

# Export IDs/tokens from step 1:
# RIDER_ID, RIDER_TOKEN, REST_ID, REST_TOKEN, CUST_TOKEN
MENU_ITEM_ID=$(curl -s "$BASE/api/restaurants/$REST_ID/menu" | jq -r '.items[0].id')

# 2. Place order idempotently (repeat with same key -> X-Idempotent-Replay: true)
ORDER_JSON=$(curl -s -X POST "$BASE/api/orders" \
  -H "Authorization: Bearer $CUST_TOKEN" \
  -H "Idempotency-Key: demo-order-1" \
  -H "Content-Type: application/json" \
  -d "{\"restaurant_id\":\"$REST_ID\",\"delivery_lat\":12.975,\"delivery_lng\":77.598,\"delivery_address\":\"12 MG Road\",\"items\":[{\"menu_item_id\":\"$MENU_ITEM_ID\",\"quantity\":2}]}")
ORDER_ID=$(echo "$ORDER_JSON" | jq -r '.id')
AMOUNT=$(echo "$ORDER_JSON" | jq -r '.total_paise')

# 3. Send signed HMAC payment.succeeded webhook (moves PENDING_PAYMENT -> ACCEPTED)
TS=$(date +%s)
BODY="{\"id\":\"evt_demo_$TS\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$ORDER_ID\",\"amount\":$AMOUNT}}"
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $2}')
curl -s -X POST "$BASE/api/payments/webhook" \
  -H "Content-Type: application/json" -H "X-Signature: t=$TS,v1=$SIG" --data-raw "$BODY" | jq .

# 4. Advance order to READY (POST, NOT PATCH — enqueues to Redis dispatch:queue)
curl -s -X POST "$BASE/api/orders/$ORDER_ID/status" \
  -H "Authorization: Bearer $REST_TOKEN" -H "Content-Type: application/json" \
  -d '{"status":"READY","reason":"food packed"}' | jq .

# 5. Stream rider 5s GPS ping (Redis pipeline + Pub/Sub fan-out)
curl -s -X POST "$BASE/api/riders/$RIDER_ID/location" \
  -H "Authorization: Bearer $RIDER_TOKEN" -H "Content-Type: application/json" \
  -d '{"lat":12.9722,"lng":77.5952,"heading":90,"speed_mps":6.1}' | jq .

# 6. Open live SSE tracking stream (run in a second terminal to watch live updates)
curl -N "$BASE/api/orders/$ORDER_ID/track" -H "Authorization: Bearer $CUST_TOKEN"

# 7. Poll rider's active pending offers
OFFER_ID=$(curl -s "$BASE/api/riders/$RIDER_ID/offers" -H "Authorization: Bearer $RIDER_TOKEN" | jq -r '.offers[0].offer_id')

# 8. Atomically accept offer (riders -> dispatch_offers -> orders)
curl -s -X POST "$BASE/api/riders/$RIDER_ID/offers/$OFFER_ID/accept" \
  -H "Authorization: Bearer $RIDER_TOKEN" | jq .

# 9. Ask grounded AI support (uses FallbackResponder if LLM_API_KEY is empty)
curl -s -X POST "$BASE/api/support/ask" \
  -H "Authorization: Bearer $CUST_TOKEN" -H "Content-Type: application/json" \
  -d "{\"order_id\":\"$ORDER_ID\",\"question\":\"Where is my order and is it delayed?\"}" | jq .

# 10. OpenAPI documentation
curl -sI "$BASE/docs" | head -n 5
curl -s "$BASE/docs/openapi.yaml" | head -n 20
```

---

## Day 1 — Scaffold, Pools, Full Schema & `Schema.md`

### Files Added / Modified
- **Infra & env:** `docker-compose.yml`, `.env.example` (plus gitignored local `.env` using ports `5435` / `6381` / `8081` to avoid local port collisions)
- **Config:** `internal/config/config.go`, `internal/config/config_test.go`
- **Database & Redis:** `internal/database/database.go`, `internal/database/database_test.go`, `internal/database/integration_test.go` (`//go:build integration`)
- **HTTP server & entrypoint:** `internal/server/server.go`, `internal/server/routes.go`, `internal/server/routes_test.go`, `cmd/api/main.go`
- **Schema & migration runner:** `migrations/001_init.sql`, `migrations/001_init.down.sql`, `cmd/migrate/main.go`, `Makefile`
- **Docs:** `Schema.md`, `WALKTHROUGH.md`

---

### Function-by-Function Reference

#### Package `internal/config`

| Function / Type | Signature | Responsibility & Design Choices | Error Handling & Edge Cases |
| --- | --- | --- | --- |
| `Config` | `type Config struct { ... }` | Typed container holding server, DB/Redis URLs, secrets, eval flag, optional `LLMAPIKey`, and `pgxpool` tuning knobs (`DBMaxConns`, `DBMinConns`, `DBMaxConnLifetime`, `DBMaxConnIdleTime`, `DBHealthCheckPeriod`). | Separates required runtime secrets from optional ones (`LLM_API_KEY` is optional on Day 1 because M7 lands later). |
| `Load` | `func Load() (Config, error)` | Calls `godotenv.Load()` explicitly (instead of `godotenv/autoload` side-effect imports), then delegates to `load(os.LookupEnv)`. Real process env vars always win over `.env`. | Ignores `os.ErrNotExist` via `errors.Is` so container/CI deploys without a `.env` file boot cleanly; fails fast on malformed `.env` files. |
| `load` | `func load(lookup func(string) (string, bool)) (Config, error)` | Parses defaults, validates every required field and pool bound, and collects all errors with `errors.Join`. Injecting `lookup` keeps unit tests hermetic and immune to local `.env` files. | Reports every missing/invalid variable in one startup error instead of stopping on the first failure. Validates `DBMinConns <= DBMaxConns` and `PORT` in `[1, 65535]`. |
| `lookupTrimmed` | `func lookupTrimmed(lookup func(string) (string, bool), key string) (string, bool)` | Looks up an env var and treats whitespace-only values as unset. | Prevents `JWT_SECRET="   "` from silently passing required checks. |
| `validateURLScheme` | `func validateURLScheme(raw, key string, allowed ...string) error` | Parses URL with `net/url.Parse`, requires a non-empty `Host`, and enforces allowed schemes (`postgres`/`postgresql`, `redis`/`rediss`). | Catches typos like `http://` or missing host `postgres:///db` before connecting. |
| `parseInt32Env` | `func parseInt32Env(lookup func(string) (string, bool), key string, fallback int32) (int32, error)` | Parses `pgxpool` int32 settings with `strconv.ParseInt(v, 10, 32)`. | Returns clear field-named error if non-numeric or overflows `int32`. |
| `parseDurationEnv` | `func parseDurationEnv(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error)` | Parses Go durations (`30s`, `15m`, `1h`) with `time.ParseDuration`. | Rejects zero and negative durations so pool timers never behave unpredictably. |

#### Package `internal/database`

| Function / Method | Signature | Responsibility & Design Choices | Error Handling & Edge Cases |
| --- | --- | --- | --- |
| `Client` | `type Client struct { pool *pgxpool.Pool; redis *redis.Client }` | Replaces `go-blueprint`'s `database/sql` global singleton with an explicit, injectable, concurrency-safe handle for both PostgreSQL and Redis. | No package-level globals or `godotenv/autoload` init races. |
| `HealthStatus` / `PostgresHealth` / `RedisHealth` | structs | Typed JSON payloads for `GET /health` including latency and pool saturation metrics (`TotalConns`, `AcquiredConns`, `IdleConns`, `ConstructingConns`, `MaxConns`, Redis `StaleConns`). | `Error` uses `omitempty` so healthy responses stay clean. |
| `New` | `func New(ctx context.Context, cfg config.Config) (*Client, error)` | Parses `pgxpool.ParseConfig`, applies `MaxConns=25`, `MinConns=5`, `MaxConnLifetime=1h`, `MaxConnIdleTime=15m`, `HealthCheckPeriod=30s`, `ConnectTimeout=5s`, opens pool via `pgxpool.NewWithConfig`, pings Postgres; parses `redis.ParseURL` with `DialTimeout=5s`, `ReadTimeout=3s`, `WriteTimeout=3s`, opens `redis.NewClient`, pings Redis. | Closes already-opened pool/client on any subsequent failure so partial startup never leaks sockets or goroutines. |
| `(*Client).Pool` | `func (c *Client) Pool() *pgxpool.Pool` | Exposes the concurrency-safe `*pgxpool.Pool` to domain repositories. | Nil-safe: returns `nil` if called on a nil receiver. |
| `(*Client).Redis` | `func (c *Client) Redis() *redis.Client` | Exposes the concurrency-safe `*redis.Client` to rider/dispatch/tracking packages. | Nil-safe: returns `nil` if called on a nil receiver. |
| `(*Client).Health` | `func (c *Client) Health(ctx context.Context) HealthStatus` | Checks Postgres and Redis independently via `checkPostgres` and `checkRedis`, marking overall `status = "up"` only when both succeed. | Replaces `go-blueprint`'s `log.Fatalf` in `Health()`, which would crash the server on a transient outage instead of returning HTTP `503`. |
| `(*Client).Close` | `func (c *Client) Close() error` | Closes Redis client and Postgres pool during graceful shutdown. | Nil-safe on receiver and fields; returns Redis close error (`pgxpool.Pool.Close()` has no return value). |
| `checkPostgres` | `func checkPostgres(ctx context.Context, pool *pgxpool.Pool) PostgresHealth` | Runs `pool.Ping` under a bounded `2s` context timeout, measures wall latency, and reads `pool.Stat()`. | Returns `status: "down"` + error message if `pool == nil` or ping fails. |
| `checkRedis` | `func checkRedis(ctx context.Context, rdb *redis.Client) RedisHealth` | Runs `rdb.Ping` under a bounded `2s` context timeout, measures wall latency, and reads `rdb.PoolStats()`. | Returns `status: "down"` + error message if `rdb == nil` or ping fails. |

#### Package `internal/server`

| Function / Method | Signature | Responsibility & Design Choices | Error Handling & Edge Cases |
| --- | --- | --- | --- |
| `healthChecker` | `type healthChecker interface { Health(ctx context.Context) database.HealthStatus }` | Minimal local interface ("accept interfaces, return structs") so route tests stub `/health` without spinning up Postgres or Redis. | Keeps domain coupling minimal. |
| `NewServer` | `func NewServer(cfg config.Config, db healthChecker) *http.Server` | Configures `*http.Server` with `ReadHeaderTimeout: 5s`, `ReadTimeout: 10s`, `WriteTimeout: 30s`, `IdleTimeout: 1m`. | Comments that Day 4's SSE route clears `WriteTimeout` per request via `http.NewResponseController(w).SetWriteDeadline(time.Time{})`. |
| `(*Server).RegisterRoutes` | `func (s *Server) RegisterRoutes() http.Handler` | Registers Go 1.22+ `ServeMux` patterns `"GET /{$}"` and `"GET /health"` wrapped in `corsMiddleware`. | Using `GET /{$}` prevents unknown paths from matching `/` and falsely returning `200 OK`. |
| `(*Server).corsMiddleware` | `func (s *Server) corsMiddleware(next http.Handler) http.Handler` | Adds CORS headers and short-circuits `OPTIONS` preflight requests with `204 No Content`. | Explicitly allows `Idempotency-Key` and `X-Signature` alongside `Authorization` and `Content-Type`. |
| `(*Server).HelloWorldHandler` | `func (s *Server) HelloWorldHandler(w http.ResponseWriter, r *http.Request)` | Preserves the scaffold's root response via `writeJSON`. | Keeps baseline smoke test passing. |
| `(*Server).healthHandler` | `func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request)` | Calls `s.db.Health(r.Context())` and maps `"up"` → `200 OK`, `"down"` → `503 Service Unavailable`. | Guards against `s.db == nil` and returns structured `503` JSON instead of panicking. |
| `writeJSON` | `func writeJSON(w http.ResponseWriter, status int, payload any)` | Marshals JSON before writing headers/status code. | Avoids sending `200 OK` with a half-written body if `json.Marshal` fails. |

#### Package `main` (`cmd/api/main.go`)

| Function | Signature | Responsibility & Design Choices | Error Handling & Edge Cases |
| --- | --- | --- | --- |
| `main` | `func main()` | Thin wrapper calling `run()` so all `defer` statements execute before `os.Exit(1)`. | Logs fatal startup/shutdown error cleanly instead of panicking. |
| `run` | `func run() error` | Loads config, creates signal-aware root context (`SIGINT`/`SIGTERM`), connects DB/Redis with a `10s` startup timeout, launches `ListenAndServe` in a goroutine, waits on `errCh` or `ctx.Done()`, drains HTTP requests (`10s` timeout), then closes Redis + Postgres via `defer`. | Calling `stop()` on first signal lets a second Ctrl+C force-exit; `errors.Is(err, http.ErrServerClosed)` prevents normal shutdown from logging as an error. |

#### Package `main` (`cmd/migrate/main.go`)

| Function | Signature | Responsibility & Design Choices | Error Handling & Edge Cases |
| --- | --- | --- | --- |
| `main` | `func main()` | Entrypoint calling `run(os.Args[1:])` and exiting non-zero on error. | Avoids requiring `psql` or `make` on Windows hosts. |
| `run` | `func run(args []string) error` | Parses `-dir` flag and `<up\|down\|verify>` command, loads `config.Load()`, opens a `pgxpool`, pings Postgres, and dispatches. | Uses a `30s` bounded context timeout for the migration command. |
| `applyMigrations` | `func applyMigrations(ctx context.Context, pool *pgxpool.Pool, dir string, down bool) error` | Executes sorted `*.sql` (excluding `*.down.sql`) for `up`, or reverse-sorted `*.down.sql` for `down`. Running `up` directly twice verifies SQL idempotency. | Fails explicitly if no matching migration files exist or if any SQL statement fails. |
| `verifySchema` | `func verifySchema(ctx context.Context, pool *pgxpool.Pool) error` | Queries `information_schema.tables`, `pg_indexes`, and `pg_constraint` in schema `public` to confirm all 11 tables, 16 explicit indexes, and 7 named constraints exist. | Aggregates every missing object into one diagnostic error. |

---

### Likely Walkthrough Q&A (Day 1)

1. **Why store money in `BIGINT` paise instead of `FLOAT` or `DOUBLE PRECISION`?**
   Binary floating-point numbers cannot represent base-10 decimals like `0.10` or `19.99` exactly, causing rounding bugs (e.g., `0.1 + 0.2 = 0.30000000000000004`) when summing `order_items` or checking webhook amounts against `orders.total_paise`. Integer paise (1 INR = 100 paise) gives exact arithmetic in both Postgres (`BIGINT`) and Go (`int64`), and `BIGINT` prevents 32-bit overflow even on huge corporate orders.

2. **Why use partial unique indexes on `dispatch_offers` (`WHERE status = 'PENDING'` and `WHERE status = 'ACCEPTED'`) instead of a normal `UNIQUE (order_id)`?**
   An order legitimately accumulates multiple historical offer rows (`EXPIRED`, `REJECTED`) across dispatch retry attempts, so a plain `UNIQUE (order_id)` would block retries after a 30-second timeout. Partial unique indexes enforce uniqueness *only* on active states: at most one `PENDING` offer per order at any instant, and at most one `ACCEPTED` offer per order forever — making double-assignment physically impossible in Postgres even under concurrent workers (Invariant 1).

3. **If the accept transaction already locks the rider row with `SELECT ... FOR UPDATE`, why keep `CHECK (active_orders <= capacity)` in the database?**
   Application locks are our primary concurrency control, while the `CHECK` constraint is an unbypassable last line of defense (Invariant 2). If a future code path, admin script, or refactor forgot to lock or omitted `AND active_orders < capacity` in the `WHERE` clause, Postgres would immediately reject the update and roll back the entire transaction rather than silently corrupting rider capacity.

---

## Day 2 — M1 & M2 (Auth, RBAC, Eval Hook, Catalog, Idempotent Orders & FSM)

### Files Added / Modified
- **HTTP utilities:** `internal/httputil/httputil.go`, `internal/httputil/httputil_test.go`
- **Auth (M1):** `internal/auth/password.go`, `internal/auth/jwt.go`, `internal/auth/middleware.go`, `internal/auth/service.go`, `internal/auth/handler.go`, `internal/auth/auth_test.go`, `internal/auth/integration_test.go` (`//go:build integration`)
- **Orders & Catalog (M2):** `internal/orders/fsm.go`, `internal/orders/service.go`, `internal/orders/handler.go`, `internal/orders/fsm_test.go`, `internal/orders/integration_test.go` (`//go:build integration`)
- **Server & Entrypoint:** `internal/server/middleware.go`, `internal/server/server.go`, `internal/server/routes.go`, `internal/server/routes_test.go`, `cmd/api/main.go`
- **Dependencies:** added `golang.org/x/crypto` (for `bcrypt`). No changes made to `migrations/001_init.sql`.

### Initial Order Status & M6 Handoff
- `POST /api/orders` inserts new orders with `status = 'PENDING_PAYMENT'` (matching `migrations/001_init.sql` and `Schema.md`) and creates a paired 1:1 `payments` row with `status = 'PENDING'`.
- In **M6** (Day 4/5), a verified `payment.succeeded` webhook transitions `payments.status = 'SUCCEEDED'` and atomically moves `orders.status` from `PENDING_PAYMENT` → `PLACED` (setting `placed_at = NOW()`). The restaurant owner then transitions `PLACED` → `ACCEPTED` → `READY`.
- `READY` → `ASSIGNED` is intentionally blocked on `POST /api/orders/{id}/status` (`viaEndpoint: false`) so rider assignment can happen **only** through M4's atomic offer-accept transaction (`POST /api/riders/{id}/offers/{offerId}/accept`).

### Day 3 Extension Note for `POST /api/eval/actors`
Currently `CreateEvalActors` commits riders (`status = 'AVAILABLE'`, deterministic lat/lng offsets near `{"lat","lng"}`, `last_seen_at = NOW()`) to PostgreSQL only. On **Day 3 (M3)**, after `tx.Commit(ctx)` succeeds, we will add a Redis seeder call (`GEOADD riders:geo` + `SET rider:hb:<id> 1 EX <ttl>`) so eval riders immediately appear in dispatch `GEOSEARCH` queries without waiting for their first manual `POST /api/riders/:id/location` ping.

---

### Function-by-Function Reference

#### Package `internal/httputil`

| Function / Type | Signature | Responsibility & Backend Concept | Edge Cases |
| --- | --- | --- | --- |
| `WithRequestID` | `func WithRequestID(ctx context.Context, id string) context.Context` | Attaches correlation ID using an unexported `contextKey` type so other packages cannot collide on string keys. | Safe across goroutines (context values are immutable). |
| `RequestID` | `func RequestID(ctx context.Context) string` | Safely extracts request ID from context. | Returns `""` if absent (never panics). |
| `WriteJSON` | `func WriteJSON(w http.ResponseWriter, status int, payload any)` | Marshals JSON **before** writing HTTP status/headers so encoding errors never emit a truncated `2xx` response. | Logs write errors at debug level (e.g., client disconnected). |
| `WriteError` | `func WriteError(w http.ResponseWriter, r *http.Request, status int, code, message string)` | Emits the uniform `{"error":{"code","message","request_id"}}` envelope. | Safely handles nil `r`. |
| `DecodeStrictJSON` | `func DecodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error` | Caps body size with `http.MaxBytesReader` (default 1 MiB), rejects unknown fields (`DisallowUnknownFields`), rejects empty bodies, and performs a second `dec.Decode` to reject trailing garbage tokens. | Prevents DoS memory spikes and client-injected unexpected fields (like `total_paise`). |
| `WriteDecodeError` | `func WriteDecodeError(w http.ResponseWriter, r *http.Request, err error)` | Maps `ErrPayloadTooLarge` → `413`, everything else → `400`. | Preserves error envelope structure. |
| `ParseUUIDParam` | `func ParseUUIDParam(r *http.Request, name string) (string, error)` | Reads Go `ServeMux` wildcard via `r.PathValue(name)` and validates UUID syntax before touching Postgres. | Avoids Postgres `22P02` cast errors returning `500`. |
| `ValidateUUID` | `func ValidateUUID(raw string) (string, error)` | Pure stdlib 36-char RFC-4122 hex+hyphen validator returning lowercased canonical form. | Reused for both path params and JSON body UUIDs. |

#### Package `internal/auth` (M1)

| Function / Method | Signature | Responsibility & SQL / Crypto Logic | Edge Cases |
| --- | --- | --- | --- |
| `HashPassword` | `func HashPassword(plain string) (string, error)` | Validates `8 <= len(plain) <= 72` and hashes with `bcrypt.DefaultCost`. | Explicitly rejects >72 bytes because bcrypt silently truncates past 72 bytes. |
| `CheckPassword` | `func CheckPassword(hash, plain string) error` | Wraps `bcrypt.CompareHashAndPassword` (constant-time digest check). | Returns error on mismatch or malformed hash. |
| `NewSigner` | `func NewSigner(secret string, ttl time.Duration) (*Signer, error)` | Builds an HS256 JWT signer using stdlib `crypto/hmac` + `crypto/sha256`. | Rejects empty secrets; defaults TTL to `24h`. |
| `IsValidRole` | `func IsValidRole(role string) bool` | Matches the 4 roles in `users.role CHECK`. | Single allowlist reused in JWT and registration checks. |
| `(*Signer).Sign` | `func (s *Signer) Sign(userID, role string) (string, error)` | Emits base64url compact `header.payload.signature` carrying `sub` (`users.id`), `role`, `iat`, `exp`. | Rejects empty `userID` or unknown `role`. |
| `(*Signer).Verify` | `func (s *Signer) Verify(token string) (Claims, error)` | Splits into 3 segments, requires `alg == "HS256"`, decodes with `Strict()`, checks signature with constant-time `hmac.Equal`, validates `sub`/`role`/`exp`. | Blocks `alg="none"` confusion attacks, non-canonical base64 padding bits, and timing side channels. |
| `(*Signer).computeMAC` | `func (s *Signer) computeMAC(signingInput string) []byte` | Computes HMAC-SHA256 over `"<headerB64>.<payloadB64>"`. | Reused identically by `Sign` and `Verify`. |
| `WithClaims` / `ClaimsFromContext` | `func WithClaims(...) context.Context` / `func ClaimsFromContext(...) (Claims, bool)` | Stores/retrieves verified `Claims` via unexported `type claimsKey struct{}`. | Guarantees handlers can never confuse caller-injected keys with auth claims. |
| `RequireAuth` | `func RequireAuth(signer *Signer, next http.Handler) http.Handler` | Parses `Authorization: Bearer <token>`, verifies JWT, attaches claims to context. | Returns `401 UNAUTHORIZED` on missing, malformed, invalid, or expired tokens. |
| `RequireRole` | `func RequireRole(roles ...string) func(http.Handler) http.Handler` | Checks `ClaimsFromContext` role against an allowlist map built once at route wiring time. | Returns `401` if unauthenticated, `403 FORBIDDEN` on wrong role. |
| `extractBearerToken` | `func extractBearerToken(header string) (string, bool)` | Case-insensitive `Bearer` extraction via `strings.Fields`. | Rejects extra trailing tokens or empty bearer value. |
| `(*Service).Register` | `func (s *Service) Register(ctx context.Context, req RegisterRequest) (AuthResponse, error)` | Lowercases email, blocks self-registration as `admin` (`403`), hashes password, inserts `users` (plus `riders` row if `role == "rider"`) in one `pgx.Tx`, signs JWT. | Maps Postgres `23505` unique violation to `409 EMAIL_TAKEN`. |
| `(*Service).Login` | `func (s *Service) Login(ctx context.Context, req LoginRequest) (AuthResponse, error)` | Queries `users LEFT JOIN riders` by `LOWER(email)` (uses `uq_users_email_lower`) and verifies bcrypt. | Returns identical `401` message for unknown email and wrong password to avoid user enumeration. |
| `(*Service).CreateEvalActors` | `func (s *Service) CreateEvalActors(ctx context.Context, req EvalActorsRequest) (EvalActorsResponse, error)` | Single `pgx.Tx` creating riders (`AVAILABLE`, `capacity`, offset coords, `last_seen_at=NOW()`), restaurants (`is_open=TRUE` + 1 default menu item `29900` paise), and customers. Signs JWTs with `sub = users.id`, returning `riders.id`, `restaurants.id`, and `users.id` (customers) in the exact locked JSON schema. | Pre-computes one random bcrypt hash per batch for speed; defaults `rider_capacity` `0 → 2`; bounds counts to `0..100` and capacity to `1..20`; always serializes empty slices as `[]` (never `null`). |
| `HandleRegister` / `HandleLogin` / `HandleEvalActors` | `func (s *Service) Handle*(w, r)` | Thin HTTP adapters decoding strict JSON and mapping sentinel errors to standardized HTTP codes. | `HandleEvalActors` is **not registered** on `ServeMux` unless `ENABLE_EVAL_HOOKS=true`. |

#### Package `internal/orders` (M2)

| Function / Method | Signature | Responsibility & SQL / Transaction Logic | Edge Cases |
| --- | --- | --- | --- |
| `IsValidStatus` | `func IsValidStatus(status string) bool` | Checks membership in the 8 DB-constrained order states. | Distinguishes unknown input (`400`) from illegal transition (`409`). |
| `ValidateTransition` | `func ValidateTransition(from, to, role string, viaStatusEndpoint bool) (string, error)` | Looks up `(from, to)` in `allowedTransitions`, checks `viaEndpoint`, checks role allowlist, returns the matching milestone timestamp column name. | Terminal states (`DELIVERED`, `CANCELLED`) have no outgoing map entries; same-state duplicates return `ErrInvalidTransition` (`409`). |
| `(*Service).ListRestaurants` | `func (s *Service) ListRestaurants(ctx context.Context) ([]Restaurant, error)` | Lists open restaurants (`WHERE is_open = TRUE`). | Returns `[]`, never `null`. |
| `(*Service).ListMenu` | `func (s *Service) ListMenu(ctx context.Context, restaurantID string) ([]MenuItem, error)` | Verifies restaurant exists (`404`), returns available items (`WHERE restaurant_id = $1 AND is_available = TRUE`). | Hits `idx_menu_items_restaurant_avail`. |
| `(*Service).CreateRestaurant` | `func (s *Service) CreateRestaurant(ctx context.Context, actorID, role string, req CreateRestaurantRequest) (Restaurant, error)` | Validates name and WGS-84 coordinates; sets `owner_id` from JWT `sub` (only `admin` may override `owner_id`). | Maps FK violation `23503` to `404`. |
| `(*Service).CreateMenuItem` | `func (s *Service) CreateMenuItem(ctx context.Context, actorID, role, restaurantID string, req CreateMenuItemRequest) (MenuItem, error)` | Validates restaurant ownership (`403` if non-owner/non-admin, `404` if missing) and `price_paise >= 0`, inserts dish. | Defaults `is_available = TRUE` when omitted (`*bool`). |
| `(*Service).CreateOrder` | `func (s *Service) CreateOrder(ctx context.Context, customerID, idempotencyKey string, req CreateOrderRequest) (CreateOrderResult, error)` | Validates `Idempotency-Key`, normalizes & hashes canonical JSON (`request_hash`), runs fast-path `lookupIdempotency`, executes `createOrderTx`, and handles Postgres `23505` races by rolling back and replaying the winning committed row (or `422` on hash mismatch). | Also clears an expired colliding row if `23505` fires right at TTL expiration and retries once. |
| `(*Service).createOrderTx` | `func (s *Service) createOrderTx(ctx context.Context, customerID, key, requestHash string, req canonicalOrderPayload) (CreateOrderResult, error)` | Single atomic `pgx.Tx`: checks restaurant open, loads authoritative `menu_items` prices (`WHERE id = ANY($2::uuid[])`), computes `total_paise` server-side with `math.MaxInt64` overflow guards, inserts `orders` (`PENDING_PAYMENT`), `order_items` snapshots, `payments` (`PENDING`), `order_status_history` (`NULL -> PENDING_PAYMENT`), and `idempotency_keys` (`status_code=201`, `response_body`, `expires_at=+24h`). | If `INSERT INTO idempotency_keys` fails with `23505`, `defer tx.Rollback(ctx)` discards the duplicate order, items, payment, and history atomically. |
| `(*Service).lookupIdempotency` | `func (s *Service) lookupIdempotency(ctx context.Context, key, userID, endpoint, requestHash string) (CreateOrderResult, bool, error)` | Queries unexpired `idempotency_keys` row by `(key, user_id, endpoint)` and compares SHA-256 `request_hash`. | Mismatched `request_hash` returns `ErrIdempotencyKeyReused` (`422`). |
| `(*Service).TransitionOrderStatus` | `func (s *Service) TransitionOrderStatus(ctx context.Context, actorID, role, orderID string, req TransitionStatusRequest) (Order, error)` | Single `pgx.Tx`: reads order metadata + owner/rider links, verifies ownership **before** transition rules (`403`), validates FSM transition (`409` on illegal/duplicate), locks `riders FOR UPDATE` **before** updating `orders` when releasing a rider (`riders -> orders` lock order), executes conditional `UPDATE ... WHERE id=$2 AND status=$3 AND rider_id IS NOT DISTINCT FROM $4`, decrements `riders.active_orders` (flipping `BUSY -> AVAILABLE` if below capacity), appends `order_status_history`, hydrates items, commits. | Authorizing ownership first prevents unauthorized callers from probing order states. Checking `RowsAffected() == 1` (`pgx.ErrNoRows` on `RETURNING`) closes all race windows. |
| `applyConditionalStatusUpdate` | `func applyConditionalStatusUpdate(...) (Order, error)` | Uses an explicit `switch` over FSM-owned constant timestamp column names (`placed_at`, `accepted_at`, `ready_at`, `picked_up_at`, `delivered_at`, `cancelled_at`) with `COALESCE(<col>, NOW())`. | Zero dynamic SQL string concatenation from user input. |
| `(*Service).GetOrder` / `(*Service).GetOrderHistory` | `func (s *Service) GetOrder(...)` / `func (s *Service) GetOrderHistory(...)` | Authorizes customer owner, restaurant owner, assigned rider, or admin (`403` otherwise); returns hydrated order or chronological history (`ORDER BY created_at ASC, id ASC`). | Uses `idx_order_items_order_id` and `idx_order_status_history_order_created`. |
| `normalizeCreateOrderRequest` / `hashCanonicalRequest` | helpers | Validates UUIDs, coords, non-empty address, non-duplicate items, `quantity > 0`; sorts items by `menu_item_id` before JSON-marshaling and SHA-256 hashing. | Reordered JSON keys/items produce the same `request_hash`, preventing false `422` conflicts on harmless retries. |

#### Package `internal/server`

| Function / Method | Signature | Responsibility & Design Choices | Edge Cases |
| --- | --- | --- | --- |
| `statusRecorder` | struct (`WriteHeader`, `Write`, `Flush`, `Unwrap`) | Captures HTTP status code for structured `slog` logging while implementing `http.Flusher` and `Unwrap()`. | `Unwrap()` ensures `http.NewResponseController(w).SetWriteDeadline` works on Day 4 SSE streams! |
| `requestIDMiddleware` | `func requestIDMiddleware(next http.Handler) http.Handler` | Reuses printable incoming `X-Request-ID` (`<=128` chars) or generates 16-byte `crypto/rand` hex ID, echoes response header, stores in context. | Sanitizes invalid/control chars to prevent log injection. |
| `loggingMiddleware` | `func loggingMiddleware(next http.Handler) http.Handler` | Wraps `recoverMiddleware` so panicked requests log with `status=500`, `method`, `path`, `duration_ms`, `request_id`. | Structured `slog.Info` output for easy parsing. |
| `recoverMiddleware` | `func recoverMiddleware(next http.Handler) http.Handler` | Catches panics, logs stack trace via `slog.Error`, emits `500 INTERNAL_ERROR` envelope only if headers haven't been written. | Avoids crashing the process or emitting corrupted double headers. |
| `NewServer` | `func NewServer(cfg config.Config, db *database.Client) (*http.Server, error)` | Builds `auth.Signer`, `auth.Service`, and `orders.Service` and returns configured `*http.Server` (fails fast if JWT secret invalid). | Replaces hidden panics with explicit error return. |
| `(*Server).RegisterRoutes` | `func (s *Server) RegisterRoutes() http.Handler` | Wires all Day 2 routes using Go stdlib `ServeMux` method + `{id}` patterns; wraps in `requestID -> logging -> recover -> cors -> mux`. | `POST /api/eval/actors` is omitted completely when `ENABLE_EVAL_HOOKS=false` (`404`). |

---

### Likely Walkthrough Q&A (Day 2)

1. **What happens if two identical `POST /api/orders` requests with the exact same `Idempotency-Key` arrive at the exact same millisecond?**
   Both pass the fast-path `SELECT` before either commits, and both start a transaction. Inside `createOrderTx`, PostgreSQL's `UNIQUE` index on `(idempotency_key, user_id, endpoint)` lets only the first `INSERT INTO idempotency_keys` succeed; the second blocks until the first commits and then receives `23505 unique_violation`. Because `createOrderTx` has `defer tx.Rollback(ctx)`, the second transaction cleanly discards its tentative `orders`, `order_items`, `payments`, and history rows. Outside the rolled-back tx, it re-reads the committed `idempotency_keys` row and replays the exact `201` response (or returns `422` if `request_hash` differed). Exactly 1 order row ever exists.

2. **Why do we reject client-supplied `total_paise` (and unit prices) on `POST /api/orders`?**
   Clients are untrusted — an attacker could tamper with the JSON body and send `total_paise: 1` for a ₹500 order. Strict JSON decoding (`DisallowUnknownFields`) rejects unexpected price fields outright, and `createOrderTx` fetches authoritative `price_paise` values directly from `menu_items` inside Postgres, summing `unit_price_paise * quantity` with `int64` overflow checks before inserting `orders`, `order_items` snapshots, and `payments`.

3. **Why is conditional `UPDATE orders SET ... WHERE id = $2 AND status = $3` checking `RowsAffected() == 1` better than read-check-write in Go?**
   In Go, reading `status == "PLACED"`, checking `if status == "PLACED"`, and then running `UPDATE orders SET status = 'ACCEPTED' WHERE id = $1` has a TOCTOU (time-of-check-to-time-of-use) race: two concurrent requests both observe `PLACED` and both overwrite the row, emitting duplicate `order_status_history` entries and potentially double-triggering side effects. Putting `AND status = $3` in the SQL `WHERE` clause forces PostgreSQL to evaluate the predicate atomically under the row's write lock: the winner sees `RowsAffected() == 1` (`200 OK`), and the loser sees `0` rows (`pgx.ErrNoRows` on `RETURNING`) and returns `409 CONFLICT`.

4. **Why is `POST /api/eval/actors` gated by `ENABLE_EVAL_HOOKS` instead of protected by a hardcoded password or always enabled?**
   That hook mints live JWTs and inserts `AVAILABLE` riders and open restaurants without authentication so automated evaluation tests can set up scenarios cleanly. If left exposed in production, anyone could create arbitrary accounts and impersonate actors. By gating route *registration* itself behind `ENABLE_EVAL_HOOKS=true`, the route does not even exist in production (`404 Not Found`), leaving zero attack surface.

---

## Day 3 — M3 & M4 (Rider GPS Ingestion, Async Dispatch & Zero Double-Assignment)

### Files Added / Modified
- **M3 (`internal/riders/`):** `store.go`, `service.go`, `handler.go`, `riders_test.go`
- **M4 (`internal/dispatch/`):** `queue.go`, `worker.go`, `service.go`, `handler.go`, `integration_test.go` (`//go:build integration`)
- **Wiring & hooks:** `internal/auth/service.go` (`RiderSeeder`), `internal/orders/service.go` (`DispatchEnqueuer`, `ActiveOrderTracker`, expire pending offers on `READY → CANCELLED`), `internal/server/server.go` (`NewApp`), `internal/server/routes.go`, `cmd/api/main.go` (background worker lifecycle + graceful shutdown)
- **Redis key alignment:** Standardized heartbeat TTL key name to **`rider:alive:<rider_id>`** (EX 60), superseding Day 2's `rider:hb:<id>` placeholder note.
- No changes to `migrations/001_init.sql`.

### Redis Key Schema (Hot State & Async Dispatch)
| Key | Type | TTL | Purpose |
| --- | --- | --- | --- |
| `riders:geo` | GEO (Sorted Set) | Managed (`ZREM` on `OFFLINE`) | Spatial index of rider `(lng, lat)` queried via `GEOSEARCH ... ASC` |
| `rider:alive:<rider_id>` | String (`"1"`) | `60s` | Heartbeat proving the rider pinged recently; expired riders are filtered out via `MGET` |
| `rider:pos:<rider_id>` | Hash (`lat`, `lng`, `updated_at`, optional `heading`, `speed_mps`) | `120s` | Fast point-in-time coordinate lookup for M5 tracking & ETA |
| `rider:active_orders:<rider_id>` | Set | Managed (`SADD`/`SREM`) | Active order IDs assigned to a rider so M5 publishes tracking updates without querying Postgres on every 5s ping |
| `rider:owner:<rider_id>` | String (`user_id`) | `600s` | Ownership cache so steady-state 5s GPS pings perform **zero** Postgres queries |
| `dispatch:queue` | List | Persistent until popped | FIFO queue (`LPUSH` on `READY`/re-queue, `BRPOP` 2s timeout on worker) |
| `dispatch:retry` | ZSET (score = Unix ms) | Managed (`ZREM` on promote) | Delayed retry backoff queue when no eligible rider is available |

### Global Lock Ordering (Deadlock Prevention)
Every multi-table transaction acquires row locks in the **exact same order**:
> **`riders` → `dispatch_offers` → `orders`**

- **Accept Offer (`dispatch.Service.AcceptOffer`):** locks `riders FOR UPDATE` (Step 1) → conditional `UPDATE dispatch_offers` (Step 2) → conditional `UPDATE orders` (Step 3) → `UPDATE riders` increment `active_orders` (Step 4) → `INSERT order_status_history` (Step 5).
- **Cancel `READY` Order (`orders.Service.TransitionOrderStatus`):** conditional `UPDATE dispatch_offers` (`PENDING → EXPIRED`) → conditional `UPDATE orders` (`READY → CANCELLED`).
- **Deliver / Cancel `ASSIGNED` Order (`orders.Service.TransitionOrderStatus`):** locks `riders FOR UPDATE` → conditional `UPDATE orders` → `UPDATE riders` decrement `active_orders` (flipping `BUSY → AVAILABLE` when `< capacity`).
- **Expiry Reaper (`dispatch.Worker.ReapExpiredOnce`):** locks only `dispatch_offers` using `FOR UPDATE SKIP LOCKED`, so it never blocks or deadlocks against an active accept transaction.

---

### Function-by-Function Reference

#### Package `internal/riders` (M3)

| Function / Method | Signature | Redis / SQL Used & Why | Failure / Rollback Behavior |
| --- | --- | --- | --- |
| `AliveKey` / `PosKey` / `ActiveOrdersKey` / `OwnerKey` | `func *(riderID string) string` | Deterministic Redis key constructors eliminating string typos across modules. | Pure string helpers. |
| `(*RedisLocationStore).SaveLocation` | `func (s *RedisLocationStore) SaveLocation(ctx context.Context, riderID string, ping LocationPing, now time.Time) error` | Single Redis `Pipeline()` executing `GEOADD riders:geo <lng> <lat> <id>` (lon first!), `SET rider:alive:<id> 1 EX 60`, `HSET rider:pos:<id> ...`, `EXPIRE rider:pos:<id> 120`. One network round-trip keeps 5s ping overhead sub-millisecond. | Returns wrapped error if `pipe.Exec` fails; nothing touches Postgres. |
| `(*RedisLocationStore).SetOffline` | `func (s *RedisLocationStore) SetOffline(ctx context.Context, riderID string) error` | Pipeline executing `ZREM riders:geo`, `DEL rider:alive:<id>`, `DEL rider:pos:<id>`. | Immediately removes rider from dispatch candidates and clears stale position. |
| `(*RedisLocationStore).NearbyAvailable` | `func (s *RedisLocationStore) NearbyAvailable(ctx context.Context, lat, lng, radiusKm float64, excludeIDs []string) ([]NearbyRider, error)` | Runs `GEOSEARCH ... FROMLONLAT ... BYRADIUS <r> km ASC WITHCOORD WITHDIST`, drops `excludeIDs`, then issues a **single `MGET`** across `rider:alive:<id>` keys (avoiding N `EXISTS` round-trips). | Any rider whose heartbeat key is `nil` (expired) is omitted from the result slice. |
| `(*RedisLocationStore).AddActiveOrder` / `RemoveActiveOrder` | `func (s *RedisLocationStore) *ActiveOrder(ctx context.Context, riderID, orderID string) error` | `SADD` / `SREM` on `rider:active_orders:<id>`. | Best-effort cache maintenance after Postgres commits. |
| `(*RedisLocationStore).CacheOwner` / `GetCachedOwner` | `func ...` | `SET rider:owner:<id> <user_id> EX 600` / `GET` (`redis.Nil` treated as cache miss). | Lets `UpdateLocation` authorize ownership with zero DB queries in steady state. |
| `(*Service).UpdateStatus` | `func (s *Service) UpdateStatus(ctx context.Context, actorID, role, riderID, rawStatus string) (Rider, error)` | Short `pgx.Tx` locking `riders FOR UPDATE`, checking ownership (`owner` or `admin`), blocking `AVAILABLE` if `active_orders >= capacity` (`409`), updating `status`. After commit caches owner and calls `SetOffline` if `OFFLINE`. | Rolls back on `403`/`404`/`409`; returns error if Redis cleanup fails on `OFFLINE`. |
| `(*Service).UpdateLocation` | `func (s *Service) UpdateLocation(ctx context.Context, actorID, role, riderID string, ping LocationPing) error` | Validates WGS-84 bounds + optional `heading` (`0..360`) + `speed_mps` (`>=0`); resolves ownership via Redis cache (Postgres fallback only on cache miss); writes solely to Redis pipeline; stages latest coord in `sync.Mutex`-guarded `dirtyPos` map. | Never writes to Postgres on the 5s hot path. |
| `(*Service).SeedActorLocation` | `func (s *Service) SeedActorLocation(ctx context.Context, riderID, userID string, lat, lng float64) error` | Implements `auth.RiderSeeder`: caches owner and saves initial Redis location right after `POST /api/eval/actors` commits. | Best-effort; failures log a warning without rolling back Postgres actors. |
| `(*Service).StartSnapshotSync` / `FlushSnapshotsOnce` | `func (s *Service) StartSnapshotSync(ctx context.Context, interval time.Duration)` / `FlushSnapshotsOnce(ctx) int` | Every 60s (and once on graceful shutdown), swaps `dirtyPos` under lock and updates `riders.last_lat/last_lng/last_seen_at` where `last_seen_at <= $3`. | Reduces 12 pings/min per rider to at most 1 Postgres write/min without delaying `/location`. |
| `HandleUpdateStatus` / `HandleUpdateLocation` | `func (s *Service) Handle*(w, r)` | Thin adapters for `PATCH /api/riders/{id}/status` and `POST /api/riders/{id}/location`. | Maps domain sentinels to standardized `httputil` envelopes (`400`/`403`/`404`/`409`). |

#### Package `internal/dispatch` (M4)

| Function / Method | Signature | Redis / SQL & Concurrency Pattern | Failure / Rollback Behavior |
| --- | --- | --- | --- |
| `(*RedisQueue).Enqueue` | `func (q *RedisQueue) Enqueue(ctx context.Context, orderID string) error` | `LPUSH dispatch:queue <order_id>` (paired with `BRPOP` gives FIFO order). | Called **after** Postgres `READY` commit (never inline dispatch in HTTP handler). |
| `(*RedisQueue).Pop` | `func (q *RedisQueue) Pop(ctx context.Context, timeout time.Duration) (string, bool, error)` | `BRPOP dispatch:queue <timeout>` (2s timeout so worker notices `ctx.Done()` quickly). | `redis.Nil`, `context.Canceled`, and `context.DeadlineExceeded` return `("", false, nil)`. |
| `(*RedisQueue).ScheduleRetry` | `func (q *RedisQueue) ScheduleRetry(ctx context.Context, orderID string, delay time.Duration) error` | `ZADD dispatch:retry <nowMs+delayMs> <order_id>` for backoff when no rider is free. | Prevents busy-looping or silently dropping `READY` orders. |
| `(*RedisQueue).PromoteDueRetries` | `func (q *RedisQueue) PromoteDueRetries(ctx context.Context, now time.Time, limit int64) (int, error)` | `ZRANGEBYSCORE -inf <nowMs> LIMIT 0 <limit>`, calls `ZREM` per item and `LPUSH`es **only if `ZREM == 1`**. | Safe across multiple worker goroutines/instances without needing Lua scripts. |
| `(*Worker).StartWorker` | `func (w *Worker) StartWorker(ctx context.Context)` | Loops promoting due retries, popping `dispatch:queue` with 2s timeout, and calling `DispatchOnce`. | On transient error, schedules retry with 5s backoff instead of dropping the order; exits cleanly on `ctx.Done()`. |
| `(*Worker).DispatchOnce` | `func (w *Worker) DispatchOnce(ctx context.Context, orderID string) error` | Checks `orders.status == 'READY'` & `rider_id IS NULL`, skips if unexpired `PENDING` offer exists, loads excluded `REJECTED`/`EXPIRED` riders, searches `3km → 7km → 15km` via `NearbyAvailable` + Postgres `AVAILABLE AND active_orders < capacity`, creates offer or schedules 5s retry. | Idempotent on duplicate queue deliveries. |
| `(*Worker).createOffer` | `func (w *Worker) createOffer(ctx context.Context, orderID, riderID string) error` | Short `pgx.Tx` re-checking `orders`, computing `COALESCE(MAX(attempt_number),0)+1`, inserting `dispatch_offers` using Postgres's own clock (`NOW() + ($4 * INTERVAL '1 second')`). | Postgres `23505` on partial unique `uq_dispatch_offers_one_pending_per_order` or `(order_id, attempt_number)` rolls back and returns `nil`. |
| `(*Worker).StartReaper` / `ReapExpiredOnce` | `func (w *Worker) ReapExpiredOnce(ctx context.Context) (int, error)` | Ticker (`1s`): runs `SELECT id, order_id ... WHERE status='PENDING' AND expires_at <= NOW() FOR UPDATE SKIP LOCKED LIMIT 50`, updates to `EXPIRED`, commits, then re-queues unique `order_id`s onto `dispatch:queue`. | `SKIP LOCKED` skips rows locked by in-flight accept transactions — zero blocking or deadlock. |
| `(*Service).ListRiderOffers` | `func (s *Service) ListRiderOffers(ctx context.Context, actorID, role, riderID string) ([]OfferView, error)` | Verifies rider ownership (`403`/`404`), joins `dispatch_offers` + `orders` + `restaurants` filtered to unexpired `PENDING` rows. | Returns `[]` (never `null`) with exact required `offer_id`, `order_id` keys plus backwards-compatible coords. |
| `(*Service).RejectOffer` | `func (s *Service) RejectOffer(ctx context.Context, actorID, riderID, offerID string) (string, error)` | Verifies ownership, executes conditional `UPDATE ... SET status='REJECTED' WHERE status='PENDING' AND expires_at > NOW() RETURNING order_id`, immediately re-queues `order_id`. | `pgx.ErrNoRows` returns `409 OFFER_EXPIRED_OR_CLAIMED`. |
| `(*Service).AcceptOffer` | `func (s *Service) AcceptOffer(ctx context.Context, actorID, riderID, offerID string) (AcceptResult, error)` | Atomic 5-step `pgx.Tx` in lock order **`riders → dispatch_offers → orders`**: (1) `SELECT ... FROM riders FOR UPDATE` (check owner, `AVAILABLE`, `active_orders < capacity`); (2) conditional `UPDATE dispatch_offers` (`RowsAffected()==1`); (3) conditional `UPDATE orders` (`RowsAffected()==1`); (4) increment `riders.active_orders` and flip to `BUSY` if `>= capacity`; (5) insert `order_status_history`. Updates Redis `rider:active_orders` after commit. | Any failed check returns `409` (`RIDER_UNAVAILABLE_OR_FULL`, `OFFER_EXPIRED_OR_CLAIMED`, or `ORDER_ALREADY_ASSIGNED`) and `defer tx.Rollback(ctx)` reverts all earlier steps atomically. |

---

### Likely Walkthrough Q&A (Day 3)

1. **How is zero double-assignment (Invariant 1) guaranteed under 20+ concurrent requests?**
   Defense-in-depth across three independent layers: (a) `AcceptOffer` executes a single PostgreSQL transaction locking `riders → dispatch_offers → orders`; Step 2 (`UPDATE dispatch_offers ... WHERE status = 'PENDING' AND expires_at > NOW()`) and Step 3 (`UPDATE orders ... WHERE status = 'READY' AND rider_id IS NULL`) both require `RowsAffected() == 1` — otherwise the entire transaction rolls back with `409`. (b) Even if two buggy workers raced on offer creation, the partial unique index `uq_dispatch_offers_one_pending_per_order` permits only one `PENDING` offer per order. (c) `uq_dispatch_offers_one_accepted_per_order` makes it physically impossible for PostgreSQL to commit two `ACCEPTED` offers for the same order.

2. **What happens if a rider hits `accept` at second 31 (after the 30-second timeout)?**
   Step 2 checks `AND expires_at > NOW()` using PostgreSQL's clock — not just whether the reaper has flipped the status yet! So even before the reaper ticks, the late accept gets `RowsAffected() == 0`, rolls back, and returns `409 OFFER_EXPIRED_OR_CLAIMED`. On its next 1-second sweep, the reaper marks that offer `EXPIRED` and pushes `order_id` back onto `dispatch:queue`, where the worker excludes the timed-out rider and offers the order to the next nearest available rider.

3. **Why does the expiry reaper use `SELECT ... FOR UPDATE SKIP LOCKED` instead of plain `FOR UPDATE`?**
   If a rider is in the middle of accepting an offer right as `expires_at` passes, that offer row is already locked by the accept transaction. Plain `FOR UPDATE` would block the entire reaper batch waiting on that row (and risk lock-order inversion deadlocks if the accept holds `riders` first). `SKIP LOCKED` tells PostgreSQL to immediately skip any locked row and reap all other expired offers in the batch; if the accept ends up rolling back, the next 1-second sweep picks up that skipped row cleanly.

4. **Why do 5-second rider GPS pings hit Redis instead of PostgreSQL?**
   For 1,500 active peak-hour riders pinging every 5 seconds, Postgres would absorb ~300 `UPDATE` writes/sec (~26M dead tuples/day, index bloat, WAL churn, autovacuum pressure) plus slow spatial scans, and we'd still hit Postgres for ownership checks unless cached. Pipelining `GEOADD` + `SET EX 60` + `HSET` into Redis updates in-memory in place with zero dead tuples, expires stale riders automatically via TTL, answers `GEOSEARCH` in sub-millisecond time, and batches coarse `last_lat`/`last_lng`/`last_seen_at` snapshots to Postgres at most once every 60 seconds.

5. **What happens if the API process crashes right after `orders` commits `READY` but before Redis `LPUSH dispatch:queue` executes?**
   Because `LPUSH` runs right after `tx.Commit(ctx)` (two separate systems — no 2PC between Postgres and Redis), a crash or Redis outage in that millisecond window leaves the order committed as `READY` with `rider_id IS NULL` and absent from `dispatch:queue`. Our current code logs that failure loudly and avoids rolling back/faking a `500` on an already-committed order. In production hardening, you solve this cleanly with the **Transactional Outbox** pattern: inside the same Postgres transaction that sets `status = 'READY'`, insert a row into an `outbox_events` table; a background relay goroutine polls unsent outbox rows (`FOR UPDATE SKIP LOCKED`), `LPUSH`es them to Redis, and marks them published (guaranteed at-least-once delivery, safe because `DispatchOnce` is idempotent).

---

## Day 4 — M5 & M6 (Realtime SSE Tracking & ETA, Signed Payment Webhooks)

### Files Added / Modified
- **Config:** `internal/config/config.go`, `internal/config/config_test.go`, `.env.example` (added `AVG_SPEED_KMH`, default `22.0`)
- **M5 (`internal/tracking/`):** `eta.go`, `service.go`, `handler.go`, `eta_test.go`, `integration_test.go` (`//go:build integration`)
- **M6 (`internal/payments/`):** `webhook.go`, `handler.go`, `webhook_test.go`, `integration_test.go` (`//go:build integration`)
- **Cross-module wiring:** `internal/riders/store.go` (clear `rider:active_orders_warm:<id>` on `AddActiveOrder`/`RemoveActiveOrder`), `internal/riders/service.go` (`TrackingPublisher` hook on `UpdateLocation`), `internal/orders/service.go` (`StatusEventPublisher` hook on `TransitionOrderStatus`), `internal/dispatch/service.go` (`StatusEventPublisher` hook on `AcceptOffer`), `internal/server/server.go`, `internal/server/routes.go`
- **Docs:** `Schema.md` (standardized `order:track:<order_id>`, `rider:alive:<rider_id>`, and exact `int64` minor-unit `data.amount` webhook contract)
- No changes to `migrations/001_init.sql`.

---

### Function-by-Function Reference

#### Package `internal/tracking` (M5)

| Function / Method | Signature | Design Rationale & Backend Pattern |
| --- | --- | --- |
| `HaversineDistanceKm` | `func HaversineDistanceKm(lat1, lng1, lat2, lng2 float64) float64` | Pure-Go great-circle distance (`R = 6371.0 km`), clamping `a` to `[0, 1]` before `math.Sqrt` so floating-point rounding at antipodal points never produces `NaN`. |
| `ComputeETASeconds` | `func ComputeETASeconds(distanceKm, avgSpeedKmh float64) int` | Returns `0` for non-positive distances, defaults speed to `22 km/h` if `<= 0`, and rounds up (`math.Ceil`) to whole seconds. |
| `Channel` / `ActiveOrdersWarmKey` | `func *(id string) string` | Standardizes Redis Pub/Sub channel `order:track:<order_id>` and 30s idle sentinel `rider:active_orders_warm:<rider_id>`. |
| `(*Service).PublishRiderLocation` | `func (s *Service) PublishRiderLocation(ctx, riderID, lat, lng, updatedAt) error` | Called after `SaveLocation` on `POST /api/riders/{id}/location`. Reads `SMEMBERS rider:active_orders:<id>` (falling back to Postgres only on cold miss — idle riders stay cached via `warm` key!), computes distance + ETA to restaurant (`ASSIGNED`) or delivery point (`PICKED_UP`), and `PUBLISH`es JSON to `order:track:<order_id>`. |
| `(*Service).PublishStatusEvent` | `func (s *Service) PublishStatusEvent(ctx, orderID, status, riderID, updatedAt) error` | Broadcasts status transitions (`ACCEPTED`, `READY`, `ASSIGNED`, `PICKED_UP`, `DELIVERED`, `CANCELLED`). Enriches `ASSIGNED`/`PICKED_UP` with latest rider coords (`HGETALL rider:pos:<id>` or Postgres fallback). |
| `(*Service).Subscribe` | `func (s *Service) Subscribe(ctx, orderID) (*redis.PubSub, error)` | Subscribes to `order:track:<order_id>` and awaits `Receive(ctx)` *before* snapshot read so no event published mid-read is dropped. |
| `(*Service).AuthorizeAndSnapshot` | `func (s *Service) AuthorizeAndSnapshot(ctx, actorID, role, orderID) (TrackingEvent, error)` | Authorizes customer owner, restaurant owner, assigned rider, or admin (`404`/`403` before SSE headers are written). Reads latest coords from `HGETALL rider:pos:<id>` (Postgres `last_lat/last_lng` fallback) and computes ETA. |
| `(*Service).HandleTrackOrder` | `func (s *Service) HandleTrackOrder(w, r)` | Checks `http.Flusher`, clears global `WriteTimeout` via `http.NewResponseController(w).SetWriteDeadline(time.Time{})` (works through `loggingMiddleware` thanks to `statusRecorder.Unwrap()`), emits SSE headers + `event: snapshot` + live `event: update` + `: keepalive` every 15s, and cleans up `pubsub.Close()` + `ticker.Stop()` on `r.Context().Done()` so no goroutines leak. |

**Why Redis Pub/Sub beats an in-memory map of Go channels:** An in-memory `map[orderID][]chan` breaks the moment you run 2+ API replicas behind a load balancer (a rider ping hitting Replica A would never reach a customer connected to Replica B). Redis Pub/Sub fans out across every replica seamlessly while keeping SSE handlers completely stateless.

#### Package `internal/payments` (M6)

| Function / Method | Signature | Security & Transaction Rationale |
| --- | --- | --- |
| `ParseAndVerifySignature` | `func ParseAndVerifySignature(header string, rawBody []byte, secret string, now time.Time) (time.Time, error)` | Strictly parses `t=<unix>,v1=<hex>`, rejects timestamps older than `300s` or `>60s` in the future (`401 SIGNATURE_EXPIRED`), computes HMAC-SHA256 over `"<t>.<rawBody>"`, and compares decoded digests with constant-time **`hmac.Equal`** (never `==`, which leaks prefix match timing). |
| `(*Service).ProcessWebhook` | `func (s *Service) ProcessWebhook(ctx, rawBody, sigHeader) (WebhookResult, error)` | Verifies signature on exact `rawBody` **before** unmarshaling JSON; validates `id`, `type`, `data.order_id`, and `data.amount >= 0`; inside one `pgx.Tx`: (1) `INSERT INTO processed_webhooks ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id` (`200 duplicate_ignored` on replay); (2) `SELECT ... FROM orders FOR UPDATE` + exact `int64` `data.amount == orders.total_paise` (`422 AMOUNT_MISMATCH` rolls back cleanly); (3) `payment.succeeded` upserts `payments` as `SUCCEEDED`, conditionally updates `PENDING_PAYMENT\|PLACED → ACCEPTED` checking `RowsAffected() == 1`, inserts `order_status_history` (`actor_role='system'`), publishes `ACCEPTED` after commit; (4) `payment.failed` upserts `FAILED` and keeps order out of `ACCEPTED`. |
| `(*Service).HandleWebhook` | `func (s *Service) HandleWebhook(w, r)` | Registered at locked path `POST /api/payments/webhook` with **no JWT middleware**. Reads exact bytes via `io.ReadAll(http.MaxBytesReader(w, r.Body, MaxWebhookBytes))` before any JSON parsing (never `json.NewDecoder` on the body stream). |

---

### How to Test `POST /api/payments/webhook` Manually

#### Bash / Git Bash (`curl` + `openssl`)
```bash
SECRET="whsec_aiopen_r2_test"
ORDER_ID="<YOUR_ORDER_ID>"
AMOUNT_PAISE=59800   # must match orders.total_paise exactly (integer paise)
TS=$(date +%s)
BODY="{\"id\":\"evt_manual_${TS}\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"${ORDER_ID}\",\"amount\":${AMOUNT_PAISE}}}"
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $2}')

curl -i -X POST "http://localhost:8081/api/payments/webhook" \
  -H "Content-Type: application/json" \
  -H "X-Signature: t=${TS},v1=${SIG}" \
  --data-raw "$BODY"
```

#### Windows PowerShell
```powershell
$secret = "whsec_aiopen_r2_test"
$orderId = "<YOUR_ORDER_ID>"
$amountPaise = 59800
$ts = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$body = "{`"id`":`"evt_manual_$ts`",`"type`":`"payment.succeeded`",`"data`":{`"order_id`":`"$orderId`",`"amount`":$amountPaise}}"
$hmac = [System.Security.Cryptography.HMACSHA256]::new([System.Text.Encoding]::UTF8.GetBytes($secret))
$sigBytes = $hmac.ComputeHash([System.Text.Encoding]::UTF8.GetBytes("$ts.$body"))
$sig = ($sigBytes | ForEach-Object { $_.ToString("x2") }) -join ""

Invoke-RestMethod -Method Post -Uri "http://localhost:8081/api/payments/webhook" `
  -ContentType "application/json" `
  -Headers @{ "X-Signature" = "t=$ts,v1=$sig" } `
  -Body $body
```

*(Note: Re-sending the exact same command returns `{"status":"duplicate_ignored"}` with HTTP `200` and zero duplicate mutations. Changing even a single space in `$body` without recomputing `$sig` returns HTTP `401`.)*

---

### Likely Walkthrough Q&A (Day 4)

1. **Why choose Server-Sent Events (SSE) instead of WebSockets for customer order tracking?**
   Live delivery tracking is strictly **server → client** one-way streaming (customers watch the rider; they don't stream telemetry back). SSE runs over standard HTTP/1.1+ with zero upgrade handshake, native browser `EventSource` auto-reconnect, plain middleware compatibility, and simple proxy headers (`X-Accel-Buffering: no`)—whereas WebSockets add bidirectional framing, custom ping/pong heartbeats, and sticky-connection complexity we don't need.

2. **Why does HMAC verification break if you unmarshal JSON and re-marshal it before checking the signature?**
   JSON is not canonical on the wire: `{"a":1, "b":2}` and `{"b":2,"a":1}` decode to the same struct, yet differ at the byte level. HMAC-SHA256 is cryptographically sensitive to even 1 changed bit (whitespace, key order, `100` vs `100.0`). Reading the raw HTTP body bytes once (`io.ReadAll`) and hashing `"<t>.<rawBody>"` guarantees we verify the exact bytes the sender signed.

3. **What is the difference between a replay attack and duplicate webhook delivery, and how do we defend against both?**
   - A **replay attack** is an attacker capturing a valid signed request and resending it later. Our timestamp freshness check (`-60s` future .. `+300s` old) signed inside `"<t>.<rawBody>"` prevents old payloads from passing signature verification, and changing `t` invalidates the HMAC.
   - A **duplicate delivery** is a legitimate provider retrying the same event inside that 5-minute window (e.g., after a network timeout). Our `processed_webhooks` primary-key dedup (`INSERT ... ON CONFLICT (event_id) DO NOTHING`) ensures the event mutates `payments` and `orders` at most once.

4. **Why is Haversine ETA approximate compared to a road-routing engine?**
   Haversine computes straight-line ("as the crow flies") great-circle distance over a sphere divided by a constant city speed (`22 km/h`). It ignores one-way streets, river bridges, flyovers, turn delays, and live traffic congestion—so it is fast, free, and deterministic for our MVP, while production systems keep Redis `GEOSEARCH` for coarse filtering and call a road-routing engine (e.g., OSRM/Valhalla/Google Directions) for road-network ETAs.

---

## Day 5 — M7 (Grounded AI Support), `/docs` OpenAPI, Hardening & Load Tests

### Files Added / Modified
- **M7 (`internal/support/`):** `classifier.go`, `tools.go`, `llm.go`, `service.go`, `handler.go`, `classifier_test.go`, `llm_test.go`, `integration_test.go` (`//go:build integration`)
- **OpenAPI docs (`internal/server/`):** `openapi.yaml`, `docs.go` (`//go:embed openapi.yaml`), `routes.go`, `server.go`, `routes_test.go` (`TestDocsEndpoints`)
- **Config & graceful shutdown:** `internal/config/config.go` (`LLM_BASE_URL`, `LLM_MODEL`), `.env.example`, `internal/database/database.go` (`ClosePostgres`, `CloseRedis`), `cmd/api/main.go` (`15s` shutdown sequence)
- **Goroutine leak check & load tests:** `internal/dispatch/leak_test.go` (`//go:build integration`), `tests/load/dispatch.js` (k6), `tests/load/verify_invariants.sql`, `Makefile` (`verify` target)

### Function-by-Function Reference

#### Package `internal/support` (M7)

| Function / Method | Signature | Responsibility & Safety Rationale |
| --- | --- | --- |
| `DefaultDelayThresholds` | `func DefaultDelayThresholds() DelayThresholds` | City SLA defaults (`payment=300s`, `restaurant_accept=180s`, `kitchen=900s`, `dispatch_wait=180s`, `pickup=600s`, `transit=1200s`). |
| `ClassifyDelay` | `func ClassifyDelay(order, history, offers, now, thresholds) DelayClassification` | Pure-Go deterministic analyzer computing per-stage durations in seconds (using `now` for active stages and `cancelled_at` for cancelled orders). Selects highest `duration / threshold` breach ratio; flags `NO_RIDER_AVAILABLE` when stuck in `READY` with expired offers; handles M6's `placed_at == accepted_at` (`0s`) cleanly. |
| `ToolDefinitions` | `func ToolDefinitions() []ToolDefinition` | Exposes strictly read-only JSON-Schema definitions (`get_order_status`, `get_dispatch_timeline`, `get_rider_live_location`) — zero mutating SQL is ever advertised. |
| `(*Service).authorizeOrder` | `func (s *Service) authorizeOrder(ctx, orderID, req) error` | Shared RBAC check (`customer` owner, `restaurant` owner, assigned `rider`, or `admin`). Invoked both in `Ask` (before LLM calls) and inside every tool. |
| `(*Service).GetOrderStatus` | `func (s *Service) GetOrderStatus(ctx, orderID, req) (OrderStatusToolOutput, error)` | Read-only `SELECT` over `orders LEFT JOIN payments` returning status, timestamps, payment status, and `total_paise`. |
| `(*Service).GetDispatchTimeline` | `func (s *Service) GetDispatchTimeline(ctx, orderID, req) (DispatchTimelineToolOutput, error)` | Read-only load of `order_status_history` + `dispatch_offers` + `ClassifyDelay` output. |
| `(*Service).GetRiderLiveLocation` | `func (s *Service) GetRiderLiveLocation(ctx, orderID, req) (RiderLocationToolOutput, error)` | Reads Redis `HGETALL rider:pos:<rider_id>` (fallback Postgres `last_lat/last_lng`) and computes Haversine distance & ETA to next waypoint. |
| `NewOpenAICompatibleProvider` / `(*OpenAICompatibleProvider).Answer` | `func (p *OpenAICompatibleProvider) Answer(ctx, req) (LLMResponse, error)` | Stdlib `net/http` tool-calling client capped at **3 turns** and a strict **10s timeout**. Calls `req.ExecTool(ctx, tc.Function.Name)`, ignoring any hallucinated `order_id` argument emitted by the model. |
| `buildFallbackAnswer` | `func buildFallbackAnswer(facts, delay) string` | Deterministic plain-English answer rendered strictly from the 3 tool outputs when `LLM_API_KEY` is empty (or upstream LLM fails), tagged `model_used: "fallback-rule-based"`. |
| `(*Service).Ask` / `(*Service).HandleAsk` | `func (s *Service) Ask(...)` / `func (s *Service) HandleAsk(w, r)` | Strict JSON decode on `POST /api/support/ask`, ownership check first, gathers grounded facts via tools, runs LLM or fallback, returns `{answer, grounded_facts, delay_classification, tool_calls_used, model_used}`. |

#### OpenAPI Docs, Shutdown & Load Verification

| Component | Symbol / Path | Purpose |
| --- | --- | --- |
| `internal/server/docs.go` | `HandleOpenAPISpec`, `HandleDocsUI` | Embeds `internal/server/openapi.yaml` via `//go:embed`. Serves raw YAML at `GET /docs/openapi.yaml` (`application/yaml`) and Swagger UI HTML viewer at `GET /docs` (`text/html`) with an offline fallback link. |
| `internal/database/database.go` | `ClosePostgres()`, `CloseRedis()` | Nil-safe, idempotent split shutdown methods preserving `Close()` compatibility. |
| `cmd/api/main.go` | `run()` | Executes strict shutdown order on `SIGINT`/`SIGTERM`: `cancelWorkers()` → `app.HTTPServer.Shutdown(15s)` → `wg.Wait()` → `db.ClosePostgres()` → `db.CloseRedis()`. |
| `internal/dispatch/leak_test.go` | `TestWorkerAndReaperNoGoroutineLeakIntegration` | Asserts `runtime.NumGoroutine()` returns to baseline after cancelling `StartWorker` and `StartReaper`. *(Optional production profiling: run `net/http/pprof` on a private localhost-only admin port such as `127.0.0.1:6060` — never on the public API mux.)* |
| `tests/load/dispatch.js` | k6 scenarios | Drives 100 riders sending 5s pings, 300 orders over 2 min w/ `Idempotency-Key` retries, signed `payment.succeeded` webhooks (`k6/crypto`), `POST /status` (`READY`), offer polling, and concurrent duplicate accept races. |
| `tests/load/verify_invariants.sql` | `DO $$ ... $$` | Fails loudly with `RAISE EXCEPTION` if any duplicate `ACCEPTED`, multi-`PENDING`, rider capacity breach, illegal history transition, duplicate payment, or duplicate webhook exists. |

---

## Missing Requirements, Hardening & Bonus Challenges (Rate Limiting, Surge, Batching)

### Summary of Changes

1. **Contract & Invariant Hardening**
   - **`(Order).MarshalJSON` (`internal/orders/service.go`)**: Emits both `total_paise` and `total` (exact minor-unit integer paise) on every order response (`POST /api/orders`, idempotent replays, `GET /api/orders/:id`, `POST /api/orders/:id/status`) using a local `type orderAlias Order` to avoid infinite recursion while guaranteeing zero missed serialization sites.
   - **M6 Payment Gate (`internal/orders/service.go`, `internal/orders/handler.go`)**: Inside `TransitionOrderStatus`, transitioning to `ACCEPTED` locks `payments` (`SELECT status FROM payments WHERE order_id = $1 FOR UPDATE`) **before** updating `orders`, matching `internal/payments/webhook.go` (`payments -> orders`) to prevent deadlocks. Returns `409 PAYMENT_REQUIRED` unless `payments.status == 'SUCCEEDED'`.
   - **M3 Silent-Rider Postgres Sync (`internal/riders/store.go`, `internal/riders/service.go`, `cmd/api/main.go`)**: `MarkStaleOfflineOnce` queries idle `AVAILABLE` riders (`active_orders = 0`) whose `last_seen_at` is older than 60s, double-checks Redis `MGET rider:alive:<id>` via `HasAliveKeys` (preventing false offlines when a ping landed before the 60s snapshot flush), then flips stale rows to `OFFLINE` in Postgres and calls `SetOffline` in Redis. Runs every 15s via `StartStaleRiderReaper` under the main `sync.WaitGroup`.
   - **Docs & OpenAPI**: Replaced boilerplate `README.md` with full setup, endpoint catalog, and explicit SSE protocol documentation (`event: snapshot`, `event: update`, `: keepalive`). Updated both `internal/server/openapi.yaml` and `openapi.json` with `total`, `surge_multiplier`, `detour_km`, `429 RATE_LIMITED`, and `GET /api/ops/surge`.

2. **Bonus 1 — Rate Limiting (`internal/server/ratelimit.go`)**
   - **`RedisRateLimiter.Allow`**: Uses an atomic Lua script (`INCR` + conditional `PEXPIRE` on `current == 1` or `pttl < 0`) so concurrent callers never race between increment and TTL assignment.
   - **`MemoryRateLimiter.Allow`**: Mutex-guarded in-process fixed-window fallback used in Redis-less tests, with opportunistic expired-key cleanup above 4096 keys.
   - **`rateLimitMiddleware`**: Sets `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After` on `429 RATE_LIMITED`. Fails open on transient Redis errors so a cache hiccup never blocks orders.
   - **Exemptions**: `/health`, `/docs`, `/docs/openapi.yaml`, `/api/eval/actors`, and `/api/payments/webhook` (HMAC-verified retries must never be throttled).

3. **Bonus 2 — Surge-Aware Assignment (`internal/dispatch/surge.go`, `migrations/002_surge_and_batching.sql`)**
   - **`ZoneKey(lat, lng)`**: Maps coordinates into deterministic `0.02°` (~2.2 km) cells without requiring PostGIS.
   - **`ComputeSurge(demand, supply, baseRetry)`**: Computes `ratio = demand / max(supply, 1)` and assigns `1.0×` (≤1.0), `1.25×` (>1.0), `1.5×` (>2.0, start radius `5 km`, retry `3s`), or `2.0×` (>3.0, start radius `7 km`, retry `2s`).
   - **`ScoreCandidate(distanceKm, activeOrders, surgeMultiplier, detourKm, batchBonusKm)`**: Ranks eligible riders (lower is better), penalizing loaded riders during surge so work spreads across idle riders unless a batch has minimal detour.
   - **`ComputeZoneSurge` & `GET /api/ops/surge`**: Admin-only ops endpoint reporting live zone demand/supply and effective parameters.

4. **Bonus 3 — Route-Aware 2-Order Batching (`internal/dispatch/batching.go`, `internal/dispatch/worker.go`, `internal/dispatch/service.go`)**
   - **`EvaluateBatch`**: Reuses `tracking.HaversineDistanceKm` and `tracking.ComputeETASeconds`. Requires `active.Status == "ASSIGNED"`, pickup distance `<= 1.5 km`, evaluates both pickup and dropoff sequences (`active_first` vs `candidate_first`), and rejects if **either** customer's added distance (`max(activeExtraKm, candExtraKm)`) exceeds `2.0 km` or added ETA exceeds `600s`.
   - **`findBestEligibleRider`**: Cross-checks Postgres `status = 'AVAILABLE' AND active_orders < capacity`, batch-loads active orders in a single SQL query for riders with `active_orders == 1`, and persists `surge_multiplier` + `detour_km` on `dispatch_offers`.
   - **`AcceptOffer`**: Preserves exact lock order `riders -> dispatch_offers -> orders`. When `activeOrders == 1`, links both orders via a shared `orders.batch_id` inside the same atomic transaction.

### Walkthrough Q&A

1. **Why check `payments` with `FOR UPDATE` before updating `orders` in `TransitionOrderStatus`?**
   Because `internal/payments/webhook.go` updates `payments` before updating `orders`. Locking `payments -> orders` in both transactions prevents a cycle in the Postgres wait-for graph (deadlock) when a webhook and a manual status call arrive simultaneously.
2. **Why does `MarkStaleOfflineOnce` check Redis `rider:alive:<id>` before marking a Postgres rider `OFFLINE`?**
   Because high-frequency 5s pings only flush `riders.last_seen_at` to Postgres every 60s. A rider actively pinging could briefly have a stale Postgres timestamp; checking `MGET rider:alive:<id>` ensures we never kick an active rider offline.
3. **Why does the rate limiter use a Redis Lua script instead of `INCR` followed by `EXPIRE`?**
   Two separate commands leave a crash/timeout window where `INCR` succeeds and `EXPIRE` never runs, permanently locking out that key. Executing both inside a Lua script makes the increment-and-TTL transition atomic on Redis's single-threaded event loop.
4. **Can batching or surge ever cause double-assignment or capacity overflow?**
   No. Surge and batching only change *candidate selection* inside the background worker. Final assignment still goes through `AcceptOffer`'s single atomic transaction with `riders -> dispatch_offers -> orders` locking, `active_orders < capacity`, conditional `UPDATE ... WHERE`, partial unique indexes on `dispatch_offers`, and `CHECK (active_orders <= capacity)`.
