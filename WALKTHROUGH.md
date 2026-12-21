# Tomato Live — Walkthrough Guide

This document is updated after every day's work so every function, method, SQL constraint, and concurrency decision can be explained clearly line by line.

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
