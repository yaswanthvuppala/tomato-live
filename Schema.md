# Tomato Live — Database Schema & Architecture Reference

This document is the authoritative schema reference for **Tomato Live**, a single-city food delivery dispatch and live-tracking backend engineered for **50,000 orders/day**. Source migration: [migrations/001_init.sql](migrations/001_init.sql).

### Legend
- **Milestones:** `M1` Auth/RBAC · `M2` Orders & Catalog · `M3` Riders & GPS · `M4` Dispatch Engine · `M5` Live Tracking · `M6` Payments Webhook · `M7` AI Support & Delay Classifier
- **Invariants:** `I1` Zero double-assignment · `I2` Zero capacity overflow · `I3` Strict idempotency & legal state flow · `I4` High-frequency live GPS + ETA without hammering PostgreSQL

---

## 1. Entity-Relationship Diagram

```mermaid
erDiagram
    users ||--o{ restaurants : "owns (owner_id)"
    users ||--o| riders : "profile (user_id)"
    users ||--o{ orders : "places (customer_id)"
    users ||--o{ idempotency_keys : "scopes (user_id)"
    users ||--o{ order_status_history : "acts (actor_id, nullable for system)"

    restaurants ||--o{ menu_items : "offers (restaurant_id)"
    restaurants ||--o{ orders : "fulfills (restaurant_id)"

    riders ||--o{ orders : "delivers (rider_id)"
    riders ||--o{ dispatch_offers : "receives (rider_id)"

    orders ||--|{ order_items : "contains (order_id)"
    menu_items ||--o{ order_items : "referenced by (menu_item_id)"
    orders ||--o{ order_status_history : "audits (order_id)"
    orders ||--o{ dispatch_offers : "dispatches (order_id)"
    orders ||--|| payments : "settled by (order_id)"
    orders ||--o{ processed_webhooks : "correlates (order_id)"

    users {
        uuid id PK
        text email UK
        text password_hash
        text name
        text role
        timestamptz created_at
    }

    restaurants {
        uuid id PK
        uuid owner_id FK
        text name
        double lat
        double lng
        boolean is_open
        timestamptz created_at
    }

    menu_items {
        uuid id PK
        uuid restaurant_id FK
        text name
        bigint price_paise
        boolean is_available
        timestamptz created_at
    }

    riders {
        uuid id PK
        uuid user_id FK, UK
        text vehicle_type
        text status
        int active_orders
        int capacity
        double last_lat
        double last_lng
        timestamptz last_seen_at
        timestamptz updated_at
    }

    orders {
        uuid id PK
        uuid customer_id FK
        uuid restaurant_id FK
        uuid rider_id FK
        text status
        bigint total_paise
        double delivery_lat
        double delivery_lng
        text delivery_address
        timestamptz created_at
        timestamptz placed_at
        timestamptz accepted_at
        timestamptz ready_at
        timestamptz assigned_at
        timestamptz picked_up_at
        timestamptz delivered_at
        timestamptz cancelled_at
        timestamptz updated_at
    }

    order_items {
        uuid id PK
        uuid order_id FK
        uuid menu_item_id FK
        text item_name_snapshot
        bigint unit_price_paise
        int quantity
    }

    order_status_history {
        bigserial id PK
        uuid order_id FK
        text from_status
        text to_status
        uuid actor_id FK
        text actor_role
        text reason
        timestamptz created_at
    }

    dispatch_offers {
        uuid id PK
        uuid order_id FK
        uuid rider_id FK
        int attempt_number
        text status
        timestamptz offered_at
        timestamptz expires_at
        timestamptz responded_at
    }

    payments {
        uuid id PK
        uuid order_id FK, UK
        text provider_payment_id UK
        bigint amount_paise
        text currency
        text status
        timestamptz created_at
        timestamptz updated_at
    }

    idempotency_keys {
        bigserial id PK
        text idempotency_key
        uuid user_id FK
        text endpoint
        text request_hash
        int status_code
        jsonb response_body
        timestamptz created_at
        timestamptz expires_at
    }

    processed_webhooks {
        text event_id PK
        text provider
        text event_type
        uuid order_id FK
        timestamptz signature_timestamp
        text payload_sha256
        timestamptz processed_at
    }
```

---

## 2. Table-by-Table & Column-by-Column Rationale

> Every timestamp uses `TIMESTAMPTZ` (never bare `TIMESTAMP`) so UTC ordering stays invariant across containers and evaluator environments. Every monetary value uses `BIGINT` in **paise** (1 INR = 100 paise) to eliminate IEEE-754 rounding errors and 32-bit overflow.

### 2.1 `users`
Authentication and RBAC actor table shared across customers, restaurant owners, riders, and admins.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Non-enumerable actor identifier safe to expose in JWT `sub`, URLs, and eval responses; native to PostgreSQL 16 (no extension needed). | M1 |
| `email` | `TEXT` | `NOT NULL UNIQUE` | Login handle; paired with `uq_users_email_lower` so case variants (`Alice@` vs `alice@`) cannot duplicate accounts. | M1, I3 |
| `password_hash` | `TEXT` | `NOT NULL` | Stores salted password hash (never plaintext); `TEXT` accommodates bcrypt/argon2 strings without length truncation. | M1 |
| `name` | `TEXT` | `NOT NULL` | Display name for API responses and support context. | M1, M7 |
| `role` | `TEXT` | `NOT NULL CHECK (role IN ('customer','restaurant','rider','admin'))` | Explicit enum-like `CHECK` enforces RBAC roles at the DB layer without rigid Postgres `ENUM` migration pain. | M1 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Account creation audit timestamp in UTC. | M1 |

### 2.2 `restaurants`
Stores restaurant ownership and fixed pickup coordinates for dispatch proximity queries and ETA calculations.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Opaque external restaurant ID used in catalog and order creation payloads. | M2, M4 |
| `owner_id` | `UUID` | `NOT NULL REFERENCES users(id) ON DELETE RESTRICT` | Ties a restaurant to its managing user for RBAC checks (`POST /api/orders/:id/status`); `RESTRICT` prevents orphaned restaurants. | M1, M2 |
| `name` | `TEXT` | `NOT NULL` | Human-readable restaurant name for menus and support answers. | M2, M7 |
| `lat` | `DOUBLE PRECISION` | `NOT NULL CHECK (lat BETWEEN -90 AND 90)` | Pickup latitude for Redis `GEOSEARCH` dispatch center and Haversine ETA calculation; range check blocks swapped/corrupt coords. | M4, M5 |
| `lng` | `DOUBLE PRECISION` | `NOT NULL CHECK (lng BETWEEN -180 AND 180)` | Pickup longitude paired with `lat`; range check enforces valid WGS-84 bounds. | M4, M5 |
| `is_open` | `BOOLEAN` | `NOT NULL DEFAULT TRUE` | Gates new order acceptance when a kitchen closes temporarily. | M2 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Audit timestamp. | M2 |

### 2.3 `menu_items`
Catalog of orderable dishes per restaurant.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Stable item identifier referenced by order payloads and `order_items`. | M2 |
| `restaurant_id` | `UUID` | `NOT NULL REFERENCES restaurants(id) ON DELETE CASCADE` | Scopes menu items to one restaurant; deleting a restaurant removes its menu entries. | M2 |
| `name` | `TEXT` | `NOT NULL` | Dish label displayed to customers and snapshotted onto `order_items`. | M2 |
| `price_paise` | `BIGINT` | `NOT NULL CHECK (price_paise >= 0)` | Exact integer unit price in paise (maps cleanly to Go `int64`); prevents negative pricing and float drift. | M2, M6 |
| `is_available` | `BOOLEAN` | `NOT NULL DEFAULT TRUE` | Allows toggling out-of-stock dishes without breaking FK history from old `order_items`. | M2 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Audit timestamp. | M2 |

### 2.4 `riders`
Durable rider profile, availability state, load counter, and capacity backstop.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Rider identifier used in `/api/riders/:id/...` routes and Redis `GEO` member keys. | M3, M4, M5 |
| `user_id` | `UUID` | `NOT NULL UNIQUE REFERENCES users(id) ON DELETE RESTRICT` | Enforces a 1:1 link between a rider account and its `users` auth record. | M1, M3 |
| `vehicle_type` | `TEXT` | `NOT NULL DEFAULT 'bike' CHECK (length(trim(vehicle_type)) > 0)` | Informs speed assumptions (ETA) without locking out future vehicle types via a strict enum. | M3, M5 |
| `status` | `TEXT` | `NOT NULL DEFAULT 'OFFLINE' CHECK (status IN ('OFFLINE','AVAILABLE','BUSY'))` | Durable shift state; dispatch only selects riders marked `AVAILABLE` (and online in Redis heartbeat). | M3, M4 |
| `active_orders` | `INTEGER` | `NOT NULL DEFAULT 0 CHECK (active_orders >= 0)` | Atomic counter incremented inside the offer-accept tx and decremented on delivery/cancellation; never negative. | M4, I2 |
| `capacity` | `INTEGER` | `NOT NULL DEFAULT 2 CHECK (capacity > 0)` | Maximum concurrent active orders allowed for this rider (set via `rider_capacity` in `/api/eval/actors`). | M4, I2 |
| `last_lat` | `DOUBLE PRECISION` | `NULL CHECK (last_lat IS NULL OR (last_lat BETWEEN -90 AND 90))` | Coarse/snapshot latitude persisted only on key milestones or infrequent flushes — **not** updated every 5s. | M3, M5, I4 |
| `last_lng` | `DOUBLE PRECISION` | `NULL CHECK (last_lng IS NULL OR (last_lng BETWEEN -180 AND 180))` | Paired with `last_lat`; table check `chk_riders_last_coords_pair` guarantees both are NULL or both present. | M3, M5, I4 |
| `last_seen_at` | `TIMESTAMPTZ` | `NULL` | Timestamp of last durable rider presence snapshot (cold fallback when Redis TTL key expires). | M3, M7, I4 |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Tracks last durable state mutation for debugging and stale-state checks. | M3, M4 |

**Table-level constraints:**
- `chk_riders_capacity CHECK (active_orders <= capacity)` — Hard DB backstop guaranteeing **Invariant 2** even if application logic ever had a bug.
- `chk_riders_last_coords_pair CHECK ((last_lat IS NULL) = (last_lng IS NULL))` — Prevents half-populated coordinates.

### 2.5 `orders`
Authoritative source of truth for every delivery order, its assigned rider, its state machine status, and explicit lifecycle timestamps.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | External order identifier for `/api/orders/:id`, SSE tracking, dispatch offers, and webhooks. | M2, M4, M5, M6, M7 |
| `customer_id` | `UUID` | `NOT NULL REFERENCES users(id) ON DELETE RESTRICT` | Ownership check for reading/tracking/cancelling an order. | M1, M2, M5 |
| `restaurant_id` | `UUID` | `NOT NULL REFERENCES restaurants(id) ON DELETE RESTRICT` | Identifies kitchen responsible for accepting and marking `READY`. | M2, M4 |
| `rider_id` | `UUID` | `NULL REFERENCES riders(id) ON DELETE RESTRICT` | Single-valued column guarantees an order can point to at most one rider (**Invariant 1**); `NULL` until `ASSIGNED`. | M4, M5, I1 |
| `status` | `TEXT` | `NOT NULL DEFAULT 'PENDING_PAYMENT' CHECK (status IN (...8 states...))` | Canonical state-machine value validated on every conditional `UPDATE ... WHERE status = $expected`. | M2, M4, M6, M7, I3 |
| `total_paise` | `BIGINT` | `NOT NULL CHECK (total_paise >= 0)` | Authoritative server-computed order total in integer paise (cross-checked against payment webhook amount). | M2, M6 |
| `delivery_lat` | `DOUBLE PRECISION` | `NOT NULL CHECK (delivery_lat BETWEEN -90 AND 90)` | Drop-off latitude for Haversine ETA during `PICKED_UP` leg. | M2, M5 |
| `delivery_lng` | `DOUBLE PRECISION` | `NOT NULL CHECK (delivery_lng BETWEEN -180 AND 180)` | Drop-off longitude paired with `delivery_lat`. | M2, M5 |
| `delivery_address` | `TEXT` | `NOT NULL` | Human-readable street address for rider/customer/support responses. | M2, M7 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Recorded immediately at insert while status is `PENDING_PAYMENT` (before `placed_at` exists). | M2, M7 |
| `placed_at` | `TIMESTAMPTZ` | `NULL` | Set when order enters `PLACED` (after payment succeeds or direct placement in dev/eval). | M2, M6, M7 |
| `accepted_at` | `TIMESTAMPTZ` | `NULL` | Set on `ACCEPTED`; lets M7 compute kitchen-accept latency without scanning history. | M2, M7 |
| `ready_at` | `TIMESTAMPTZ` | `NULL` | Set on `READY`; marks start of dispatch wait time for M7 delay classification. | M2, M4, M7 |
| `assigned_at` | `TIMESTAMPTZ` | `NULL` | Set when rider atomically accepts offer (`ASSIGNED`); tracks pickup wait time. | M4, M7 |
| `picked_up_at` | `TIMESTAMPTZ` | `NULL` | Set on `PICKED_UP`; switches ETA target from restaurant to customer drop-off. | M2, M5, M7 |
| `delivered_at` | `TIMESTAMPTZ` | `NULL` | Terminal completion timestamp. | M2, M7 |
| `cancelled_at` | `TIMESTAMPTZ` | `NULL` | Terminal cancellation timestamp. | M2, M7 |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Last mutation timestamp; powers stuck-order queries. | M2, M7 |

### 2.6 `order_items`
Immutable line-item snapshots so historical receipts stay accurate even when restaurants edit menu names or prices later.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Line-item primary key. | M2 |
| `order_id` | `UUID` | `NOT NULL REFERENCES orders(id) ON DELETE CASCADE` | Links line item to its parent order. | M2 |
| `menu_item_id` | `UUID` | `NOT NULL REFERENCES menu_items(id) ON DELETE RESTRICT` | Preserves catalog lineage; `RESTRICT` prevents deleting referenced dishes (use `is_available = FALSE` instead). | M2 |
| `item_name_snapshot` | `TEXT` | `NOT NULL` | Name captured at order creation so later menu renames never mutate past receipts. | M2 |
| `unit_price_paise` | `BIGINT` | `NOT NULL CHECK (unit_price_paise >= 0)` | Unit price captured at order creation in paise; server recomputes `SUM(unit_price_paise * quantity)`. | M2, M6 |
| `quantity` | `INTEGER` | `NOT NULL CHECK (quantity > 0)` | Rejects zero/negative line quantities at the DB layer. | M2 |

### 2.7 `order_status_history`
Append-only audit trail recording every state change, who triggered it, and why.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `BIGSERIAL` | `PRIMARY KEY` | Monotonically ordered surrogate key so two transitions in the same microsecond retain exact deterministic order. | M2, M7 |
| `order_id` | `UUID` | `NOT NULL REFERENCES orders(id) ON DELETE CASCADE` | Order whose transition is recorded. | M2, M7 |
| `from_status` | `TEXT` | `NULL CHECK (from_status IS NULL OR from_status IN (...8 states...))` | Nullable only for the initial creation event (`NULL -> PENDING_PAYMENT`). | M2, I3 |
| `to_status` | `TEXT` | `NOT NULL CHECK (to_status IN (...8 states...))` | Target state committed by the transaction. | M2, I3 |
| `actor_id` | `UUID` | `NULL REFERENCES users(id) ON DELETE RESTRICT` | Authenticated actor UUID; nullable **only** when `actor_role = 'system'` (e.g., payment webhook or reaper). | M1, M6, M7 |
| `actor_role` | `TEXT` | `NOT NULL CHECK (actor_role IN ('customer','restaurant','rider','admin','system'))` | Records authority class at transition time (even if user's role changes later). | M1, M7 |
| `reason` | `TEXT` | `NULL` | Optional context (e.g., cancellation reason, `"payment.succeeded webhook"`, `"offer accepted"`). | M6, M7 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Event timestamp for timeline rendering and delay diagnostics. | M7 |

**Table-level constraint:** `chk_order_status_history_actor CHECK (actor_role = 'system' OR actor_id IS NOT NULL)` ensures every human-triggered mutation is attributable to a real `users` row.

### 2.8 `dispatch_offers`
Tracks asynchronous rider offers created by the background dispatch worker and expired by the 30-second reaper.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Matches `:offerId` in `POST /api/riders/:id/offers/:offerId/accept` and `GET /api/riders/:id/offers`. | M4 |
| `order_id` | `UUID` | `NOT NULL REFERENCES orders(id) ON DELETE CASCADE` | Order being offered for delivery. | M4, I1 |
| `rider_id` | `UUID` | `NOT NULL REFERENCES riders(id) ON DELETE RESTRICT` | Rider selected from Redis `GEOSEARCH`; prevents deleting riders with offer history. | M4, I2 |
| `attempt_number` | `INTEGER` | `NOT NULL CHECK (attempt_number > 0)` | 1-indexed sequential retry count (`UNIQUE (order_id, attempt_number)` blocks duplicate retry numbers under concurrent workers). | M4, M7 |
| `status` | `TEXT` | `NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','ACCEPTED','REJECTED','EXPIRED'))` | Explicit offer lifecycle; conditional `UPDATE ... WHERE status = 'PENDING'` blocks late/duplicate accepts (**Invariant 3**). | M4, I1, I3 |
| `offered_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Offer creation timestamp. | M4 |
| `expires_at` | `TIMESTAMPTZ` | `NOT NULL` | Hard deadline (`offered_at + 30s`); checked both inside accept tx (`expires_at > NOW()`) and by the reaper. | M4, I3 |
| `responded_at` | `TIMESTAMPTZ` | `NULL` | Timestamp when offer became `ACCEPTED`, `REJECTED`, or `EXPIRED`. | M4, M7 |

**Table-level constraints:**
- `uq_dispatch_offers_order_attempt UNIQUE (order_id, attempt_number)` — Prevents two workers from creating competing attempt #N offers for the same order.
- `chk_dispatch_offers_expiry CHECK (expires_at > offered_at)` — Guarantees positive offer TTL.

### 2.9 `payments`
Durable 1:1 payment ledger per order updated by the verified webhook handler.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Internal payment record identifier. | M6 |
| `order_id` | `UUID` | `NOT NULL UNIQUE REFERENCES orders(id) ON DELETE RESTRICT` | Enforces 1:1 mapping per order so duplicate payment rows cannot exist. | M6, I3 |
| `provider_payment_id` | `TEXT` | `NULL UNIQUE` | External gateway reference; nullable until issued/webhook arrives (Postgres `UNIQUE` allows multiple `NULL`s while enforcing uniqueness on non-null IDs). | M6, I3 |
| `amount_paise` | `BIGINT` | `NOT NULL CHECK (amount_paise >= 0)` | Authoritative amount in paise; verified against `orders.total_paise` and webhook payload. | M6 |
| `currency` | `TEXT` | `NOT NULL DEFAULT 'INR'` | Explicit ISO currency code; avoids implicit unit assumptions. | M6 |
| `status` | `TEXT` | `NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','SUCCEEDED','FAILED','REFUNDED'))` | Payment settlement lifecycle. | M6, I3 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Record creation time. | M6 |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Updated on settlement/failure/refund. | M6 |

### 2.10 `idempotency_keys`
Stores cached HTTP responses so retried `POST /api/orders` (and other idempotent mutations) return the exact original outcome without duplicating writes.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `id` | `BIGSERIAL` | `PRIMARY KEY` | Compact sequential PK. | M2, I3 |
| `idempotency_key` | `TEXT` | `NOT NULL` | Client-supplied `Idempotency-Key` header value. | M2, I3 |
| `user_id` | `UUID` | `NOT NULL REFERENCES users(id) ON DELETE CASCADE` | Scopes keys per authenticated actor so two users choosing `"key-1"` never collide or leak responses. | M1, M2, I3 |
| `endpoint` | `TEXT` | `NOT NULL` | Scopes keys per route (e.g., `"POST /api/orders"`) so reusing a key on a different endpoint is isolated. | M2, I3 |
| `request_hash` | `TEXT` | `NOT NULL` | SHA-256 hex digest of canonical request body; if a retry reuses the same key with a **different** payload, the API rejects it (`409`/`422`). | M2, I3 |
| `status_code` | `INTEGER` | `NOT NULL CHECK (status_code BETWEEN 100 AND 599)` | Exact HTTP status code replayed on retries; `NOT NULL` because row is committed in the same transaction as the order mutation. | M2, I3 |
| `response_body` | `JSONB` | `NOT NULL` | Exact response body replayed on retries without re-running business logic. | M2, I3 |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Creation timestamp. | M2 |
| `expires_at` | `TIMESTAMPTZ` | `NOT NULL` | Retention boundary (e.g., 24h) for periodic cleanup; `chk_idempotency_keys_expiry` guarantees `expires_at > created_at`. | M2 |

**Table-level constraint:** `uq_idempotency_key_user_endpoint UNIQUE (idempotency_key, user_id, endpoint)` — Atomic conflict detector preventing concurrent duplicate `POST /api/orders` requests from both creating orders (**Invariant 3**).

### 2.11 `processed_webhooks`
Deduplication ledger ensuring replayed or retried provider webhooks are processed at most once.

| Column | Type | Constraints / Default | Why It Was Chosen | Milestone / Invariant |
| --- | --- | --- | --- | --- |
| `event_id` | `TEXT` | `PRIMARY KEY` | Provider webhook event `id` (`INSERT ... ON CONFLICT DO NOTHING` inside the payment transaction guarantees exactly-once processing). | M6, I3 |
| `provider` | `TEXT` | `NOT NULL` | Source identifier (e.g., `"stripe_mock"` / `"payments"`), enabling future multi-provider isolation. | M6 |
| `event_type` | `TEXT` | `NOT NULL` | Event name (e.g., `"payment.succeeded"`) for audit and debugging. | M6 |
| `order_id` | `UUID` | `NULL REFERENCES orders(id) ON DELETE SET NULL` | Links webhook event to its order when present; `SET NULL` preserves audit ledger if an order were ever purged. | M6 |
| `signature_timestamp` | `TIMESTAMPTZ` | `NOT NULL` | Parsed `t=<unix seconds>` from `X-Signature` header, recorded in UTC for replay-window forensics. | M6, I3 |
| `payload_sha256` | `TEXT` | `NOT NULL` | SHA-256 hex digest of the exact raw HTTP body verified under HMAC-SHA256; flags tampered replays sharing an `event_id`. | M6, I3 |
| `processed_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Commit timestamp of webhook processing. | M6 |

---

## 3. Legal Order State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING_PAYMENT
    PENDING_PAYMENT --> PLACED : payment.succeeded (system)
    PENDING_PAYMENT --> CANCELLED : customer / admin / system
    PLACED --> ACCEPTED : restaurant / admin
    PLACED --> CANCELLED : customer / restaurant / admin
    ACCEPTED --> READY : restaurant / admin
    ACCEPTED --> CANCELLED : restaurant / admin
    READY --> ASSIGNED : atomic offer accept (rider)
    READY --> CANCELLED : restaurant / admin
    ASSIGNED --> PICKED_UP : assigned rider / admin
    ASSIGNED --> CANCELLED : admin
    PICKED_UP --> DELIVERED : assigned rider / admin
    DELIVERED --> [*]
    CANCELLED --> [*]
```

| From | To | Allowed Actor(s) | Timestamp Updated | Side Effects |
| --- | --- | --- | --- | --- |
| *(new)* | `PENDING_PAYMENT` | `customer` | `created_at`, `updated_at` | Inserts `order_items`, `payments (PENDING)`, `order_status_history`, and `idempotency_keys` in one tx. |
| `PENDING_PAYMENT` | `PLACED` | `system` (webhook) / `admin` | `placed_at`, `updated_at` | Marks `payments.status = 'SUCCEEDED'`, records `processed_webhooks`. |
| `PLACED` | `ACCEPTED` | `restaurant` (owner) / `admin` | `accepted_at`, `updated_at` | Kitchen confirms preparation. |
| `ACCEPTED` | `READY` | `restaurant` (owner) / `admin` | `ready_at`, `updated_at` | Enqueues `order_id` onto Redis dispatch queue **after** commit (never inline dispatch). |
| `READY` | `ASSIGNED` | `rider` (via offer accept) | `assigned_at`, `updated_at` | Lock order `riders` → `dispatch_offers` → `orders`; increments `riders.active_orders`, sets `orders.rider_id`, marks offer `ACCEPTED`. |
| `ASSIGNED` | `PICKED_UP` | assigned `rider` / `admin` | `picked_up_at`, `updated_at` | Switches SSE ETA target from restaurant to customer drop-off. |
| `PICKED_UP` | `DELIVERED` | assigned `rider` / `admin` | `delivered_at`, `updated_at` | Decrements `riders.active_orders` (in same tx, locking `riders` → `orders`). |
| `PENDING_PAYMENT` / `PLACED` / `ACCEPTED` / `READY` / `ASSIGNED` | `CANCELLED` | per role table above | `cancelled_at`, `updated_at` | If cancelling from `READY`, expires any `PENDING` offer; if from `ASSIGNED`, decrements `riders.active_orders`. |

Every transition executes as a conditional `UPDATE orders SET status = $to, <stage_ts> = NOW(), updated_at = NOW() WHERE id = $id AND status = $expected` checking `RowsAffected() == 1`, plus an append to `order_status_history` in the same transaction. Terminal states (`DELIVERED`, `CANCELLED`) allow no outgoing transitions.

---

## 4. Index & Partial-Index Catalog

| Table | Index Name | Definition | Query / Invariant Accelerated |
| --- | --- | --- | --- |
| `users` | `uq_users_email_lower` | `UNIQUE (LOWER(email))` | Case-insensitive login lookup (`WHERE LOWER(email) = LOWER($1)`) and duplicate prevention. |
| `restaurants` | `idx_restaurants_owner_id` | `(owner_id)` | Ownership RBAC checks (`WHERE owner_id = $1`). |
| `menu_items` | `idx_menu_items_restaurant_avail` | `(restaurant_id, is_available)` | Customer menu listing (`WHERE restaurant_id = $1 AND is_available = TRUE`). |
| `riders` | `idx_riders_available` | `(status, active_orders) WHERE status = 'AVAILABLE'` | Compact partial index for DB-side eligible rider fallback checks (excludes offline/busy fleet). |
| `orders` | `idx_orders_customer_created` | `(customer_id, created_at DESC)` | Customer order history sorted newest first without filesort. |
| `orders` | `idx_orders_restaurant_status` | `(restaurant_id, status, created_at DESC)` | Kitchen active-order board (`WHERE restaurant_id = $1 AND status IN (...)`). |
| `orders` | `idx_orders_rider_active` | `(rider_id, status) WHERE rider_id IS NOT NULL AND status IN ('ASSIGNED','PICKED_UP')` | Rider's active deliveries and invariant reconciliation against `riders.active_orders`. |
| `orders` | `idx_orders_status_updated` | `(status, updated_at)` | M7 delay classifier & stuck-order ops scans (`WHERE status = 'READY' AND updated_at < $cutoff`). |
| `order_items` | `idx_order_items_order_id` | `(order_id)` | Order detail hydration (`GET /api/orders/:id`). |
| `order_status_history` | `idx_order_status_history_order_created` | `(order_id, created_at ASC, id ASC)` | Chronological audit timeline rendering in M7 and order inspection. |
| `dispatch_offers` | `uq_dispatch_offers_one_pending_per_order` | `UNIQUE (order_id) WHERE status = 'PENDING'` | **Critical backstop:** guarantees at most one active pending offer per order at any instant. |
| `dispatch_offers` | `uq_dispatch_offers_one_accepted_per_order` | `UNIQUE (order_id) WHERE status = 'ACCEPTED'` | **Invariant 1 backstop:** database physically forbids two accepted offers for the same order. |
| `dispatch_offers` | `idx_dispatch_offers_status_expires` | `(status, expires_at)` | 30s timeout reaper query (`WHERE status = 'PENDING' AND expires_at <= NOW()`). |
| `dispatch_offers` | `idx_dispatch_offers_rider_pending` | `(rider_id, offered_at DESC) WHERE status = 'PENDING'` | Fast `GET /api/riders/:id/offers` lookup over only active pending offers. |
| `idempotency_keys` | `idx_idempotency_keys_expires_at` | `(expires_at)` | Batched cleanup of expired idempotency records (`WHERE expires_at < NOW()`). |
| `processed_webhooks` | `idx_processed_webhooks_order_id` | `(order_id) WHERE order_id IS NOT NULL` | Investigating webhook history for a specific order. |

*(Plus implicit B-tree indexes created by `PRIMARY KEY` and table `UNIQUE` constraints, including `uq_dispatch_offers_order_attempt` and `uq_idempotency_key_user_endpoint`.)*

---

## 5. Why 5-Second Rider GPS Pings Live in Redis (Not PostgreSQL)

For a single city doing **50,000 orders/day** (~0.58 orders/sec average, ~3–5 orders/sec dinner peak, ~30–40 min average trip), assume roughly **1,000–3,000 online riders** during peak hours sending GPS pings every **5 seconds** (12 pings/min per rider):

| Metric | PostgreSQL (every 5s ping) | Redis (hot store + Pub/Sub) |
| --- | --- | --- |
| Write rate (1,500 active riders) | **300 writes/sec** (25.9M/day) | **300 `GEOADD` + `SET EX` ops/sec** (trivial in-memory) |
| Storage & MVCC overhead | Every `UPDATE riders` creates a new dead tuple; indexes on `last_lat/last_lng` or `updated_at` prevent HOT updates, driving WAL churn and autovacuum pressure. | `GEOADD` overwrites the member in-place inside a sorted set (`O(log N)`), zero dead tuples, zero WAL bloat. |
| Stale rider eviction | Requires periodic `DELETE`/`UPDATE` sweep queries over millions of rows. | Heartbeat key `rider:alive:<rider_id>` expires automatically via Redis TTL (`60s`). |
| Nearest-rider query | Needs PostGIS GiST index or expensive Haversine full scans. | Native `GEOSEARCH` returns nearest riders within radius in sub-millisecond latency. |
| Live customer fan-out | Requires polling DB or complex `LISTEN/NOTIFY` scaling limits. | Redis Pub/Sub (`order:track:<order_id>`) pushes coordinates immediately to SSE handlers with zero DB queries per tick. |

**Role split in Tomato Live:**
- **Redis (ephemeral, non-durable):** `riders:geo` (`GEO` index), `rider:alive:<rider_id>` (60s TTL heartbeat), `rider:pos:<rider_id>` (120s position hash), `rider:active_orders:<rider_id>` (set + 30s warm sentinel), `rider:owner:<rider_id>` (600s ownership cache), async dispatch queue (`dispatch:queue` + `dispatch:retry`), and `order:track:<order_id>` Pub/Sub channel. Configured with `--save "" --appendonly no` because losing ephemeral GPS pings on restart heals within 5 seconds as riders ping again.
- **PostgreSQL (durable source of truth):** `orders`, `riders` (status, capacity, `active_orders`, coarse milestone snapshots `last_lat`/`last_lng`/`last_seen_at`), `dispatch_offers`, `payments` (signed webhook `data.amount` uses **exact `int64` minor units / paise** matching `orders.total_paise` — never floats), `idempotency_keys`, `processed_webhooks`, and `order_status_history`.

---

## Additive Migration `002_surge_and_batching.sql`

Adds optional, backwards-compatible telemetry and grouping columns for bonus surge-aware assignment and route-aware 2-order batching:

| Table | Column | Type | Constraints / Default | Why Chosen | Supports |
| --- | --- | --- | --- | --- | --- |
| `dispatch_offers` | `surge_multiplier` | `DOUBLE PRECISION` | `NOT NULL DEFAULT 1.0`, `CHECK (surge_multiplier >= 1.0)` | Records the zone demand/supply multiplier active when the offer was created (`1.0`, `1.25`, `1.5`, `2.0`). | Bonus (Surge), Ops audit |
| `dispatch_offers` | `detour_km` | `DOUBLE PRECISION` | `NULL`, `CHECK (detour_km IS NULL OR detour_km >= 0)` | Records added Haversine distance (km) imposed on the rider's first customer when batching a 2nd order (`NULL` for idle riders). | Bonus (Batching), Ops audit |
| `orders` | `batch_id` | `UUID` | `NULL` | Links two orders batched onto a single rider route (set to the first order's `batch_id` or `id` inside `AcceptOffer`'s atomic transaction). | Bonus (Batching), M5/Ops |

**New Partial Index:**
- `idx_orders_batch_id` on `orders (batch_id) WHERE batch_id IS NOT NULL` — accelerates ops/tracking lookups for batched order pairs without indexing unbatched orders.
