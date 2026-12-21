BEGIN;

-- 1. users: authentication & RBAC actors (M1)
CREATE TABLE IF NOT EXISTS users (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email         TEXT        NOT NULL UNIQUE,
    password_hash TEXT        NOT NULL,
    name          TEXT        NOT NULL,
    role          TEXT        NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_users_email_lower
    ON users (LOWER(email));

-- 2. restaurants: catalog owners & pickup coordinates (M2, M4, M5)
CREATE TABLE IF NOT EXISTS restaurants (
    id         UUID             PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id   UUID             NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    name       TEXT             NOT NULL,
    lat        DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng        DOUBLE PRECISION NOT NULL CHECK (lng BETWEEN -180 AND 180),
    is_open    BOOLEAN          NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_restaurants_owner_id
    ON restaurants (owner_id);

-- 3. menu_items: restaurant catalog items priced in integer paise (M2)
CREATE TABLE IF NOT EXISTS menu_items (
    id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    restaurant_id UUID        NOT NULL REFERENCES restaurants(id) ON DELETE CASCADE,
    name          TEXT        NOT NULL,
    price_paise   BIGINT      NOT NULL CHECK (price_paise >= 0),
    is_available  BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_menu_items_restaurant_avail
    ON menu_items (restaurant_id, is_available);

-- 4. riders: durable rider state & capacity backstop (M3, M4, M5, I2)
CREATE TABLE IF NOT EXISTS riders (
    id            UUID             PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id       UUID             NOT NULL UNIQUE REFERENCES users(id) ON DELETE RESTRICT,
    vehicle_type  TEXT             NOT NULL DEFAULT 'bike' CHECK (length(trim(vehicle_type)) > 0),
    status        TEXT             NOT NULL DEFAULT 'OFFLINE' CHECK (status IN ('OFFLINE', 'AVAILABLE', 'BUSY')),
    active_orders INTEGER          NOT NULL DEFAULT 0 CHECK (active_orders >= 0),
    capacity      INTEGER          NOT NULL DEFAULT 2 CHECK (capacity > 0),
    last_lat      DOUBLE PRECISION CHECK (last_lat IS NULL OR (last_lat BETWEEN -90 AND 90)),
    last_lng      DOUBLE PRECISION CHECK (last_lng IS NULL OR (last_lng BETWEEN -180 AND 180)),
    last_seen_at  TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_riders_capacity CHECK (active_orders <= capacity),
    CONSTRAINT chk_riders_last_coords_pair CHECK ((last_lat IS NULL) = (last_lng IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_riders_available
    ON riders (status, active_orders)
    WHERE status = 'AVAILABLE';

-- 5. orders: authoritative order lifecycle & explicit stage timestamps (M2, M4, M5, M6, M7, I1, I3)
CREATE TABLE IF NOT EXISTS orders (
    id               UUID             PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id      UUID             NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    restaurant_id    UUID             NOT NULL REFERENCES restaurants(id) ON DELETE RESTRICT,
    rider_id         UUID             REFERENCES riders(id) ON DELETE RESTRICT,
    status           TEXT             NOT NULL DEFAULT 'PENDING_PAYMENT'
        CHECK (status IN (
            'PENDING_PAYMENT',
            'PLACED',
            'ACCEPTED',
            'READY',
            'ASSIGNED',
            'PICKED_UP',
            'DELIVERED',
            'CANCELLED'
        )),
    total_paise      BIGINT           NOT NULL CHECK (total_paise >= 0),
    delivery_lat     DOUBLE PRECISION NOT NULL CHECK (delivery_lat BETWEEN -90 AND 90),
    delivery_lng     DOUBLE PRECISION NOT NULL CHECK (delivery_lng BETWEEN -180 AND 180),
    delivery_address TEXT             NOT NULL,
    created_at       TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    placed_at        TIMESTAMPTZ,
    accepted_at      TIMESTAMPTZ,
    ready_at         TIMESTAMPTZ,
    assigned_at      TIMESTAMPTZ,
    picked_up_at     TIMESTAMPTZ,
    delivered_at     TIMESTAMPTZ,
    cancelled_at     TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer_created
    ON orders (customer_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_restaurant_status
    ON orders (restaurant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_rider_active
    ON orders (rider_id, status)
    WHERE rider_id IS NOT NULL AND status IN ('ASSIGNED', 'PICKED_UP');

CREATE INDEX IF NOT EXISTS idx_orders_status_updated
    ON orders (status, updated_at);

-- 6. order_items: immutable line-item price & name snapshots at purchase time (M2)
CREATE TABLE IF NOT EXISTS order_items (
    id                 UUID    PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id           UUID    NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    menu_item_id       UUID    NOT NULL REFERENCES menu_items(id) ON DELETE RESTRICT,
    item_name_snapshot TEXT    NOT NULL,
    unit_price_paise   BIGINT  NOT NULL CHECK (unit_price_paise >= 0),
    quantity           INTEGER NOT NULL CHECK (quantity > 0)
);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id
    ON order_items (order_id);

-- 7. order_status_history: append-only audit log of every transition (M2, M4, M6, M7, I3)
CREATE TABLE IF NOT EXISTS order_status_history (
    id          BIGSERIAL   PRIMARY KEY,
    order_id    UUID        NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    from_status TEXT        CHECK (
        from_status IS NULL OR from_status IN (
            'PENDING_PAYMENT',
            'PLACED',
            'ACCEPTED',
            'READY',
            'ASSIGNED',
            'PICKED_UP',
            'DELIVERED',
            'CANCELLED'
        )
    ),
    to_status   TEXT        NOT NULL CHECK (
        to_status IN (
            'PENDING_PAYMENT',
            'PLACED',
            'ACCEPTED',
            'READY',
            'ASSIGNED',
            'PICKED_UP',
            'DELIVERED',
            'CANCELLED'
        )
    ),
    actor_id    UUID        REFERENCES users(id) ON DELETE RESTRICT,
    actor_role  TEXT        NOT NULL CHECK (actor_role IN ('customer', 'restaurant', 'rider', 'admin', 'system')),
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_order_status_history_actor CHECK (actor_role = 'system' OR actor_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS idx_order_status_history_order_created
    ON order_status_history (order_id, created_at ASC, id ASC);

-- 8. dispatch_offers: async offer state machine & double-assignment backstops (M4, I1, I2, I3)
CREATE TABLE IF NOT EXISTS dispatch_offers (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id       UUID        NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id       UUID        NOT NULL REFERENCES riders(id) ON DELETE RESTRICT,
    attempt_number INTEGER     NOT NULL CHECK (attempt_number > 0),
    status         TEXT        NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED')),
    offered_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at     TIMESTAMPTZ NOT NULL,
    responded_at   TIMESTAMPTZ,
    CONSTRAINT uq_dispatch_offers_order_attempt UNIQUE (order_id, attempt_number),
    CONSTRAINT chk_dispatch_offers_expiry CHECK (expires_at > offered_at)
);

-- At most one active PENDING offer per order at any instant.
CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_pending_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'PENDING';

-- DB backstop guaranteeing an order can never have two ACCEPTED offers (Invariant 1).
CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_offers_one_accepted_per_order
    ON dispatch_offers (order_id)
    WHERE status = 'ACCEPTED';

-- Accelerates the 30-second offer expiry reaper.
CREATE INDEX IF NOT EXISTS idx_dispatch_offers_status_expires
    ON dispatch_offers (status, expires_at);

-- Accelerates GET /api/riders/:id/offers.
CREATE INDEX IF NOT EXISTS idx_dispatch_offers_rider_pending
    ON dispatch_offers (rider_id, offered_at DESC)
    WHERE status = 'PENDING';

-- 9. payments: durable 1:1 payment ledger per order (M6)
CREATE TABLE IF NOT EXISTS payments (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID        NOT NULL UNIQUE REFERENCES orders(id) ON DELETE RESTRICT,
    provider_payment_id TEXT        UNIQUE,
    amount_paise        BIGINT      NOT NULL CHECK (amount_paise >= 0),
    currency            TEXT        NOT NULL DEFAULT 'INR',
    status              TEXT        NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'REFUNDED')),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 10. idempotency_keys: replay-safe cached responses for mutating endpoints (M2, I3)
CREATE TABLE IF NOT EXISTS idempotency_keys (
    id              BIGSERIAL   PRIMARY KEY,
    idempotency_key TEXT        NOT NULL,
    user_id         UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    endpoint        TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    status_code     INTEGER     NOT NULL CHECK (status_code BETWEEN 100 AND 599),
    response_body   JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_idempotency_key_user_endpoint UNIQUE (idempotency_key, user_id, endpoint),
    CONSTRAINT chk_idempotency_keys_expiry CHECK (expires_at > created_at)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
    ON idempotency_keys (expires_at);

-- 11. processed_webhooks: replay & duplicate-delivery ledger for payment webhooks (M6, I3)
CREATE TABLE IF NOT EXISTS processed_webhooks (
    event_id            TEXT        PRIMARY KEY,
    provider            TEXT        NOT NULL,
    event_type          TEXT        NOT NULL,
    order_id            UUID        REFERENCES orders(id) ON DELETE SET NULL,
    signature_timestamp TIMESTAMPTZ NOT NULL,
    payload_sha256      TEXT        NOT NULL,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processed_webhooks_order_id
    ON processed_webhooks (order_id)
    WHERE order_id IS NOT NULL;

COMMIT;
