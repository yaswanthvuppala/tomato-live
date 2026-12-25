BEGIN;

-- Additive, backwards-compatible columns for surge-aware assignment and route-aware 2-order batching.
ALTER TABLE dispatch_offers
    ADD COLUMN IF NOT EXISTS surge_multiplier DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    ADD COLUMN IF NOT EXISTS detour_km        DOUBLE PRECISION;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_dispatch_offers_surge_multiplier'
    ) THEN
        ALTER TABLE dispatch_offers
            ADD CONSTRAINT chk_dispatch_offers_surge_multiplier CHECK (surge_multiplier >= 1.0);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_dispatch_offers_detour_km'
    ) THEN
        ALTER TABLE dispatch_offers
            ADD CONSTRAINT chk_dispatch_offers_detour_km CHECK (detour_km IS NULL OR detour_km >= 0);
    END IF;
END
$$;

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS batch_id UUID;

CREATE INDEX IF NOT EXISTS idx_orders_batch_id
    ON orders (batch_id)
    WHERE batch_id IS NOT NULL;

COMMIT;
