BEGIN;

DROP INDEX IF EXISTS idx_orders_batch_id;

ALTER TABLE orders
    DROP COLUMN IF EXISTS batch_id;

ALTER TABLE dispatch_offers
    DROP CONSTRAINT IF EXISTS chk_dispatch_offers_detour_km,
    DROP CONSTRAINT IF EXISTS chk_dispatch_offers_surge_multiplier,
    DROP COLUMN IF EXISTS detour_km,
    DROP COLUMN IF EXISTS surge_multiplier;

COMMIT;
