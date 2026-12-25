-- Tomato Live — Post-Load SQL Invariant Assertions
-- Run:
--   docker exec -i tomato_postgres psql -U tomato -d tomato_live -v ON_ERROR_STOP=1 < tests/load/verify_invariants.sql

DO $$
DECLARE
    dup_accepted_orders   BIGINT;
    multi_pending_orders  BIGINT;
    bad_rider_capacity    BIGINT;
    illegal_transitions   BIGINT;
    dup_payments          BIGINT;
    dup_webhooks          BIGINT;
    oversized_batches     BIGINT;
    bad_surge_offers      BIGINT;
    bad_detour_offers     BIGINT;
BEGIN
    -- 1. 0 orders have duplicate ACCEPTED dispatch_offers
    SELECT COUNT(*) INTO dup_accepted_orders
    FROM (
        SELECT order_id
        FROM dispatch_offers
        WHERE status = 'ACCEPTED'
        GROUP BY order_id
        HAVING COUNT(*) > 1
    ) t;

    -- 2. 0 orders have >1 simultaneous PENDING dispatch_offer
    SELECT COUNT(*) INTO multi_pending_orders
    FROM (
        SELECT order_id
        FROM dispatch_offers
        WHERE status = 'PENDING'
        GROUP BY order_id
        HAVING COUNT(*) > 1
    ) t;

    -- 3. 0 riders have active_orders > capacity or active_orders < 0
    SELECT COUNT(*) INTO bad_rider_capacity
    FROM riders
    WHERE active_orders < 0 OR active_orders > capacity;

    -- 4. 0 orders skipped illegal states in order_status_history
    --    Includes M6 webhook transition PENDING_PAYMENT -> ACCEPTED and payment.failed self-audit rows.
    SELECT COUNT(*) INTO illegal_transitions
    FROM order_status_history
    WHERE NOT (
        (from_status IS NULL AND to_status = 'PENDING_PAYMENT')
        OR (from_status = 'PENDING_PAYMENT' AND to_status IN ('PLACED', 'ACCEPTED', 'CANCELLED'))
        OR (from_status = 'PENDING_PAYMENT' AND to_status = 'PENDING_PAYMENT' AND reason = 'payment.failed webhook')
        OR (from_status = 'PLACED' AND to_status IN ('ACCEPTED', 'CANCELLED'))
        OR (from_status = 'PLACED' AND to_status = 'PLACED' AND reason = 'payment.failed webhook')
        OR (from_status = 'ACCEPTED' AND to_status IN ('READY', 'CANCELLED'))
        OR (from_status = 'READY' AND to_status IN ('ASSIGNED', 'CANCELLED'))
        OR (from_status = 'ASSIGNED' AND to_status IN ('PICKED_UP', 'CANCELLED'))
        OR (from_status = 'PICKED_UP' AND to_status = 'DELIVERED')
    );

    -- 5a. 0 duplicate payment rows per order
    SELECT COUNT(*) INTO dup_payments
    FROM (
        SELECT order_id
        FROM payments
        GROUP BY order_id
        HAVING COUNT(*) > 1
    ) t;

    -- 5b. 0 duplicate processed_webhooks event_id rows
    SELECT COUNT(*) INTO dup_webhooks
    FROM (
        SELECT event_id
        FROM processed_webhooks
        GROUP BY event_id
        HAVING COUNT(*) > 1
    ) t;

    -- 6. Bonus batching/surge invariants: max 2 orders per batch_id, surge >= 1.0, detour <= 2.0 km
    SELECT COUNT(*) INTO oversized_batches
    FROM (
        SELECT batch_id
        FROM orders
        WHERE batch_id IS NOT NULL
        GROUP BY batch_id
        HAVING COUNT(*) > 2
    ) t;

    SELECT COUNT(*) INTO bad_surge_offers
    FROM dispatch_offers
    WHERE surge_multiplier < 1.0;

    SELECT COUNT(*) INTO bad_detour_offers
    FROM dispatch_offers
    WHERE detour_km IS NOT NULL AND (detour_km < 0 OR detour_km > 2.0);

    IF dup_accepted_orders > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % orders have duplicate ACCEPTED offers', dup_accepted_orders;
    END IF;
    IF multi_pending_orders > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % orders have >1 simultaneous PENDING offer', multi_pending_orders;
    END IF;
    IF bad_rider_capacity > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % riders violate 0 <= active_orders <= capacity', bad_rider_capacity;
    END IF;
    IF illegal_transitions > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % illegal rows found in order_status_history', illegal_transitions;
    END IF;
    IF dup_payments > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % orders have duplicate payments rows', dup_payments;
    END IF;
    IF dup_webhooks > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % duplicate event_id rows in processed_webhooks', dup_webhooks;
    END IF;
    IF oversized_batches > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % batch_id groups exceed 2 orders', oversized_batches;
    END IF;
    IF bad_surge_offers > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % dispatch_offers have surge_multiplier < 1.0', bad_surge_offers;
    END IF;
    IF bad_detour_offers > 0 THEN
        RAISE EXCEPTION 'INVARIANT VIOLATION: % dispatch_offers have invalid detour_km', bad_detour_offers;
    END IF;

    RAISE NOTICE 'ALL INVARIANTS PASSED (dup_accepted=0, multi_pending=0, bad_capacity=0, illegal_transitions=0, dup_payments=0, dup_webhooks=0, oversized_batches=0, bad_surge=0, bad_detour=0)';
END $$;

SELECT 'users' AS table_name, COUNT(*) AS row_count FROM users
UNION ALL SELECT 'riders', COUNT(*) FROM riders
UNION ALL SELECT 'orders', COUNT(*) FROM orders
UNION ALL SELECT 'dispatch_offers', COUNT(*) FROM dispatch_offers
UNION ALL SELECT 'order_status_history', COUNT(*) FROM order_status_history
UNION ALL SELECT 'payments', COUNT(*) FROM payments
UNION ALL SELECT 'processed_webhooks', COUNT(*) FROM processed_webhooks
ORDER BY table_name;
