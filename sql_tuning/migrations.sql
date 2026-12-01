-- NOT YET EXECUTED. Run each statement on its own (CONCURRENTLY cannot run inside a transaction block).

-- 1) REQUIRED. The legacy query could never use an index (to_char on placed_at).
--    The tuned query filters 7 days out of ~649 (~1% of orders) -> range scan on placed_at.
--    Plain index on purpose: order_status is updated during the order life cycle, so putting it
--    in INCLUDE would break HOT updates and add index writes on every status change.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_placed_at
    ON app.orders (placed_at);


-- 2) OPTIONAL, add only if the "after" plan still shows a full scan of order_items that costs
--    noticeable time. Lets the planner fetch items of the ~40k window orders by nested loop.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_order_items_order_id
    ON app.order_items (order_id);


-- 3) OPTIONAL, same condition for payments. No INCLUDE (payment_status changes paid -> refunded).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_payments_order_id
    ON app.payments (order_id);


-- After each build:
--   a) check it is valid (a failed CONCURRENTLY build leaves an INVALID index; drop it and retry):
--        SELECT indexrelid::regclass, indisvalid FROM pg_index WHERE NOT indisvalid;
--   b) refresh stats:   ANALYZE app.orders;   (and app.order_items / app.payments)
--   c) confirm use:     SELECT relname, indexrelname, idx_scan FROM pg_stat_user_indexes
--                        WHERE indexrelname LIKE 'idx_%';

-- Rollback (also non-blocking):
-- DROP INDEX CONCURRENTLY IF EXISTS app.idx_orders_placed_at;
-- DROP INDEX CONCURRENTLY IF EXISTS app.idx_order_items_order_id;
-- DROP INDEX CONCURRENTLY IF EXISTS app.idx_payments_order_id;