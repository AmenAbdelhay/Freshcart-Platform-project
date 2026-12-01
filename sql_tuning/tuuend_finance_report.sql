-- tuned_finance_report.sql
-- Same output as the legacy report: same columns, same types, same rows, same ORDER BY.
-- Run with the same session time zone as the legacy query (SET TIME ZONE 'Africa/Cairo';).
--
-- Key ideas:
--   1. sargable range on placed_at (no to_char on the column) -> index usable, 7 days only
--   2. orders of the window are read ONCE (CTE "win"); test-account exclusion evaluated ONCE
--   3. order_items / payments are pre-aggregated per order (no fan-out) and read ONCE
--   4. all four metrics come from one GROUP BY with FILTER
--   5. no DISTINCT st.*, no generate_series join

EXPLAIN (ANALYZE, BUFFERS)
WITH win AS (
    SELECT o.order_id,
           o.store_id,
           o.placed_at::date AS report_day,
           -- NOT IN on purpose (not NOT EXISTS): NULL customer_id => NULL => not counted,
           -- exactly like the legacy query.
           (o.order_status = 'delivered'
            AND o.customer_id NOT IN (SELECT c.customer_id
                                        FROM app.customers c
                                       WHERE lower(trim(c.email)) LIKE '%@test.freshcart.com')
           ) AS is_counted
      FROM app.orders o
     WHERE o.placed_at >= DATE '2026-10-02'
       AND o.placed_at <  DATE '2026-10-09'
),
items AS (
    SELECT oi.order_id, sum(oi.line_amount) AS goods
      FROM app.order_items oi
      JOIN win w ON w.order_id = oi.order_id
     GROUP BY oi.order_id
),
pay AS (
    SELECT p.order_id,
           sum(p.amount) FILTER (WHERE p.payment_status = 'paid')     AS paid,
           sum(p.amount) FILTER (WHERE p.payment_status = 'refunded') AS refunded
      FROM app.payments p
      JOIN win w ON w.order_id = p.order_id
     WHERE p.payment_status IN ('paid', 'refunded')
     GROUP BY p.order_id
)
SELECT s.store_name,
       s.city,
       s.currency,
       to_char(w.report_day, 'YYYY-MM-DD')                               AS report_day,
       count(*)                           FILTER (WHERE w.is_counted)    AS delivered_orders,
       coalesce(sum(i.goods)     FILTER (WHERE w.is_counted), 0)         AS gross_sales,
       coalesce(sum(pm.paid)     FILTER (WHERE w.is_counted), 0)         AS collected,
       coalesce(sum(pm.refunded) FILTER (WHERE w.is_counted), 0)         AS refunded
  FROM win w
  JOIN app.stores s ON s.store_id = w.store_id
  LEFT JOIN items i  ON i.order_id  = w.order_id
  LEFT JOIN pay   pm ON pm.order_id = w.order_id
 GROUP BY s.store_id, s.store_name, s.city, s.currency, w.report_day
HAVING bool_or(i.order_id IS NOT NULL)   -- legacy: a (store, day) row exists only if some order has items
 ORDER BY s.store_name, report_day;