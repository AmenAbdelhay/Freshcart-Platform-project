SQL Tuning Report: Daily Store Finance Report

Goal: make the report faster without changing its results.
Fill in before handing in: every `___` is a number to measure on the database.

---

Summary

|Before | After |
|---|---|---|
| Execution time | 370,536 ms (about 6 minutes, first/cold run) | ___ ms (warm, best of 3) |
| Disk blocks read | 13,468,361 (about 103 GiB) | ___ |
| Temp files written | 284,477 blocks | ___ |
| JIT time | 6,687 ms | ___ |

The new query reads every table once instead of dozens of times. It needs no new index to be faster.
The plans are in `plans/before.txt` and `plans/after.txt` (view them at https://explain.dalibo.com).

---

What was wrong (evidence from the "before" plan)

| # | Problem | Proof in the plan | Cost |
|---|---|---|---|
| 1 | The same filter ("delivered orders of this store and day, no test accounts") was repeated in **4 subqueries**, and each ran **42 times
(once per output row) | SubPlans 2, 4, 6, 8 with `loops=42` | about 295 s, roughly 80% of the total |
| 2 | `to_char(placed_at, 'YYYY-MM-DD') = ...` hides the column from the database, so it cannot use an index and must scan the whole table | `Seq Scan on orders`, 3.6M rows removed by the filter, 168 times | the main reason everything is slow |
| 3 | `order_items` (10.8M rows) was fully scanned for every output row | SubPlan 4, `loops=42` | 2.9 s x 42 |
| 4 | `payments` (3.6M rows) was fully scanned twice for every output row | SubPlans 6 and 8, `loops=42` | 1.7 s x 42 and 1.3 s x 42 |
| 5 | `SELECT DISTINCT st.*` joined 3.6M orders with 10.8M items just to learn which store/day pairs exist, then sorted the result on disk | external sort of about 315 MB per worker, `temp written=284,477` | about 73 s |
| 6 | The test-account check (`LIKE '%@test...'`) was repeated for every subquery | SubPlans 1, 3, 5, 7 | small, but repeated |
| 7 | Joining two `to_char` text values confused the planner | estimated 45M rows, real 42 | bad plan choices |
| 8 | Because of the huge estimated cost, JIT compilation started | JIT total 6.7 s | 6.7 s wasted |


What I changed (`tuned_finance_report.sql`)

Filter dates on the raw column: `placed_at >= '2026-10-02' AND placed_at < '2026-10-09'`.
Now only 7 days (about 1% of orders) are needed, and an index can be used if one exists.
  Read the 7 days of orders once in a CTE (`win`), and check "delivered and not a test account" once there.
  Total items and payments per order first (CTEs `items` and `pay`), then join. Each table is read once, and no rows get duplicated.
  One `GROUP BY` with `FILTER`** replaces the 4 subqueries.
  Removed `DISTINCT st.*`.** The rule "a day appears only if an order has items" is now `HAVING bool_or(i.order_id IS NOT NULL)`.
  Removed `generate_series`.** The date range already defines the days. `report_day` is still text like `2026-10-02`.
 Kept `NOT IN`** (not `NOT EXISTS`) on purpose. If `customer_id` is NULL, `NOT IN` does not count the order, and `NOT EXISTS` would. Changing it would change the results.

---

Proof that the results are identical

Both counts must be 0. (Not run yet.)

```sql
SET TIME ZONE 'Africa/Cairo';
CREATE TABLE public.legacy_result AS <legacy SELECT without ORDER BY>;

SELECT count(*) FROM (SELECT * FROM public.legacy_result
                      EXCEPT ALL SELECT * FROM (<tuned query>) t) a;   -- legacy minus tuned: ___
SELECT count(*) FROM (SELECT * FROM (<tuned query>) t
                      EXCEPT ALL SELECT * FROM public.legacy_result) b; -- tuned minus legacy: ___

DROP TABLE public.legacy_result;  -- clean up
```

Why they should match: the date logic uses the same time zone, `NOT IN` is kept, a store/day row exists only if an order has items,
and orders without items still count in `delivered_orders`.
If `line_amount` or `amount` is `float` instead of `numeric`, the last decimal digit can differ slightly.

Indexes (proposed, not applied)

I do not have owner permission on the tables, so no index was created. The query is faster without them.
If the owner or DBA approves, these are the proposals (full SQL in `migrations.sql`):

| Index | Needed? | What it does |
|---|---|---|
| `orders (placed_at)` | Recommended | Jumps straight to the 7 days instead of scanning 3.6M orders |
| `order_items (order_id)` | Only if the "after" plan still shows a slow full scan | Fetches items of the selected orders directly |
| `payments (order_id)` | Same condition | Same idea for payments |

Check first that they do not already exist (foreign keys are often indexed).

Cost to the production app: every index uses disk space and makes inserts slightly slower, because the index must be updated too.
I deliberately did not put `order_status` or `payment_status` inside the index: they change during an order's life, and that would add extra writes.

How to add them without blocking the app:
`CREATE INDEX CONCURRENTLY` (does not block writes; slower; cannot run inside a transaction).
`SET lock_timeout = '3s'` so it fails fast instead of making the app wait.
Run off-peak. If a build fails it leaves an INVALID index: drop it and retry.
Rollback: `DROP INDEX CONCURRENTLY`.

I did not index `customers.email`: the pattern `LIKE '%...'` cannot use a normal index, and scanning 100k rows takes milliseconds.

---

Should this report run on the production database?

Preferably no, not on the primary database. Even after tuning, it reads millions of rows.
Better options:
- Run it on a read replica, with a `statement_timeout`.
- Or compute it once per night** into a small summary table, because past days rarely change (only late refunds).

If it must run on production, run it off-peak and with a timeout.
















