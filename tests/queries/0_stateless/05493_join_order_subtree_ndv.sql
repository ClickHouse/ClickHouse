-- Narrow an equivalence class's NDV on one side to the minimum across distinct relations already joined there.

SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET enable_join_transitive_predicates = 1;

CREATE TABLE eq_hub (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'uniq';
CREATE TABLE eq_arm1 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'uniq';
CREATE TABLE eq_arm2 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'uniq';
INSERT INTO eq_hub SELECT number FROM numbers(10000);
INSERT INTO eq_arm1 SELECT number FROM numbers(10);
INSERT INTO eq_arm2 SELECT number % 100 FROM numbers(1000);

SELECT 'dpsub',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01%') = 1,
    countIf(explain LIKE '%Output rows: estimated 100.00 · actual 100.00 · q-error 1.00%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_hub AS h INNER JOIN eq_arm1 AS a1 ON h.k = a1.k INNER JOIN eq_arm2 AS a2 ON h.k = a2.k
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub');

SELECT 'dpsize',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01%') = 1,
    countIf(explain LIKE '%Output rows: estimated 100.00 · actual 100.00 · q-error 1.00%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_hub AS h INNER JOIN eq_arm1 AS a1 ON h.k = a1.k INNER JOIN eq_arm2 AS a2 ON h.k = a2.k
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsize');

SELECT 'dphyp',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01%') = 1,
    countIf(explain LIKE '%Output rows: estimated 100.00 · actual 100.00 · q-error 1.00%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_hub AS h INNER JOIN eq_arm1 AS a1 ON h.k = a1.k INNER JOIN eq_arm2 AS a2 ON h.k = a2.k
SETTINGS query_plan_optimize_join_order_algorithm = 'dphyp');

SELECT 'greedy',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01%') = 1,
    countIf(explain LIKE '%Output rows: estimated 100.00 · actual 100.00 · q-error 1.00%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_hub AS h INNER JOIN eq_arm1 AS a1 ON h.k = a1.k INNER JOIN eq_arm2 AS a2 ON h.k = a2.k
SETTINGS query_plan_optimize_join_order_algorithm = 'greedy');

-- Outer join above an inner-joined subtree still narrows `h.k` inside `{h, a1}`.
SELECT 'left join above inner subtree',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01%') = 1,
    countIf(explain LIKE '%Output rows: estimated 100.00 · actual 100.00 · q-error 1.00%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_hub AS h INNER JOIN eq_arm1 AS a1 ON h.k = a1.k LEFT JOIN eq_arm2 AS a2 ON h.k = a2.k
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub');

-- Missing `uniq` statistics on `arm1`: its row count upper bound (10) still narrows `{h, a1}`.
CREATE TABLE eq_arm1_nostats (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO eq_arm1_nostats SELECT number FROM numbers(10);

SELECT 'partial statistics',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01%') = 1,
    countIf(explain LIKE '%Output rows: estimated 100.00 · actual 100.00 · q-error 1.00%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_hub AS h INNER JOIN eq_arm1_nostats AS a1 ON h.k = a1.k INNER JOIN eq_arm2 AS a2 ON h.k = a2.k
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub');

-- Multiple columns of the same relation in one equivalence class take `max` (1000), not `min` (10).
CREATE TABLE eq_two_cols (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS auto_statistics_types = 'uniq';
INSERT INTO eq_two_cols SELECT number, number % 10 FROM numbers(1000);

SELECT 'same relation two columns',
    countIf(explain LIKE '%Selectivity: estimated (NDV) 0.001%') = 1
FROM (EXPLAIN ANALYZE indexes = 0
SELECT count() FROM eq_two_cols AS l INNER JOIN eq_arm1 AS r ON l.a = r.k AND l.b = r.k
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub');

-- Unrelated filter joins (`a.w = b.w`) must not narrow `a.k`'s NDV when joining `c` on `a.k = c.k`.
CREATE TABLE eq_a (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'uniq';
CREATE TABLE eq_b (w UInt64) ENGINE = MergeTree ORDER BY w SETTINGS auto_statistics_types = 'uniq';
CREATE TABLE eq_c (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = 'uniq';
CREATE TABLE eq_d (w UInt64) ENGINE = MergeTree ORDER BY w SETTINGS auto_statistics_types = 'uniq';
INSERT INTO eq_a SELECT number % 100000, number % 1000 FROM numbers(1000000);
INSERT INTO eq_b VALUES (0);
INSERT INTO eq_c SELECT number % 1000, if(number < 10000, number + 1, 0) FROM numbers(100000);
INSERT INTO eq_d SELECT 0 FROM numbers(100);

SELECT 'unrelated filter keeps domain', count()
FROM eq_a AS a INNER JOIN eq_b AS b ON a.w = b.w INNER JOIN eq_c AS c ON a.k = c.k INNER JOIN eq_d AS d ON c.w = d.w
SETTINGS query_plan_optimize_join_order_algorithm = 'dpsub', join_algorithm = 'hash', max_bytes_in_join = 1000000;
