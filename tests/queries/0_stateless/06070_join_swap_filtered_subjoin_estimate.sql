-- Tags: no-parallel-replicas, no-random-settings, no-random-merge-tree-settings
-- A filter that the planner cannot push below a sub-join (here a non-equi condition between its two sides) used to
-- leave the sub-join without a row estimate in its parent join. `query_plan_join_swap_table = 'auto'` then could not
-- compare the sides and kept the sub-join of 8.4 million rows as the build side against a table of 10 thousand rows.
-- A filter directly above an inner join is one more condition of that join, as if it were written in `JOIN ON`. With
-- column statistics, the sub-join now keeps its estimate under such a filter, and the hash table is built from the
-- small table.
-- https://github.com/ClickHouse/ClickHouse/issues/138567

SET enable_parallel_replicas = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET collect_hash_table_stats_during_joins = 0;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS sales_06070;
DROP TABLE IF EXISTS returns_06070;
DROP TABLE IF EXISTS mid_06070;

CREATE TABLE sales_06070 (order_number UInt64, warehouse UInt8, v UInt32) ENGINE = MergeTree ORDER BY order_number
    SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE returns_06070 (order_number UInt64) ENGINE = MergeTree ORDER BY order_number
    SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE mid_06070 (order_number UInt64, y UInt32) ENGINE = MergeTree ORDER BY order_number
    SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO sales_06070 SELECT intDiv(number, 10), number % 7, number FROM numbers(1000000);
INSERT INTO returns_06070 SELECT number * 10 FROM numbers(10000);
INSERT INTO mid_06070 SELECT number, number FROM numbers(300000);

-- The filtered sub-join has an estimate, and `returns_06070`, the smaller side, is the right (build) side of the
-- outer join: the last `ReadFromMergeTree` of the plan.
SELECT
    countIf(explain LIKE '%rows estimated no stats%') AS joins_without_estimate,
    countIf(explain LIKE '%Right: rows estimated 10.00 thousand%') AS returns_on_build_side,
    argMaxIf(extract(explain, 'ReadFromMergeTree \\([^.]+\\.(\\w+)\\)'), rowNumberInAllBlocks(), explain LIKE '%ReadFromMergeTree%') AS last_read
FROM
(
    EXPLAIN actions = 1
    WITH pairs AS
    (
        SELECT s1.order_number
        FROM sales_06070 AS s1, sales_06070 AS s2
        WHERE s1.order_number = s2.order_number AND s1.warehouse != s2.warehouse
    )
    SELECT r.order_number
    FROM returns_06070 AS r, pairs
    WHERE r.order_number = pairs.order_number
)
WHERE explain LIKE '%rows estimated%' OR explain LIKE '%ReadFromMergeTree%';

-- Swapping the sides does not change the result.
WITH pairs AS
(
    SELECT s1.order_number
    FROM sales_06070 AS s1, sales_06070 AS s2
    WHERE s1.order_number = s2.order_number AND s1.warehouse != s2.warehouse
)
SELECT count(), sum(r.order_number)
FROM returns_06070 AS r, pairs
WHERE r.order_number = pairs.order_number;

-- In the following cases the filtered relation still has no estimate, so the outer join keeps the written order:
-- `r ⋈ ...` with the subquery on the right (build) side. Each line shows the outer join's relations.

-- Without statistics, the sub-join is estimated at its larger input, 1 million rows, far below the 10 million rows
-- that it returns before the filter. Such an estimate is not kept.
SELECT 'no statistics', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT r.order_number FROM returns_06070 AS r, (SELECT s1.order_number FROM sales_06070 AS s1, sales_06070 AS s2 WHERE s1.order_number = s2.order_number AND s1.warehouse != s2.warehouse) AS p WHERE r.order_number = p.order_number SETTINGS use_statistics = 0)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- A `HAVING` above an aggregation is not a condition of the join. The `WHERE` directly above the join does not change
-- that: the join is filtered by both.
SELECT 'HAVING', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT r.order_number FROM returns_06070 AS r, (SELECT s1.order_number AS order_number FROM sales_06070 AS s1, sales_06070 AS s2 WHERE s1.order_number = s2.order_number AND s1.warehouse != s2.warehouse GROUP BY s1.order_number HAVING count() > 99) AS p WHERE r.order_number = p.order_number)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- A filter on a window function is not a condition of the join either.
SELECT 'window', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT r.order_number FROM returns_06070 AS r, (SELECT order_number FROM (SELECT s1.order_number AS order_number, row_number() OVER (PARTITION BY s1.order_number ORDER BY s2.v) AS rk FROM sales_06070 AS s1, sales_06070 AS s2 WHERE s1.order_number = s2.order_number AND s1.warehouse != s2.warehouse) WHERE rk = 1) AS p WHERE r.order_number = p.order_number)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- Neither is a filter above a `LEFT JOIN`, unless it turns the join into an inner join, which this one does not.
SELECT 'LEFT JOIN', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT r.order_number FROM returns_06070 AS r, (SELECT s1.order_number FROM sales_06070 AS s1 LEFT JOIN mid_06070 AS m ON s1.order_number = m.order_number WHERE s1.v != m.y) AS p WHERE r.order_number = p.order_number)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- Neither is a filter above an `ANY` join.
SELECT 'ANY JOIN', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT r.order_number FROM returns_06070 AS r, (SELECT s1.order_number FROM sales_06070 AS s1 ANY INNER JOIN mid_06070 AS m ON s1.order_number = m.order_number WHERE s1.v != m.y) AS p WHERE r.order_number = p.order_number)
WHERE explain LIKE '%⋈%' LIMIT 1;

-- A range between the two sides of a cross join is merged into its condition, so the cross join becomes an inner join
-- and its tables join the reordering instead of building the cross product first.
SELECT 'cross join', replaceRegexpAll(replaceRegexpAll(explain, '^[^a-z(]+', ''), '\\[[^\\]]*\\]', '')
FROM (EXPLAIN SELECT r.order_number FROM returns_06070 AS r, (SELECT m1.order_number FROM mid_06070 AS m1, mid_06070 AS m2 WHERE m1.y < m2.y) AS p WHERE r.order_number = p.order_number)
WHERE explain LIKE '%⋈%' LIMIT 1;

DROP TABLE sales_06070;
DROP TABLE returns_06070;
DROP TABLE mid_06070;
