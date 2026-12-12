-- An outer equi join without NDV statistics is estimated at the row count of its preserved input: each of its rows
-- is assumed to match at most one row of the other input. So two `LEFT JOIN`s from a small table into a large one
-- build the small side twice, as in 26.8. An inner join still keeps the larger input (FK->PK).
-- https://github.com/ClickHouse/ClickHouse/issues/132551

SET explain_query_plan_default = 'pretty'; -- the asserted lines are part of this format
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET use_statistics = 0;
-- Pin the settings randomized in CI that change the join graph or the plan shape (to their defaults).
SET automatic_parallel_replicas_mode = 0;
SET enable_join_transitive_predicates = 1;
SET use_join_disjunctions_push_down = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_merge_filters = 1;
SET query_plan_remove_unused_columns = 1;
SET optimize_move_to_prewhere = 1;
SET max_rows_in_join = 0;
SET max_bytes_in_join = 0;
-- The asserted joins are hash joins.
SET query_plan_join_order_use_interesting_orders = 0;

DROP TABLE IF EXISTS t_small;
DROP TABLE IF EXISTS t_big;

CREATE TABLE t_small (k UInt64, k2 UInt64, x UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE t_big (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';

INSERT INTO t_small SELECT number * 3, number * 7, number FROM numbers(1000);
INSERT INTO t_big SELECT number, number % 10 FROM numbers(30000);

SELECT '-- two LEFT JOINs into t_big: every join is estimated at 1 thousand rows and builds it';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '')
FROM (
    EXPLAIN SELECT count(), sum(y1.v), sum(y2.v)
    FROM t_small LEFT JOIN t_big AS y1 ON y1.k = t_small.k LEFT JOIN t_big AS y2 ON y2.k = t_small.k2
)
WHERE explain ILIKE '%Output rows:%' OR explain ILIKE '%Right: rows estimated%';

SELECT '-- RIGHT JOIN: estimated at its right input';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '')
FROM (EXPLAIN SELECT count(), sum(t_big.v) FROM t_big RIGHT JOIN t_small ON t_big.k = t_small.k)
WHERE explain ILIKE '%Output rows:%';

SELECT '-- INNER JOIN: estimated at the larger input';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '')
FROM (EXPLAIN SELECT count(), sum(t_big.v) FROM t_small INNER JOIN t_big ON t_big.k = t_small.k)
WHERE explain ILIKE '%Output rows:%';

SELECT '-- the result does not depend on the build sides';
SELECT count(), sum(y1.v), sum(y2.v), sum(t_small.x)
FROM t_small LEFT JOIN t_big AS y1 ON y1.k = t_small.k LEFT JOIN t_big AS y2 ON y2.k = t_small.k2;
SELECT count(), sum(y1.v), sum(y2.v), sum(t_small.x)
FROM t_small LEFT JOIN t_big AS y1 ON y1.k = t_small.k LEFT JOIN t_big AS y2 ON y2.k = t_small.k2
SETTINGS query_plan_join_swap_table = 'false';

DROP TABLE t_small;
DROP TABLE t_big;
