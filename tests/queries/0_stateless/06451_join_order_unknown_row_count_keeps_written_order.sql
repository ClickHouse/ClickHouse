-- The join order optimizer takes an input without a row count as one row. With such an input among the joined
-- tables, the order it chose depended on which sizes happened to be known. Here `a` (read with a filter that the
-- primary key does not narrow) and `p` (`LIMIT BY`) have no row count, and `p` used to be joined before `b`.
-- The joins of a query of more than two tables with such an input now keep the written order, unless
-- `query_plan_optimize_join_order_with_unknown_row_counts` is enabled. Each case prints the tables in plan order.

SET explain_query_plan_default = 'pretty'; -- the asserted lines are part of this format
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET collect_hash_table_stats_during_joins = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET use_statistics = 0;
SET enable_analyzer = 1;
-- Pin the settings randomized in CI that change the join graph or the plan shape (to their defaults).
SET enable_join_transitive_predicates = 1;
SET use_join_disjunctions_push_down = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_merge_filters = 1;
SET query_plan_remove_unused_columns = 1;
SET query_plan_join_order_use_interesting_orders = 0;
SET optimize_move_to_prewhere = 1;
SET max_rows_in_join = 0;
SET max_bytes_in_join = 0;

DROP TABLE IF EXISTS t_a;
DROP TABLE IF EXISTS t_b;
DROP TABLE IF EXISTS t_p;

CREATE TABLE t_a (c1 Int32, c2 Int64, c3 Int64) ENGINE = MergeTree PARTITION BY c1 ORDER BY (c1, c2, c3) SETTINGS auto_statistics_types = '';
CREATE TABLE t_b (c1 Int64) ENGINE = MergeTree ORDER BY c1 SETTINGS auto_statistics_types = '';
CREATE TABLE t_p (c1 Int64, c2 Int64, c3 Float64) ENGINE = MergeTree ORDER BY (c1, c2) SETTINGS auto_statistics_types = '';

INSERT INTO t_a SELECT 1, number, number % 10 FROM numbers(1000);
INSERT INTO t_b SELECT number FROM numbers(100000);
INSERT INTO t_p SELECT number, number % 10, number FROM numbers(20000);

SELECT '-- an input without a row count: the written order';
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\([^.]+\\.(\\w+)\\)')), ' ')
FROM
(
    EXPLAIN SELECT a.c3 AS k, count(), max(p.c3)
    FROM t_a AS a
    INNER JOIN t_b AS b ON b.c1 = a.c2
    LEFT JOIN (SELECT c1, c2, c3 FROM t_p ORDER BY c3 DESC LIMIT 1 BY c1, c2) AS p ON p.c1 = a.c2 AND p.c2 = a.c3
    WHERE a.c1 = 1
    GROUP BY k
)
WHERE explain LIKE '%ReadFromMergeTree%';

SELECT '-- query_plan_optimize_join_order_with_unknown_row_counts = 1: reordered by cost';
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\([^.]+\\.(\\w+)\\)')), ' ')
FROM
(
    EXPLAIN SELECT a.c3 AS k, count(), max(p.c3)
    FROM t_a AS a
    INNER JOIN t_b AS b ON b.c1 = a.c2
    LEFT JOIN (SELECT c1, c2, c3 FROM t_p ORDER BY c3 DESC LIMIT 1 BY c1, c2) AS p ON p.c1 = a.c2 AND p.c2 = a.c3
    WHERE a.c1 = 1
    GROUP BY k
    SETTINGS query_plan_optimize_join_order_with_unknown_row_counts = 1
)
WHERE explain LIKE '%ReadFromMergeTree%';

SELECT '-- the result does not depend on the join order';
SELECT sum(k), sum(c), sum(m) FROM (SELECT a.c3 AS k, count() AS c, max(p.c3) AS m
FROM t_a AS a
INNER JOIN t_b AS b ON b.c1 = a.c2
LEFT JOIN (SELECT c1, c2, c3 FROM t_p ORDER BY c3 DESC LIMIT 1 BY c1, c2) AS p ON p.c1 = a.c2 AND p.c2 = a.c3
WHERE a.c1 = 1
GROUP BY k);
SELECT sum(k), sum(c), sum(m) FROM (SELECT a.c3 AS k, count() AS c, max(p.c3) AS m
FROM t_a AS a
INNER JOIN t_b AS b ON b.c1 = a.c2
LEFT JOIN (SELECT c1, c2, c3 FROM t_p ORDER BY c3 DESC LIMIT 1 BY c1, c2) AS p ON p.c1 = a.c2 AND p.c2 = a.c3
WHERE a.c1 = 1
GROUP BY k SETTINGS query_plan_optimize_join_order_with_unknown_row_counts = 1);

DROP TABLE t_a;
DROP TABLE t_b;
DROP TABLE t_p;
