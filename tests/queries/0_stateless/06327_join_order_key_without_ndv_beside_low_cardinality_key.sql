-- An equi join on a key with a known number of distinct values (here from the dictionaries of a `LowCardinality`
-- column) and a key without one still assumes the latter unique: the join is not estimated with the selectivity of
-- the former alone. Two `LEFT JOIN`s from a small table into a large one on `k` (4 values) and `ts` (unique) are
-- estimated at the small table and build it twice, as without the number of distinct values of `k`.
-- The same query as the performance test `join_outer_without_statistics`.

SET explain_query_plan_default = 'pretty'; -- the asserted lines are part of this format
SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET use_hash_table_stats_for_join_reordering = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET enable_join_transitive_predicates = 1;
SET query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET max_rows_in_join = 0;
SET max_bytes_in_join = 0;
SET query_plan_join_order_use_interesting_orders = 0;
SET low_cardinality_max_dictionary_size = 8192;
SET low_cardinality_use_single_dictionary_for_part = 0;

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;

CREATE TABLE t1 (k LowCardinality(String), ts Int64, v Int8, w LowCardinality(String)) ENGINE = MergeTree ORDER BY (ts, k)
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;
CREATE TABLE t2 (k LowCardinality(String), a Int64, b Int64, x Int64) ENGINE = MergeTree ORDER BY (k, a)
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;

INSERT INTO t1 SELECT concat('h', toString(number % 4)), number * 23, toInt8(number % 3), concat('i', toString(number % 50)) FROM numbers(60000);
INSERT INTO t2 SELECT concat('h', toString((n * 23 + 5) % 4)), (n * 23 + 5) * 23, (n * 23 + 1) * 23, n FROM (SELECT number AS n FROM numbers(2500));
OPTIMIZE TABLE t1 FINAL;
OPTIMIZE TABLE t2 FINAL;

SELECT '-- both joins are estimated at 2.5 thousand rows and build them';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '')
FROM (
    EXPLAIN SELECT y2.w, y1.v, count(), sum(t2.x)
    FROM t2 LEFT JOIN t1 AS y1 ON y1.k = t2.k AND y1.ts = t2.b LEFT JOIN t1 AS y2 ON y2.k = t2.k AND y2.ts = t2.a
    GROUP BY ALL
)
WHERE explain ILIKE '%Output rows:%' OR explain ILIKE '%Right: rows estimated%';

SELECT '-- INNER JOIN: at most the larger input';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '')
FROM (EXPLAIN SELECT count() FROM t2 INNER JOIN t1 ON t1.k = t2.k AND t1.ts = t2.b)
WHERE explain ILIKE '%Output rows:%';

SELECT '-- the result';
SELECT y2.w, y1.v, count(), sum(t2.x)
FROM t2 LEFT JOIN t1 AS y1 ON y1.k = t2.k AND y1.ts = t2.b LEFT JOIN t1 AS y2 ON y2.k = t2.k AND y2.ts = t2.a
GROUP BY ALL ORDER BY ALL LIMIT 3;

DROP TABLE t1;
DROP TABLE t2;
