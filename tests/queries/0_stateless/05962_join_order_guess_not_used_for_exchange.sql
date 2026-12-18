-- A filter that neither an index nor column statistics estimate gets an assumed row count for the join order
-- (`query_plan_join_order_default_filter_selectivity`). The distributed plan must not choose an exchange by it.

DROP TABLE IF EXISTS t_one;
DROP TABLE IF EXISTS t_big;
DROP TABLE IF EXISTS t_small;
DROP TABLE IF EXISTS t_c;
DROP TABLE IF EXISTS t_d;

CREATE TABLE t_one (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS auto_statistics_types = '';
CREATE TABLE t_big (x UInt64, p UInt64) ENGINE = MergeTree ORDER BY x SETTINGS auto_statistics_types = '';
CREATE TABLE t_small (x UInt64, p UInt64) ENGINE = MergeTree ORDER BY x SETTINGS auto_statistics_types = '';
CREATE TABLE t_c (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS auto_statistics_types = '';
CREATE TABLE t_d (z UInt64) ENGINE = MergeTree ORDER BY z SETTINGS auto_statistics_types = '';

INSERT INTO t_one VALUES (0);
-- The filter `p = 1` keeps all rows: 20% of 50000 is below the broadcast limit, the real row count is above it.
INSERT INTO t_big SELECT number, 1 FROM numbers(50000);
INSERT INTO t_small SELECT number, 1 FROM numbers(1000);
INSERT INTO t_c VALUES (0);
INSERT INTO t_d VALUES (0);

SET enable_parallel_replicas = 0;
SET use_statistics = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_join_order_default_filter_selectivity = 0.2;
SET max_rows_to_group_by = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 2, enable_cascades_optimizer = 0;
SET distributed_plan_optimize_exchanges = 1, distributed_plan_force_exchange_kind = '', distributed_plan_force_shuffle_aggregation = 0;
SET distributed_plan_max_rows_to_broadcast = 20000;

SELECT 'join, filtered build side of 50000 rows', countIf(explain LIKE '%BroadcastExchange%') AS broadcast
FROM (EXPLAIN SELECT t_one.x FROM t_one JOIN (SELECT x FROM t_big WHERE p = 1) AS f ON t_one.x = f.x);

SELECT 'join, filtered build side of 1000 rows', countIf(explain LIKE '%BroadcastExchange%') AS broadcast
FROM (EXPLAIN SELECT t_one.x FROM t_one JOIN (SELECT x FROM t_small WHERE p = 1) AS f ON t_one.x = f.x);

-- A row count from the primary index still chooses the broadcast.
SELECT 'join, build side of 1000 rows', countIf(explain LIKE '%BroadcastExchange%') AS broadcast
FROM (EXPLAIN SELECT t_one.x FROM t_one JOIN (SELECT x FROM t_small) AS f ON t_one.x = f.x);

-- A row count computed from an assumed one is assumed too. The subquery is a join of three tables that is optimized on
-- its own: `join_use_nulls` keeps it out of the join graph of the `LEFT JOIN`. With the filter and without it, the plan
-- has the same broadcasts: the ones inside of the subquery, and none for the subquery itself.
SELECT 'join, build side is a join over a filtered table',
    (
        SELECT countIf(explain LIKE '%BroadcastExchange%')
        FROM (EXPLAIN SELECT count() FROM t_one LEFT JOIN
            (SELECT t_big.x AS x FROM t_big INNER JOIN t_c ON t_big.x = y INNER JOIN t_d ON y = z WHERE p = 1) AS s ON t_one.x = s.x
            SETTINGS join_use_nulls = 1, query_plan_optimize_join_order_limit = 10, use_hash_table_stats_for_join_reordering = 0)
    ) =
    (
        SELECT countIf(explain LIKE '%BroadcastExchange%')
        FROM (EXPLAIN SELECT count() FROM t_one LEFT JOIN
            (SELECT t_big.x AS x FROM t_big INNER JOIN t_c ON t_big.x = y INNER JOIN t_d ON y = z) AS s ON t_one.x = s.x
            SETTINGS join_use_nulls = 1, query_plan_optimize_join_order_limit = 10, use_hash_table_stats_for_join_reordering = 0)
    ) AS same_broadcasts_as_without_the_filter;

-- The aggregation over the filtered read is shuffled by its key, like the one over the whole table.
SELECT 'aggregation, filtered', countIf(explain LIKE '%ShuffleExchange%') AS shuffle
FROM (EXPLAIN SELECT x, count() FROM t_big WHERE p = 1 GROUP BY x);

SELECT 'aggregation', countIf(explain LIKE '%ShuffleExchange%') AS shuffle
FROM (EXPLAIN SELECT x, count() FROM t_big GROUP BY x);

SELECT count() FROM t_one JOIN (SELECT x FROM t_big WHERE p = 1) AS f ON t_one.x = f.x;

DROP TABLE t_one;
DROP TABLE t_big;
DROP TABLE t_small;
DROP TABLE t_c;
DROP TABLE t_d;
