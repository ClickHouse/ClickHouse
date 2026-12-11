-- Window functions can be executed under make_distributed_plan=1: WindowStep is serialized for remote
-- execution and produces the same result as the non-distributed plan. This includes windows with
-- PARTITION BY, which may run per bucket below a sorted gather (see
-- 04837_distributed_plan_window_partition_shuffle for the plan shape); this file only checks results.

DROP TABLE IF EXISTS t_window_dist;

CREATE TABLE t_window_dist (a UInt32, v UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_window_dist SELECT number % 5, number FROM numbers(20);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_max_rows_to_broadcast = 0, enable_join_runtime_filters = 0;

SELECT '-- sum OVER (ORDER BY)';
SELECT v, sum(v) OVER (ORDER BY v) AS s FROM t_window_dist ORDER BY v SETTINGS distributed_plan_fallback_to_local_execution = 0;

SELECT '-- row_number OVER (ORDER BY)';
SELECT v, row_number() OVER (ORDER BY v) AS rn FROM t_window_dist ORDER BY v SETTINGS distributed_plan_fallback_to_local_execution = 0;

SELECT '-- rolling frame (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)';
SELECT v, sum(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS roll FROM t_window_dist ORDER BY v
SETTINGS distributed_plan_fallback_to_local_execution = 0;

SELECT '-- sum OVER (PARTITION BY a ORDER BY v)';
SELECT a, v, sum(v) OVER (PARTITION BY a ORDER BY v) FROM t_window_dist ORDER BY a, v SETTINGS distributed_plan_fallback_to_local_execution = 0;

-- The empty window is the only shape with no sort below the WindowStep, so it exercises the plain
-- gather (no order to maintain) rather than the sorted one.
SELECT '-- sum OVER () (empty window)';
SELECT v, sum(v) OVER () AS s FROM t_window_dist ORDER BY v SETTINGS distributed_plan_fallback_to_local_execution = 0;

DROP TABLE t_window_dist;

-- `theilsU` over a frame that starts at the partition start must stay fast under a distributed plan:
-- recalculating the whole frame on every row would not finish in reasonable time for this input size.
-- The data comes from a MergeTree table because ReadFromSystemNumbers is not serializable for remote execution.
DROP TABLE IF EXISTS t_window_crosstab;
CREATE TABLE t_window_crosstab (n UInt32) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_window_crosstab SELECT number FROM numbers(100000);

SELECT '-- theilsU window function under make_distributed_plan';
SELECT n, round(tu, 2)
FROM
(
    SELECT n, theilsU(n, n) OVER (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND 99999 FOLLOWING) AS tu
    FROM t_window_crosstab
)
ORDER BY n
LIMIT 1
SETTINGS distributed_plan_fallback_to_local_execution = 0;

DROP TABLE t_window_crosstab;

-- A PARTITION BY window read in order stays above a sorted gather (one bucket): the gather merges the window's sort.
DROP TABLE IF EXISTS t_window_in_order;
CREATE TABLE t_window_in_order (a UInt32, v UInt32) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 1301, index_granularity_bytes = 26179997;
SYSTEM STOP MERGES t_window_in_order;
INSERT INTO t_window_in_order SELECT number % 5, number FROM numbers(131004);
INSERT INTO t_window_in_order SELECT number % 5, number FROM numbers(126);

SELECT '-- sum OVER (PARTITION BY a ORDER BY v) read in order below a sorted gather';
SELECT a, v, sum(v) OVER (PARTITION BY a ORDER BY v) FROM t_window_in_order ORDER BY a, v FORMAT Null
SETTINGS make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_max_rows_to_broadcast = 0, enable_join_runtime_filters = 0,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_default_reader_bucket_count = 1,
    optimize_read_in_order = 1, query_plan_reuse_storage_ordering_for_window_functions = 1,
    read_in_order_use_virtual_row = 1, max_threads = 2, max_block_size = 42772;

DROP TABLE t_window_in_order;
