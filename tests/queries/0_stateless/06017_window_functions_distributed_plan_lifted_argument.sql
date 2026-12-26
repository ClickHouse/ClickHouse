-- A PARTITION BY window under make_distributed_plan must run per bucket also when the argument of the
-- window function is an expression: the plan scatters by the partition key and the window is below
-- the sorted gather, the same as for a plain column argument. An argument whose value depends on the
-- position of the row in the whole stream (rowNumberInAllBlocks) must not be computed per bucket: it is
-- computed before the sort for the window, so before the scatter (the input is sorted, so that the
-- numbers do not depend on the order of reading). Each query is then run distributed and local, the two
-- result lines per case must show the same value in the reference.

CREATE TABLE t_window_argument (a UInt32, v UInt32)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 256, index_granularity_bytes = 10485760;

INSERT INTO t_window_argument SELECT number % 5, number FROM numbers(1000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_max_rows_to_broadcast = 0, enable_join_runtime_filters = 0,
    distributed_plan_default_shuffle_join_bucket_count = 8, distributed_plan_default_reader_bucket_count = 8,
    optimize_read_in_order = 0, optimize_sorting_by_input_stream_properties = 1,
    distributed_plan_optimize_exchanges = 1, max_rows_to_group_by = 0;

SELECT '-- column argument';
EXPLAIN compact = 0, pretty = 1, actions = 0 SELECT sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_window_argument;
SELECT sum(cityHash64(v, s)) FROM (SELECT v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_window_argument) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT sum(cityHash64(v, s)) FROM (SELECT v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_window_argument) SETTINGS make_distributed_plan = 0;

SELECT '-- expression argument';
EXPLAIN compact = 0, pretty = 1, actions = 0 SELECT sum(v * 2) OVER (PARTITION BY a ORDER BY v) AS s FROM t_window_argument;
SELECT sum(cityHash64(v, s)) FROM (SELECT v, sum(v * 2) OVER (PARTITION BY a ORDER BY v) AS s FROM t_window_argument) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT sum(cityHash64(v, s)) FROM (SELECT v, sum(v * 2) OVER (PARTITION BY a ORDER BY v) AS s FROM t_window_argument) SETTINGS make_distributed_plan = 0;

SELECT '-- argument that depends on the row position in the whole stream';
EXPLAIN compact = 0, pretty = 1, actions = 0 SELECT sum(rowNumberInAllBlocks()) OVER (PARTITION BY a ORDER BY v) AS s FROM (SELECT a, v FROM t_window_argument ORDER BY v);
SELECT sum(cityHash64(v, s)) FROM (SELECT v, sum(rowNumberInAllBlocks()) OVER (PARTITION BY a ORDER BY v) AS s FROM (SELECT a, v FROM t_window_argument ORDER BY v)) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT sum(cityHash64(v, s)) FROM (SELECT v, sum(rowNumberInAllBlocks()) OVER (PARTITION BY a ORDER BY v) AS s FROM (SELECT a, v FROM t_window_argument ORDER BY v)) SETTINGS make_distributed_plan = 0;
