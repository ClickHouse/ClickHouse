-- A scatter destroys the order of its input, so a sorted gather below it is not needed. The expressions and filters
-- between them run below the exchange and the two become one shuffle, also if they drop the sort columns of the gather.

DROP TABLE IF EXISTS t_shuffle_through;

CREATE TABLE t_shuffle_through (a UInt32, b UInt32, v UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_shuffle_through SELECT number % 5, number % 3, number FROM numbers(1000);

-- max_rows_to_group_by must be 0, otherwise make_distributed_plan declines plans with an aggregation.
SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_max_rows_to_broadcast = 0, enable_join_runtime_filters = 0,
    distributed_plan_default_shuffle_join_bucket_count = 8, distributed_plan_default_reader_bucket_count = 8,
    optimize_read_in_order = 0, optimize_sorting_by_input_stream_properties = 1,
    distributed_plan_optimize_exchanges = 1, max_rows_to_group_by = 0;

-- Each case: the number of sorted gathers of the inner window in the plan, the distributed result, the local result.

SELECT '-- a filter that drops the sort column a';
SELECT count() FROM (EXPLAIN SELECT sum(s) OVER (PARTITION BY b ORDER BY v) FROM (SELECT b, v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_shuffle_through) WHERE s % 2 = 0 SETTINGS make_distributed_plan = 1) WHERE explain LIKE '%GatherExchange (sorted by (a ASC, v ASC))%' SETTINGS make_distributed_plan = 0;
SELECT count(), sum(cityHash64(v, s2)) FROM (SELECT v, sum(s) OVER (PARTITION BY b ORDER BY v) AS s2 FROM (SELECT b, v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_shuffle_through) WHERE s % 2 = 0) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT count(), sum(cityHash64(v, s2)) FROM (SELECT v, sum(s) OVER (PARTITION BY b ORDER BY v) AS s2 FROM (SELECT b, v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_shuffle_through) WHERE s % 2 = 0) SETTINGS make_distributed_plan = 0;

SELECT '-- a limit needs the rows gathered in order, so the gather stays';
SELECT count() FROM (EXPLAIN SELECT sum(s) OVER (PARTITION BY b ORDER BY v) FROM (SELECT b, v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_shuffle_through ORDER BY a, v LIMIT 100) SETTINGS make_distributed_plan = 1) WHERE explain LIKE '%GatherExchange (sorted by (a ASC, v ASC))%' SETTINGS make_distributed_plan = 0;
SELECT count(), sum(cityHash64(v, s2)) FROM (SELECT v, sum(s) OVER (PARTITION BY b ORDER BY v) AS s2 FROM (SELECT b, v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_shuffle_through ORDER BY a, v LIMIT 100)) SETTINGS distributed_plan_fallback_to_local_execution = 0;
SELECT count(), sum(cityHash64(v, s2)) FROM (SELECT v, sum(s) OVER (PARTITION BY b ORDER BY v) AS s2 FROM (SELECT b, v, sum(v) OVER (PARTITION BY a ORDER BY v) AS s FROM t_shuffle_through ORDER BY a, v LIMIT 100)) SETTINGS make_distributed_plan = 0;

DROP TABLE t_shuffle_through;
