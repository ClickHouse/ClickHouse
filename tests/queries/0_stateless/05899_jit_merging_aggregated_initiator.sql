-- Tags: shard

-- The initiator's final conversion of merged GROUP BY results from shards and parallel replicas gives the same
-- result with JIT-compiled aggregate functions as without them. Each case runs once with JIT and once without.

DROP TABLE IF EXISTS t_jit_merge;

CREATE TABLE t_jit_merge
(
    k UInt64,
    g UInt8,
    x UInt32,
    n Nullable(UInt32),
    d Decimal(18, 2),
    f Float64
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_jit_merge
SELECT number % 5000, number % 7, number % 1000, if(number % 3 = 0, NULL, number % 100), (number % 1000) / 100,
    number % 777
FROM numbers(50000);

SET min_count_to_compile_aggregate_expression = 0;
SET optimize_aggregation_in_order = 0;
-- Without these a shard can send single-level blocks in the two-level cases.
SET max_bytes_before_external_group_by = 10000000000, max_bytes_ratio_before_external_group_by = 0,
    enable_memory_bound_merging_of_aggregation_results = 1;

SELECT '-- two-level, distributed_aggregation_memory_efficient = 1';
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, distributed_aggregation_memory_efficient = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k
) SETTINGS compile_aggregate_expressions = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k
) SETTINGS compile_aggregate_expressions = 0;

SELECT '-- two-level, distributed_aggregation_memory_efficient = 0';
SET distributed_aggregation_memory_efficient = 0;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k
) SETTINGS compile_aggregate_expressions = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k
) SETTINGS compile_aggregate_expressions = 0;

SELECT '-- single-level';
SET group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, distributed_aggregation_memory_efficient = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k
) SETTINGS compile_aggregate_expressions = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k
) SETTINGS compile_aggregate_expressions = 0;

SELECT '-- memory-bound merging';
-- Not in a subquery: the local plan of a subquery has one more step, and the merge is not memory-bound then.
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, distributed_aggregation_memory_efficient = 1,
    enable_memory_bound_merging_of_aggregation_results = 1, optimize_aggregation_in_order = 1, optimize_read_in_order = 1,
    prefer_localhost_replica = 1;
SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k ORDER BY k LIMIT 3 OFFSET 2000
SETTINGS compile_aggregate_expressions = 1;
SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
FROM remote('127.0.0.{1,2}', currentDatabase(), t_jit_merge) GROUP BY k ORDER BY k LIMIT 3 OFFSET 2000
SETTINGS compile_aggregate_expressions = 0;

SELECT '-- query-based parallel replicas';
SET optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM t_jit_merge GROUP BY k
) SETTINGS compile_aggregate_expressions = 1;
SELECT count(), sum(cityHash64(*)) FROM
(
    SELECT k, count(), sum(x), avg(x), min(x), max(f), sumIf(x, g > 3), avgIf(n, g < 5), sum(n), avg(d), uniqExact(x)
    FROM t_jit_merge GROUP BY k
) SETTINGS compile_aggregate_expressions = 0;

DROP TABLE t_jit_merge;
