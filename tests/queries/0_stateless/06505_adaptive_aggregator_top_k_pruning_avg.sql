SET max_threads = 1, max_block_size = 256, compile_aggregate_expressions = 0, max_rows_to_group_by = 0,
    optimize_aggregation_in_order = 0, group_by_two_level_threshold = 1000000, group_by_two_level_threshold_bytes = 0,
    query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1,
    enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 64,
    adaptive_aggregator_freeze_threshold_bytes = 0, collect_hash_table_stats_during_aggregation = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, min_bytes_before_external_group_by = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0,
    exact_rows_before_limit = 0;

-- Each key has two values. The highest single value belongs to a group whose mean is zero.
CREATE VIEW avg_pairs AS SELECT toUInt64(number % 1024) AS k, number >= 1024 AS second FROM numbers(2048);

SELECT k, avg(if(k = 1023, if(second, -10000, 10000), toInt32(k + second))) AS a, count()
FROM avg_pairs GROUP BY k ORDER BY a DESC LIMIT 2 SETTINGS log_comment = '06505/descending';

-- The NULL key wins. The group with key zero has no non-NULL values.
SELECT nullIf(k, 1) AS g, avg(nullIf(k * (1 + second), 0)) AS a
FROM avg_pairs GROUP BY g ORDER BY a LIMIT 2 SETTINGS log_comment = '06505/ascending';

-- NaN ranks after numbers and before NULL. A NULL argument contributes neither a value nor a count.
SELECT avg(multiIf(k = 1022 AND second, -0.25, k = 1023, nan, NULL)) AS a
FROM avg_pairs GROUP BY k ORDER BY a DESC LIMIT 3;

-- Summing 200 copies of 0.1 rounds up enough to beat the largest input.
SELECT least(number, toUInt64(1024)) AS k FROM numbers(1224)
GROUP BY k ORDER BY avg(multiIf(number = 0, 0.10000000000000002, k = 1024, 0.1, 0.)) DESC LIMIT 1
SETTINGS log_comment = '06505/rounding';

-- Decimal averages rank by their floating-point results. Dates round to whole days.
SELECT k, avg(toDecimal64(k + second, 2)) AS a FROM avg_pairs GROUP BY k ORDER BY a DESC LIMIT 1
SETTINGS log_comment = '06505/decimal';

SELECT k, avg(toDate(k + second)) AS a FROM avg_pairs GROUP BY k ORDER BY a LIMIT 1
SETTINGS log_comment = '06505/date';

-- With `NULLS FIRST`, a group with no values ranks first in the selection by result.
SELECT k, avg(nullIf(toFloat32(k), 0)) AS a FROM avg_pairs GROUP BY k ORDER BY a DESC NULLS FIRST LIMIT 1
SETTINGS log_comment = '06505/nulls_first';

-- The accumulator of the largest inputs wraps to zero, so their minimum cannot bound their mean.
SELECT k, avg(if(k = 1023, bitShiftLeft(toUInt64(1), 63), k + 1)) AS a
FROM avg_pairs GROUP BY k ORDER BY a LIMIT 1 SETTINGS log_comment = '06505/overflow';

-- Two finite inputs can have an infinite sum.
SELECT k, avg(if(k = 1023, 1e308, 1.)) AS a
FROM avg_pairs GROUP BY k ORDER BY a DESC LIMIT 1 SETTINGS log_comment = '06505/float_overflow';

-- Both the NULL key and an ordinary key lead in the first spilled table. Their final means
-- are zero, so using either partial mean as a floor would discard the winner.
WITH number % 4096 AS id
SELECT nullIf(toUInt64(id), 0) AS k, avg(if(id < 2, if(number < 4096, 20000, -20000), toInt64(id))) AS a
FROM numbers(8192) GROUP BY k ORDER BY a DESC LIMIT 1
SETTINGS adaptive_aggregator_freeze_threshold = 1000000, max_untracked_memory = 1,
    max_bytes_before_external_group_by = 100000, log_comment = '06505/spill';

SYSTEM FLUSH LOGS query_log;
SELECT substring(log_comment, 7), ProfileEvents['AdaptiveAggregationPrunedRecords'] > 0,
    ProfileEvents['AdaptiveAggregationTableSpills'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND is_initial_query AND startsWith(log_comment, '06505/')
ORDER BY log_comment;

DROP VIEW avg_pairs;
