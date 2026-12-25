-- `-0.` and `0.` are one key, but an aggregate function whose argument is that key sees the original values, also those of
-- the rows that miss a frozen table of the adaptive aggregator.

SET max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1;
SET adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, adaptive_aggregator_disable_thaw = 1;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;
SET collect_hash_table_stats_during_aggregation = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET optimize_aggregators_of_group_by_keys = 0;
SET allow_suspicious_low_cardinality_types = 1;

-- The last eight rows are the zeros, long after the table froze: the first is `-0.` and the last is `0.`. No other key repeats.
CREATE VIEW zeros_last AS SELECT number AS t, multiIf(number < 40000, toFloat64(number + 1), number % 2 = 0, -0., 0.) AS f64,
    toFloat32(f64) AS f32, toNullable(f64) AS n, toLowCardinality(f64) AS lc FROM numbers(40008);

-- The filters read aggregates: a filter on the key alone would run before the aggregation and leave one key, so nothing would
-- freeze. A `Nullable` key always stores the argument, and a `LowCardinality` key does not use the adaptive aggregator.
SELECT 'every row';
SELECT 'Float64', arraySort(arrayMap(x -> toString(x), groupArray(f64))) FROM zeros_last GROUP BY f64 HAVING groupArray(f64)[1] = 0
    SETTINGS log_comment = '06442 every row, Float64';
SELECT 'Float32', arraySort(arrayMap(x -> toString(x), groupArray(f32))) FROM zeros_last GROUP BY f32 HAVING groupArray(f32)[1] = 0
    SETTINGS log_comment = '06442 every row, Float32';
SELECT 'Nullable', arraySort(arrayMap(x -> toString(x), groupArray(n))) FROM zeros_last GROUP BY n HAVING groupArray(n)[1] = 0
    SETTINGS log_comment = '06442 every row, Nullable';
SELECT 'LowCardinality', arraySort(arrayMap(x -> toString(x), groupArray(lc))) FROM zeros_last GROUP BY lc HAVING groupArray(lc)[1] = 0;

-- The zeros of a `Float64` or `Float32` key combine into one record, which keeps a row for each function.
SELECT 'best rows';
SELECT 'Float64', toString(argMax(f64, t)), toString(argMin(f64, t)) FROM zeros_last GROUP BY f64 HAVING argMin(f64, t) = 0
    SETTINGS log_comment = '06442 best rows, Float64';
SELECT 'Float32', toString(argMax(f32, t)), toString(argMin(f32, t)) FROM zeros_last GROUP BY f32 HAVING argMin(f32, t) = 0
    SETTINGS log_comment = '06442 best rows, Float32';
SELECT 'Nullable', toString(argMax(n, t)), toString(argMin(n, t)) FROM zeros_last GROUP BY n HAVING argMin(n, t) = 0
    SETTINGS log_comment = '06442 best rows, Nullable';
SELECT 'LowCardinality', toString(argMax(lc, t)), toString(argMin(lc, t)) FROM zeros_last GROUP BY lc HAVING argMin(lc, t) = 0;

SELECT 'distinct values';
SELECT 'Float64', uniqExact(f64) FROM zeros_last GROUP BY f64 HAVING any(f64) = 0 SETTINGS log_comment = '06442 distinct values, Float64';
SELECT 'Float32', uniqExact(f32) FROM zeros_last GROUP BY f32 HAVING any(f32) = 0 SETTINGS log_comment = '06442 distinct values, Float32';
SELECT 'Nullable', uniqExact(n) FROM zeros_last GROUP BY n HAVING any(n) = 0 SETTINGS log_comment = '06442 distinct values, Nullable';
SELECT 'LowCardinality', uniqExact(lc) FROM zeros_last GROUP BY lc HAVING any(lc) = 0;

SYSTEM FLUSH LOGS query_log;
SELECT 'staged';
SELECT replaceOne(log_comment, '06442 ', ''), ProfileEvents['AdaptiveAggregationStagedRecords'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06442 %' AND event_date >= yesterday()
ORDER BY event_time_microseconds;
SELECT 'combined';
SELECT replaceOne(log_comment, '06442 ', ''), ProfileEvents['AdaptiveAggregationCombinedRows']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06442 best rows, Float%' AND event_date >= yesterday()
ORDER BY event_time_microseconds;
