-- A frozen table of the adaptive aggregator stages the rows that miss it, and the merge drains them. When every
-- aggregate takes any one row of its group, the drain applies only the record that creates a key, and skips the
-- later records of the key, whether an earlier record or the key's source cell gave the key its row. Every value
-- here is a function of its key, so a key that lost its row would show a default value.

SET max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1;
SET adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, adaptive_aggregator_disable_thaw = 1;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;
SET collect_hash_table_stats_during_aggregation = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- The values are functions of the key, which this optimization would take out of the aggregates.
SET optimize_aggregators_of_group_by_keys = 0;

-- 20000 keys of 10 rows each, spread over the stream, so most rows of a key reach the drain as records after its
-- first. The frozen table misses most rows, so its probe is bypassed and the rows of its own keys are staged too:
-- their records find the keys in the source cells.
CREATE VIEW scattered_rows AS SELECT toUInt64(number % 20000) AS k, toString(k) AS s FROM numbers(200000);

SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(s), any(k * 3) FROM scattered_rows GROUP BY k) SETTINGS log_comment = '06069 number key';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(s), any(k * 3) FROM scattered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT s, any(k) FROM scattered_rows GROUP BY s) SETTINGS log_comment = '06069 string key';
SELECT count(), sum(cityHash64(*)) FROM (SELECT s, any(k) FROM scattered_rows GROUP BY s) SETTINGS enable_adaptive_aggregator = 0;

SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '06069 ', '') AS aggregation, ProfileEvents['AdaptiveAggregationProbeBypasses'] > 0 AS bypassed,
    ProfileEvents['AdaptiveAggregationDrainedRecords'] > 20000 AS repeated_records
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06069 %' AND event_date >= yesterday()
ORDER BY event_time_microseconds;
