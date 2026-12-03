-- A frozen producer stages the count and key-only records of fixed-width keys through one cache line per partition
-- when they fill a line 12 or more at a time. Each check compares the adaptive aggregator's result with the feature off:
-- keys whose records fill a line from 12 to 16 at a time, keys whose records fill fewer and are not combined, counts
-- past the 255 of one record with the tails open (runs of 300 rows) and closed, 2048 partitions, spills, the spill of
-- one producer whose repeated keys open the tails, and tails that open and close while lines hold records.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET adaptive_aggregator_freeze_threshold = 128;
SET group_by_two_level_threshold = 10000000, group_by_two_level_threshold_bytes = 500000000;
SET collect_hash_table_stats_during_aggregation = 0;

SELECT 'UInt32 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt32 key, no aggregates',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'Float32 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toFloat32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toFloat32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt8 and UInt16 keys, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intHash32(number) % 250) AS a, toUInt16(intHash32(number + 1) % 400) AS b, count() AS c FROM numbers_mt(400000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt8(intHash32(number) % 250) AS a, toUInt16(intHash32(number + 1) % 400) AS b, count() AS c FROM numbers_mt(400000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 1));

SELECT 'Nullable(UInt32) key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 7 = 0, NULL, toUInt32(intHash64(number) % 100000)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 7 = 0, NULL, toUInt32(intHash64(number) % 100000)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'Nullable(UInt32) key, no aggregates',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 7 = 0, NULL, toUInt32(intHash64(number) % 100000)) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 7 = 0, NULL, toUInt32(intHash64(number) % 100000)) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt64 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt32 and UInt16 keys, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash32(number) % 1000) AS a, toUInt16(intHash32(number + 1) % 200) AS b, count() AS c FROM numbers_mt(400000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash32(number) % 1000) AS a, toUInt16(intHash32(number + 1) % 200) AS b, count() AS c FROM numbers_mt(400000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 1));

SELECT 'three UInt64 keys, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(number % 97) AS a, toUInt64(number % 89) AS b, toUInt64(intHash64(number) % 1000) AS d, count() AS c FROM numbers_mt(400000) GROUP BY a, b, d SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(number % 97) AS a, toUInt64(number % 89) AS b, toUInt64(intHash64(number) % 1000) AS d, count() AS c FROM numbers_mt(400000) GROUP BY a, b, d SETTINGS enable_adaptive_aggregator = 1));

SELECT 'four UInt64 keys, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(number % 97) AS a, toUInt64(number % 89) AS b, toUInt64(intHash64(number) % 1000) AS d, toUInt64(intHash64(number + 1) % 3) AS e, count() AS c FROM numbers_mt(400000) GROUP BY a, b, d, e SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(number % 97) AS a, toUInt64(number % 89) AS b, toUInt64(intHash64(number) % 1000) AS d, toUInt64(intHash64(number + 1) % 3) AS e, count() AS c FROM numbers_mt(400000) GROUP BY a, b, d, e SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt128 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt128(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt128(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'Nullable(UInt64) key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 7 = 0, NULL, toUInt64(intHash64(number) % 100000)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 7 = 0, NULL, toUInt64(intHash64(number) % 100000)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'Nullable(UInt32) and Nullable(UInt16) keys, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 5 = 0, NULL, toUInt32(intHash32(number) % 1000)) AS a, toNullable(toUInt16(number % 200)) AS b, count() AS c FROM numbers_mt(400000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 5 = 0, NULL, toUInt32(intHash32(number) % 1000)) AS a, toNullable(toUInt16(number % 200)) AS b, count() AS c FROM numbers_mt(400000) GROUP BY a, b SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt32 key in runs of 300 rows, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intDiv(number, 300)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0, max_block_size = 65536))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intDiv(number, 300)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_block_size = 65536));

SELECT 'UInt32 key, count, 20 threads',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0, max_threads = 20))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_threads = 20));

SELECT 'UInt32 key, count, spilled',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1));

SELECT 'UInt32 key, no aggregates, spilled',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1));

SELECT 'head and tail keys, count, spilled',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count() AS c FROM (SELECT if(number % 4 = 0, toUInt32(sqrt(number % 10000)), toUInt32(number + 1000000)) AS k FROM numbers_mt(400000)) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count() AS c FROM (SELECT if(number % 4 = 0, toUInt32(sqrt(number % 10000)), toUInt32(number + 1000000)) AS k FROM numbers_mt(400000)) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_threads = 1, max_bytes_before_external_group_by = 3200000, max_bytes_ratio_before_external_group_by = 0));

SELECT 'count past 255 while the tails are closed',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 65536 BETWEEN 30000 AND 30299, toUInt32(1000000000 + intDiv(number, 65536)), toUInt32(intHash64(number) % 100000)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0, max_block_size = 65536))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT if(number % 65536 BETWEEN 30000 AND 30299, toUInt32(1000000000 + intDiv(number, 65536)), toUInt32(intHash64(number) % 100000)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_block_size = 65536));

SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'combined_key_records_liveness';
SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1, log_comment = 'combined_key_records_spill_count';
SELECT toUInt32(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1, log_comment = 'combined_key_records_spill_keys';
SELECT k, count() AS c FROM (SELECT if(number % 4 = 0, toUInt32(sqrt(number % 10000)), toUInt32(number + 1000000)) AS k FROM numbers_mt(400000)) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, max_threads = 1, max_bytes_before_external_group_by = 3200000, max_bytes_ratio_before_external_group_by = 0, log_comment = 'combined_key_records_spill_head_tail';

-- The rows of 05878_adaptive_aggregator_tails_gate: one lane per producer, whose tails close and then reopen on the
-- watch or for the try.
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 1000;
SET adaptive_aggregator_freeze_threshold = 1, adaptive_aggregator_freeze_threshold_bytes = 0;
SET adaptive_aggregator_disable_thaw = 1, collect_hash_table_stats_during_aggregation = 0;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET optimize_aggregation_in_order = 0;

SELECT 'tails reopen, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count() AS c FROM (SELECT toUInt32(if(number % 12288 < 4096, number, 1000000000 + (number % 2) * 1000000 + intDiv(number, 16))) AS k FROM (
        SELECT number FROM numbers(0, 12288) UNION ALL SELECT number FROM numbers(12288, 12288)
        UNION ALL SELECT number FROM numbers(24576, 12288) UNION ALL SELECT number FROM numbers(36864, 12288))) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count() AS c FROM (SELECT toUInt32(if(number % 12288 < 4096, number, 1000000000 + (number % 2) * 1000000 + intDiv(number, 16))) AS k FROM (
        SELECT number FROM numbers(0, 12288) UNION ALL SELECT number FROM numbers(12288, 12288)
        UNION ALL SELECT number FROM numbers(24576, 12288) UNION ALL SELECT number FROM numbers(36864, 12288))) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'tails reopen, no aggregates',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT k FROM (SELECT toUInt32(if(number % 12288 < 4096, number, 1000000000 + (number % 2) * 1000000 + intDiv(number, 16))) AS k FROM (
        SELECT number FROM numbers(0, 12288) UNION ALL SELECT number FROM numbers(12288, 12288)
        UNION ALL SELECT number FROM numbers(24576, 12288) UNION ALL SELECT number FROM numbers(36864, 12288))) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT k FROM (SELECT toUInt32(if(number % 12288 < 4096, number, 1000000000 + (number % 2) * 1000000 + intDiv(number, 16))) AS k FROM (
        SELECT number FROM numbers(0, 12288) UNION ALL SELECT number FROM numbers(12288, 12288)
        UNION ALL SELECT number FROM numbers(24576, 12288) UNION ALL SELECT number FROM numbers(36864, 12288))) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'tails retry, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count() AS c FROM (SELECT toUInt32(number) AS k FROM (
        SELECT number FROM numbers(0, 1060000) UNION ALL SELECT number FROM numbers(2000000, 100)
        UNION ALL SELECT number FROM numbers(3000000, 100) UNION ALL SELECT number FROM numbers(4000000, 100))) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count() AS c FROM (SELECT toUInt32(number) AS k FROM (
        SELECT number FROM numbers(0, 1060000) UNION ALL SELECT number FROM numbers(2000000, 100)
        UNION ALL SELECT number FROM numbers(3000000, 100) UNION ALL SELECT number FROM numbers(4000000, 100))) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT k, count() AS c FROM (SELECT toUInt32(if(number % 12288 < 4096, number, 1000000000 + (number % 2) * 1000000 + intDiv(number, 16))) AS k FROM (
        SELECT number FROM numbers(0, 12288) UNION ALL SELECT number FROM numbers(12288, 12288)
        UNION ALL SELECT number FROM numbers(24576, 12288) UNION ALL SELECT number FROM numbers(36864, 12288))) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'combined_key_records_tails_reopen';
SELECT k, count() AS c FROM (SELECT toUInt32(number) AS k FROM (
        SELECT number FROM numbers(0, 1060000) UNION ALL SELECT number FROM numbers(2000000, 100)
        UNION ALL SELECT number FROM numbers(3000000, 100) UNION ALL SELECT number FROM numbers(4000000, 100))) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'combined_key_records_tails_retry';
SYSTEM FLUSH LOGS query_log;
SELECT 'producers froze', ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = 'combined_key_records_liveness' AND type = 'QueryFinish';
SELECT 'staged records spilled', log_comment, ProfileEvents['AdaptiveAggregationSpills'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment IN ('combined_key_records_spill_count', 'combined_key_records_spill_keys') AND type = 'QueryFinish'
ORDER BY log_comment;
SELECT 'head and tail keys spilled, tails closed', ProfileEvents['AdaptiveAggregationSpills'] > 0 AND ProfileEvents['AdaptiveAggregationTailClosures'] > 0
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = 'combined_key_records_spill_head_tail' AND type = 'QueryFinish';
SELECT 'tails closed and combined rows', ProfileEvents['AdaptiveAggregationTailClosures'] > 0 AND ProfileEvents['AdaptiveAggregationCombinedRows'] > 0
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = 'combined_key_records_tails_reopen' AND type = 'QueryFinish';
SELECT 'tails closed twice', ProfileEvents['AdaptiveAggregationTailClosures'] >= 2
FROM system.query_log WHERE current_database = currentDatabase() AND log_comment = 'combined_key_records_tails_retry' AND type = 'QueryFinish';
