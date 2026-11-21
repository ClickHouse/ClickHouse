-- A frozen producer stages the count and key-only records of fixed-width keys through one cache line per partition.
-- Each check compares the result of the adaptive aggregator with the one of the feature off, for keys whose records
-- fill a line from 2 to 12 at a time and four UInt64 keys whose records do not combine, counts past the 255 of one
-- record, 2048 partitions and spilled records.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET adaptive_aggregator_freeze_threshold = 128;
SET group_by_two_level_threshold = 10000000, group_by_two_level_threshold_bytes = 500000000;
SET collect_hash_table_stats_during_aggregation = 0;

SELECT 'UInt64 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt32 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt32(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt64 key, no aggregates',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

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

SELECT 'Float64 key, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toFloat64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toFloat64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1));

SELECT 'UInt64 key in runs of 300 rows, count',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intDiv(number, 300)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0, max_block_size = 65536))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intDiv(number, 300)) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_block_size = 65536));

SELECT 'UInt64 key, count, 20 threads',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0, max_threads = 20))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_threads = 20));

SELECT 'UInt64 key, count, spilled',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1));

SELECT 'UInt64 key, no aggregates, spilled',
    (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 0))
    = (SELECT count(), sum(cityHash64(*)) FROM (SELECT toUInt64(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1));

SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, log_comment = 'combined_key_records_liveness';
SELECT toUInt64(intHash64(number) % 100000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1, log_comment = 'combined_key_records_spill_count';
SELECT toUInt64(intHash64(number) % 100000) AS k FROM numbers_mt(400000) GROUP BY k FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, max_bytes_before_external_group_by = 1, log_comment = 'combined_key_records_spill_keys';
SYSTEM FLUSH LOGS query_log;
SELECT 'producers froze', ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = 'combined_key_records_liveness' AND type = 'QueryFinish';
SELECT 'staged records spilled', log_comment, ProfileEvents['AdaptiveAggregationSpills'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment IN ('combined_key_records_spill_count', 'combined_key_records_spill_keys') AND type = 'QueryFinish'
ORDER BY log_comment;
