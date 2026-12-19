-- A frozen table of the adaptive aggregator that stopped probing leaves out the rows that repeat their
-- previous row in the key and the compared arguments, when the aggregate functions ignore repeated rows. One
-- stream, whose table freezes at 128 keys and stops probing after 65536 rows, as no later row hits it.

SET max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1;
SET adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, adaptive_aggregator_disable_thaw = 1;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;
SET collect_hash_table_stats_during_aggregation = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- 50000 keys of four rows. `x` changes every second row, so each key has two values of each argument, and a
-- row where only the argument changes tests the comparison of that argument's width. The values of an odd key
-- differ only above the lowest byte or half of the width, so a comparison of fewer bytes misses them. `y`
-- changes every eighth row, so a row where only the key changes tests the comparison of the keys. A row taken
-- for a repeat by mistake loses its value.
CREATE VIEW runs AS SELECT intDiv(number, 4) AS k, intDiv(number, 2) AS x, intDiv(number, 8) AS y FROM numbers(200000);

SELECT 'UInt8', count(), sum(u) FROM (SELECT k, uniqExact(toUInt8(x)) AS u FROM runs GROUP BY k) SETTINGS log_comment = '06070 UInt8';
SELECT 'UInt16', count(), sum(u) FROM (SELECT k, uniqExact(toUInt16(if(k % 2 = 0, x, x * 256))) AS u FROM runs GROUP BY k)
    SETTINGS log_comment = '06070 UInt16';
SELECT 'UInt32', count(), sum(u) FROM (SELECT k, uniqExact(toUInt32(if(k % 2 = 0, x, x * 65536))) AS u FROM runs GROUP BY k)
    SETTINGS log_comment = '06070 UInt32';
SELECT 'UInt64', count(), sum(u) FROM (SELECT k, uniqExact(toUInt64(if(k % 2 = 0, x, x * 4294967296))) AS u FROM runs GROUP BY k)
    SETTINGS log_comment = '06070 UInt64';
SELECT 'FixedString(3)', count(), sum(u) FROM (SELECT k, uniqExact(toFixedString(toString(x % 1000), 3)) AS u FROM runs GROUP BY k)
    SETTINGS log_comment = '06070 FixedString(3)';
SELECT 'String', count(), sum(u) FROM (SELECT k, uniqExact(toString(x)) AS u FROM runs GROUP BY k) SETTINGS log_comment = '06070 String';
SELECT 'key', count(), sum(u) FROM (SELECT k, uniqExact(y) AS u FROM runs GROUP BY k) SETTINGS log_comment = '06070 key';

-- A block with rows of the NULL key leaves out no row. Under each NULL the key column holds the key of the
-- previous row, and `x` is that of the previous row too, so a NULL row looks like a repeat of that row.
SELECT 'NULL key', count(), sum(u), sumIf(u, k IS NULL) FROM (SELECT k, uniqExact(x) AS u
    FROM (SELECT if(number % 1000 = 999, NULL, intDiv(number, 4)) AS k, intDiv(number, 2) AS x FROM numbers(200000)) GROUP BY k)
    SETTINGS log_comment = '06070 NULL key';

SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '06070 ', '') AS aggregation, ProfileEvents['AdaptiveAggregationProbeBypasses'] AS bypasses
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06070 %' AND event_date >= yesterday()
ORDER BY event_time_microseconds;
