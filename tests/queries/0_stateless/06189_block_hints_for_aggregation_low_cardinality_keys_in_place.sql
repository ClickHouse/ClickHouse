-- Keys that are not integers are not packed for a lookup table (see `use_block_hints_for_aggregation_key_ranges`), and
-- the first block of a thread is aggregated by the method of the keys like the next ones: the serialized method reads
-- `LowCardinality` keys through their dictionaries. If the first block had them expanded to full columns, a block of
-- 400 thousand rows with two strings of 250 bytes would take 200 MB, and these bytes would make the table two-level,
-- though it has one key.

DROP TABLE IF EXISTS t_low_cardinality_keys;
CREATE TABLE t_low_cardinality_keys (a LowCardinality(String), b LowCardinality(String), x UInt64) ENGINE = Memory;

INSERT INTO t_low_cardinality_keys
SELECT toLowCardinality(repeat('a', 250)), toLowCardinality(repeat('b', 250)), number FROM numbers(400000)
SETTINGS max_block_size = 400000, min_insert_block_size_rows = 400000, min_insert_block_size_bytes = 0, max_insert_threads = 1;

SET max_threads = 1;
SET group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;
-- The thresholds of a two-level table are in effect if the table can be written to disk, even with one thread.
-- The limit itself is far above what the queries use.
SET max_bytes_before_external_group_by = 100000000000, max_bytes_ratio_before_external_group_by = 0;
SET use_block_hints_for_aggregation_key_ranges = 1;

SELECT a = repeat('a', 250), b = repeat('b', 250), count() FROM t_low_cardinality_keys
GROUP BY a, b
SETTINGS log_comment = '06189_count';

SELECT a = repeat('a', 250), b = repeat('b', 250), count(), sum(x) FROM t_low_cardinality_keys
GROUP BY a, b
SETTINGS log_comment = '06189_count_and_sum';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AggregationConvertedToTwoLevel'], ProfileEvents['AggregationBlocksWithNarrowKeys']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND log_comment IN ('06189_count', '06189_count_and_sum')
ORDER BY log_comment;

DROP TABLE t_low_cardinality_keys;
