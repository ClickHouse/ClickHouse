-- Aggregation by `LowCardinality` dictionary index without aggregate functions marks the dictionary positions that are
-- already in the table and looks the table up only for the other ones. The marks must stay correct across blocks, when
-- the table becomes two-level by its memory (the thresholds are near the memory of the table, so that the conversion
-- happens after the first blocks), and when the partial results are written to temporary files.

SET max_threads = 1, max_rows_to_group_by = 0, optimize_aggregation_in_order = 0, use_columns_cache = 0;
SET enable_adaptive_aggregator = 0, max_block_size = 4096;

DROP TABLE IF EXISTS t_lc_keys_only;
CREATE TABLE t_lc_keys_only (id UInt64, k LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, index_granularity = 1024;

-- One part with a dictionary of 1000 values; the first blocks reference only a part of them.
INSERT INTO t_lc_keys_only SETTINGS low_cardinality_use_single_dictionary_for_part = 1
SELECT number, toString(if(number < 20000, number % 100, intHash64(number) % 1000)) FROM numbers(100000);

SELECT 'single level', count(), sum(toUInt64(k)) FROM (SELECT k FROM t_lc_keys_only GROUP BY k);

SELECT 'filtered', count(), sum(toUInt64(k)) FROM (SELECT k FROM t_lc_keys_only WHERE id % 3 = 0 GROUP BY k);

SELECT 'two level by bytes ' || toString(threshold), count(), sum(toUInt64(k))
FROM
(
    SELECT 65000 AS threshold, k FROM t_lc_keys_only GROUP BY k SETTINGS group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 65000
    UNION ALL
    SELECT 66000 AS threshold, k FROM t_lc_keys_only GROUP BY k SETTINGS group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 66000
    UNION ALL
    SELECT 68000 AS threshold, k FROM t_lc_keys_only GROUP BY k SETTINGS group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 68000
)
GROUP BY threshold
ORDER BY threshold;

SELECT 'parallel', count(), sum(toUInt64(k))
FROM (SELECT k FROM t_lc_keys_only GROUP BY k SETTINGS max_threads = 4, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 300000);

SELECT 'external', count(), sum(toUInt64(k))
FROM (SELECT k FROM t_lc_keys_only GROUP BY k SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1);

DROP TABLE t_lc_keys_only;
