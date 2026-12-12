-- Aggregation by `LowCardinality` dictionary index keeps the dictionary of the whole `MergeTree` part for the keys
-- of the result. A function over the key is evaluated on the whole dictionary, so the result of the aggregation
-- must not carry the values of the rows that did not reach it: here `space` would throw `TOO_LARGE_STRING_SIZE`
-- for the key `1000001` that `WHERE` filtered out.

SET allow_suspicious_low_cardinality_types = 1;
SET max_threads = 1, max_rows_to_group_by = 0, optimize_aggregation_in_order = 0, use_columns_cache = 0;
SET optimize_use_projections = 0, optimize_trivial_count_query = 0;

DROP TABLE IF EXISTS t_lc_unused_values;
CREATE TABLE t_lc_unused_values (id UInt64, k LowCardinality(UInt64), n LowCardinality(Nullable(UInt64)), v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, index_granularity = 8192;

INSERT INTO t_lc_unused_values SETTINGS low_cardinality_use_single_dictionary_for_part = 1
SELECT number, if(number = 100, 1000001, number % 7), if(number = 100, 1000001, if(number % 7 = 0, NULL, number % 7)), number
FROM numbers(101);

SELECT 'single level';
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY k ORDER BY k;

SELECT 'nullable key';
SELECT n, length(space(n)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY n ORDER BY n;

SELECT 'two level';
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY k ORDER BY k
SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;

-- The partial results are written to temporary files and merged from them.
SELECT 'external aggregation';
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY k ORDER BY k
SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;
SELECT n, length(space(n)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY n ORDER BY n
SETTINGS group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0;

SELECT 'several threads';
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY k ORDER BY k
SETTINGS max_threads = 4, max_block_size = 8, merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;

SELECT 'with totals';
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values WHERE id < 100 GROUP BY k WITH TOTALS ORDER BY k;

SELECT 'filter by key';
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values WHERE k < 3 GROUP BY k ORDER BY k;

-- Every value of the dictionary is in the result: the dictionary is kept as is.
SELECT 'all values';
SELECT k, sum(v) FROM t_lc_unused_values GROUP BY k ORDER BY k;
SELECT n, sum(v) FROM t_lc_unused_values GROUP BY n ORDER BY n;

-- The value that is a key of the result is still an error.
SELECT k, length(space(k)), sum(v) FROM t_lc_unused_values GROUP BY k ORDER BY k; -- { serverError TOO_LARGE_STRING_SIZE }

DROP TABLE t_lc_unused_values;
