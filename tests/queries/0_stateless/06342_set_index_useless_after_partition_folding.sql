-- Setting `use_constant_folding_in_index_analysis` (src/Core/Settings.cpp) substitutes the partition
-- value of a part into the filter before the skip indexes of that part are analysed. Test
-- 04219_partition_minmax_skip_index_constants_folding.sql covers the same mechanism for a minmax index.
-- After the substitution the per-part condition of a set index can collapse into a constant, so the
-- index cannot rule anything out any more. It must then keep every candidate granule of that part.
-- Here `(p = 1 AND v = 2) OR p = 2` becomes `(0 AND v = 2) OR 1` in the part of p = 2, so the set index
-- on `v` is useless there and must not drop a single row of that part, while in the part of p = 1 the
-- same filter becomes `v = 2` and the index still prunes. Whether the index is used, and with which
-- per-part condition, must never change the result of the query.

DROP TABLE IF EXISTS t_set_folding;

CREATE TABLE t_set_folding (p UInt8, v UInt8, x UInt32, INDEX idx v TYPE set(100) GRANULARITY 1)
ENGINE = MergeTree PARTITION BY p ORDER BY x
-- 8 rows per partition in 4 granules of 2 rows; no implicit minmax index, so `idx` is the only skip index.
SETTINGS index_granularity = 2, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_set_folding SELECT 1, number % 4, number FROM numbers(8);
INSERT INTO t_set_folding SELECT 2, number % 4, number FROM numbers(8);

SET use_skip_indexes = 1;
SET secondary_indexes_enable_bulk_filtering = 1;
SET use_skip_indexes_on_data_read = 0;
SET use_skip_indexes_for_disjunctions = 0;
SET use_query_condition_cache = 0;

-- The filter keeps the 2 rows of p = 1 that have v = 2 (x = 2 and x = 6) and all 8 rows of p = 2:
-- 10 rows and sum(x) = (2 + 6) + (0 + 1 + 2 + 3 + 4 + 5 + 6 + 7) = 36, however the index is analysed.
SELECT 'folded, index on', count(), sum(x) FROM t_set_folding WHERE (p = 1 AND v = 2) OR p = 2
SETTINGS use_constant_folding_in_index_analysis = 1;

SELECT 'unfolded, index on', count(), sum(x) FROM t_set_folding WHERE (p = 1 AND v = 2) OR p = 2
SETTINGS use_constant_folding_in_index_analysis = 0;

SELECT 'folded, index off', count(), sum(x) FROM t_set_folding WHERE (p = 1 AND v = 2) OR p = 2
SETTINGS use_constant_folding_in_index_analysis = 1, use_skip_indexes = 0;

-- A filter that the substitution cannot turn into a constant: the index stays useful in both parts and
-- keeps the 2 rows with v = 2 of each of them, so 4 rows and sum(x) = (2 + 6) * 2 = 16.
SELECT 'folded, no partition column', count(), sum(x) FROM t_set_folding WHERE v = 2
SETTINGS use_constant_folding_in_index_analysis = 1;

SELECT 'index off, no partition column', count(), sum(x) FROM t_set_folding WHERE v = 2
SETTINGS use_skip_indexes = 0;

DROP TABLE t_set_folding;
