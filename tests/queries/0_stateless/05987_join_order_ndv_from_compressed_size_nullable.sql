-- The estimate of the number of distinct values from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- is not made for a `Nullable` column. Its size takes the NULLs for one more value that repeats, while an equality
-- between join keys does not match a NULL with a NULL, and the size does not tell how many NULLs there are.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_ones;
DROP TABLE IF EXISTS t_nulls;
DROP TABLE IF EXISTS t_lc_nulls;

-- A constant key, a key of NULLs, and the same in `LowCardinality`: each takes almost nothing compressed.
CREATE TABLE t_ones (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
CREATE TABLE t_nulls (id UInt32, k Nullable(UInt32) CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
CREATE TABLE t_lc_nulls (id UInt32, k LowCardinality(Nullable(String)) CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO t_ones SELECT number, 1 FROM numbers(100000);
INSERT INTO t_nulls SELECT number, NULL FROM numbers(100000);
INSERT INTO t_lc_nulls SELECT number, NULL FROM numbers(100000);

SELECT 'Self-joins on the key: the number of distinct values of the key that the join is estimated with.';
SELECT 'A constant, of which every row joins every row',
    round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_ones AS a JOIN t_ones AS b ON a.k = b.k);

SELECT 'Keys of NULLs: the rows of the self-join, and the number of distinct values that it is estimated with.';
SELECT 'NULLs', (SELECT count() FROM t_nulls AS a JOIN t_nulls AS b ON a.k = b.k),
    round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_nulls AS a JOIN t_nulls AS b ON a.k = b.k);
SELECT 'NULLs in LowCardinality', (SELECT count() FROM t_lc_nulls AS a JOIN t_lc_nulls AS b ON a.k = b.k),
    round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_lc_nulls AS a JOIN t_lc_nulls AS b ON a.k = b.k);

DROP TABLE t_ones;
DROP TABLE t_nulls;
DROP TABLE t_lc_nulls;
