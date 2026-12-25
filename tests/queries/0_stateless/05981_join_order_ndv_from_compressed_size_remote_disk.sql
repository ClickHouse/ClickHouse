-- Tags: no-fasttest
-- no-fasttest: needs an S3 disk.

-- The estimate of the number of distinct values from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- needs the codec that the parts are stored with. On a remote disk the files of a part are not read to find it, and
-- neither the declared codec nor the metadata version of a part tell it: a codec-only `ALTER` does not rewrite the
-- parts, and a mutation of another column keeps the files of the column in a part with the current metadata version.
-- So the size of a unique key stored with `Delta` never makes it look like a constant.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_remote;

-- A unique key in the order of the rows: `Delta` compresses it to almost nothing, by the order of the values.
CREATE TABLE t_remote (id UInt32 CODEC(LZ4), k UInt32 CODEC(Delta(4), ZSTD(1)), x UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, default_compression_codec = 'ZSTD(1)', enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
INSERT INTO t_remote SELECT number, number, 0 FROM numbers(100000);

SELECT 'The number of distinct values that the self-join on the key is estimated with.';

-- The part stays as it was written.
ALTER TABLE t_remote MODIFY COLUMN k CODEC(ZSTD(1));
SELECT 'After the ALTER of the codec', round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_remote AS a JOIN t_remote AS b ON a.k = b.k);

-- The new part keeps the files of the key.
ALTER TABLE t_remote UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'After a mutation of another column', round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_remote AS a JOIN t_remote AS b ON a.k = b.k);

DROP TABLE t_remote;
