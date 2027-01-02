-- The estimate of the number of distinct values from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- describes all rows of the read. The size of a column is known only in some of the parts: a Compact part does not keep
-- the sizes of its columns. The rows of the other parts can hold any values, so each of them counts as a distinct value.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_mostly_compact;
DROP TABLE IF EXISTS t_mostly_wide;

-- 100000 unique keys in a Compact part, then 1000 rows with one more key in a Wide part.
CREATE TABLE t_mostly_compact (id UInt32, k UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 200000, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
SYSTEM STOP MERGES t_mostly_compact;
INSERT INTO t_mostly_compact SELECT number, number FROM numbers(100000);
ALTER TABLE t_mostly_compact MODIFY SETTING min_rows_for_wide_part = 0;
INSERT INTO t_mostly_compact SELECT 100000 + number, 100000 FROM numbers(1000);

-- 100000 rows with 16 equally frequent keys in random order in a Wide part, then 1000 unique keys in a Compact part.
CREATE TABLE t_mostly_wide (id UInt32, k UInt32 CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0,
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576;
SYSTEM STOP MERGES t_mostly_wide;
INSERT INTO t_mostly_wide SELECT number, intHash32(number) % 16 FROM numbers(100000);
ALTER TABLE t_mostly_wide MODIFY SETTING min_rows_for_wide_part = 200000;
INSERT INTO t_mostly_wide SELECT 100000 + number, 1000000 + number FROM numbers(1000);

SELECT table, part_type, rows FROM system.parts
WHERE database = currentDatabase() AND table IN ('t_mostly_compact', 't_mostly_wide') AND active
ORDER BY table, rows DESC;

SELECT 'One key in the 1000 rows of the Wide part, with 100000 rows of unknown keys in the Compact part.';
SELECT 'The self-join has 1100000 rows', count() FROM t_mostly_compact AS a JOIN t_mostly_compact AS b ON a.k = b.k;
SELECT 'It is not estimated as a join on a constant: the key has thousands of values rather than one',
    1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 5000 AND 50000
FROM (EXPLAIN SELECT count() FROM t_mostly_compact AS a JOIN t_mostly_compact AS b ON a.k = b.k);
SELECT 'Without the estimate: a join with a unique key',
    round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM (EXPLAIN SELECT count() FROM t_mostly_compact AS a JOIN t_mostly_compact AS b ON a.k = b.k)
SETTINGS estimate_distinct_values_from_metadata = 0;

SELECT '16 keys in the 100000 rows of the Wide part, with 1000 rows of unknown keys in the Compact part.';
SELECT 'The estimate stays that of the Wide part',
    toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 1 / 1024 AND 1 / 4
FROM (EXPLAIN SELECT count() FROM t_mostly_wide AS a JOIN t_mostly_wide AS b ON a.k = b.k);

DROP TABLE t_mostly_compact;
DROP TABLE t_mostly_wide;
