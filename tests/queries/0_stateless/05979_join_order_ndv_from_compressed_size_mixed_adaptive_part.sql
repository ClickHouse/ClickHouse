-- Adaptive codec selection picks the codec per compressed frame. A part written with it can start with general
-- purpose frames and continue with specialized ones, and after `enable_adaptive_codec_selection` is turned off it
-- must still give no estimate of the number of distinct values from its compressed size
-- (`estimate_distinct_values_from_metadata`).
-- The local disk is set explicitly: on a remote disk the files of the parts are not read to find their codec.
-- The index granularity is set explicitly: with a randomized tiny granularity the merge of 800000 rows is too slow.

SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_mixed;
DROP TABLE IF EXISTS t_plain;

CREATE TABLE t_mixed (id UInt32 CODEC(LZ4), k UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_bytes_for_wide_part = 0, default_compression_codec = 'LZ4',
    index_granularity = 8192, index_granularity_bytes = '10Mi',
    enable_adaptive_codec_selection = 1, adaptive_codec_selection_period = 1,
    min_compress_block_size = 65536, max_compress_block_size = 65536,
    ratio_of_defaults_for_sparse_serialization = 1;

-- A sparse `k` (randomized `ratio_of_defaults_for_sparse_serialization`) would not store its zeros.
-- The first frames of `k` hold hashes and are stored raw, the others hold zeros and are stored by `T64`.
INSERT INTO t_mixed SELECT number, if(number < 65536, cityHash64(number), 0) FROM numbers(400000);
INSERT INTO t_mixed SELECT number + 400000, 0 FROM numbers(400000);
OPTIMIZE TABLE t_mixed FINAL;

-- The part stores `k` by more than one codec. Which ones depends on the order in which the merge reads the rows.
SELECT length(mapKeys(codec_block_counts)) > 1 FROM mergeTreeCodecBlockCounts(currentDatabase(), 't_mixed') WHERE column = 'k';

SELECT 'adaptive on', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_mixed AS a JOIN t_mixed AS b ON a.k = b.k);

ALTER TABLE t_mixed MODIFY SETTING enable_adaptive_codec_selection = 0;

SELECT 'adaptive off, mixed part', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_mixed AS a JOIN t_mixed AS b ON a.k = b.k);

-- A part written without adaptive selection, with several frames of `LZ4`, gets the estimate: 10 distinct values.
CREATE TABLE t_plain (id UInt32 CODEC(LZ4), k UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_bytes_for_wide_part = 0, default_compression_codec = 'LZ4',
    index_granularity = 8192, index_granularity_bytes = '10Mi',
    enable_adaptive_codec_selection = 0, min_compress_block_size = 65536, max_compress_block_size = 65536;
INSERT INTO t_plain SELECT number, number % 10 FROM numbers(800000);

SELECT 'plain', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_plain AS a JOIN t_plain AS b ON a.k = b.k);

DROP TABLE t_mixed;
DROP TABLE t_plain;
