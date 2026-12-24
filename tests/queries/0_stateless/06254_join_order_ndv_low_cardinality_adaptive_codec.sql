-- Tags: no-random-merge-tree-settings
-- no-random-merge-tree-settings: the blocks of the stream have to be compressed with different codecs, which depends on the granules and the blocks.

-- The `Adaptive` codec picks a codec per block, so the streams of a `LowCardinality` column read at planning for the
-- number of distinct values (see `estimate_distinct_values_from_metadata`) can mix codecs. Reading them must work.

SET use_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET low_cardinality_max_dictionary_size = 8192;
SET low_cardinality_use_single_dictionary_for_part = 0;

DROP TABLE IF EXISTS t_adaptive_low_cardinality;

CREATE TABLE t_adaptive_low_cardinality (id UInt64, s LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 1,
    min_compress_block_size = 65536, max_compress_block_size = 65536;

-- Two parts so OPTIMIZE FINAL merges (adaptive selection runs only on merge). The indexes of the random rows do not
-- compress, the ones of the runs do.
INSERT INTO t_adaptive_low_cardinality SELECT number, 'value ' || toString(if(number < 500000, intHash32(number) % 200, intDiv(number, 2500) % 200)) FROM numbers(1000000);
INSERT INTO t_adaptive_low_cardinality SELECT number, 'value ' || toString(intDiv(number, 2500) % 200) FROM numbers(1000000, 1000000);
OPTIMIZE TABLE t_adaptive_low_cardinality FINAL;

-- Sanity: the indexes really have more than one codec, else the estimate below proves nothing.
SELECT 'mixed codecs', length(codec_block_counts) > 1
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_adaptive_low_cardinality)
WHERE column = 's' AND substream = 's';

SELECT 'the number of distinct values of the dictionary';
SELECT 1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) BETWEEN 150 AND 250
FROM (EXPLAIN SELECT count() FROM t_adaptive_low_cardinality AS a JOIN t_adaptive_low_cardinality AS b ON a.s = b.s);

DROP TABLE t_adaptive_low_cardinality;
