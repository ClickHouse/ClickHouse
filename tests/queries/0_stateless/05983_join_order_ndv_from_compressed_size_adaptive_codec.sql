-- The estimate of the number of distinct values from the compressed size of a column (`estimate_distinct_values_from_metadata`)
-- needs the column to be stored by general purpose codecs. Adaptive codec selection (`enable_adaptive_codec_selection`)
-- stores blocks by specialized codecs or without compression, whatever codec is declared, and a part stays as it was
-- written after the codec of the column is altered or the setting is switched off.
-- The local disk is set explicitly: on a remote disk no part tells the codec that its files were written with.

SET estimate_distinct_values_from_metadata = 1;

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_alter_codec;
DROP TABLE IF EXISTS t_alter_setting;

-- Keys that are almost unique: the first block of them is random and is stored without compression, the other
-- blocks count up and take almost nothing with a specialized codec.
CREATE TABLE t_alter_codec (id UInt32, k UInt32)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    enable_adaptive_codec_selection = 1, adaptive_codec_selection_period = 1, default_compression_codec = 'ZSTD(1)',
    index_granularity = 8192, index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 65536;
INSERT INTO t_alter_codec SELECT number, if(number < 16384, cityHash64(number), number) FROM numbers(100000);
INSERT INTO t_alter_codec SELECT number, number FROM numbers(100000, 100000);
OPTIMIZE TABLE t_alter_codec FINAL;

CREATE TABLE t_alter_setting AS t_alter_codec;
INSERT INTO t_alter_setting SELECT number, if(number < 16384, cityHash64(number), number) FROM numbers(100000);
INSERT INTO t_alter_setting SELECT number, number FROM numbers(100000, 100000);
OPTIMIZE TABLE t_alter_setting FINAL;

SELECT 'The key takes less than 10 bits per row', sum(column_data_compressed_bytes) * 8 < 10 * sum(rows), 'in parts', count()
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_alter_codec' AND active AND column = 'k';

-- The parts stay as they were written.
ALTER TABLE t_alter_codec MODIFY COLUMN k CODEC(ZSTD(1));
ALTER TABLE t_alter_setting MODIFY SETTING enable_adaptive_codec_selection = 0;

SELECT 'Self-joins on the key: 1 if the join is estimated with less than 1024 distinct values of the key, from its compressed size.';
SELECT 'The codec of the column is altered to ZSTD', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_alter_codec AS a JOIN t_alter_codec AS b ON a.k = b.k);
SELECT 'The setting of the table is switched off', toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) > 1 / 1024
FROM (EXPLAIN SELECT count() FROM t_alter_setting AS a JOIN t_alter_setting AS b ON a.k = b.k);

DROP TABLE t_alter_codec;
DROP TABLE t_alter_setting;
