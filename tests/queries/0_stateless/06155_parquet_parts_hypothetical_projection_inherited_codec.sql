-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet and OpenSSL

-- `EXPLAIN WHATIF` chooses the format of a hypothetical projection part with the codec inherited from the parent part,
-- as `MATERIALIZE PROJECTION` does. The parts were written with an encryption codec, so after `default_compression_codec`
-- changes to `LZ4` the projection is still written encrypted, which `Parquet` parts cannot be, so in `Wide` format with
-- one-row granules: two of them for `b = 2`, not one row group of three rows.

SET allow_experimental_parquet_parts = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_parquet_whatif_codec_est;
DROP TABLE IF EXISTS t_parquet_whatif_codec_real;

CREATE TABLE t_parquet_whatif_codec_est (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    default_compression_codec = 'AES_128_GCM_SIV', enable_block_number_column = 0, enable_block_offset_column = 0;

CREATE TABLE t_parquet_whatif_codec_real AS t_parquet_whatif_codec_est;

INSERT INTO t_parquet_whatif_codec_est SELECT number, number FROM numbers(7);
INSERT INTO t_parquet_whatif_codec_real SELECT number, number FROM numbers(7);

ALTER TABLE t_parquet_whatif_codec_est MODIFY SETTING default_compression_codec = 'LZ4';
ALTER TABLE t_parquet_whatif_codec_real MODIFY SETTING default_compression_codec = 'LZ4';

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_codec_est (SELECT a, b ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 3, parquet_row_group_granularity_bytes = 0);

ALTER TABLE t_parquet_whatif_codec_real ADD PROJECTION p (SELECT a, b ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 3, parquet_row_group_granularity_bytes = 0);
ALTER TABLE t_parquet_whatif_codec_real MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT 'real', part_type FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_parquet_whatif_codec_real' AND active;

SELECT 'real', trim(explain) FROM (EXPLAIN projections = 1 SELECT a, b FROM t_parquet_whatif_codec_real WHERE b = 2)
WHERE explain LIKE '%Granules:%';

SELECT 'whatif', trim(explain) FROM (EXPLAIN WHATIF SELECT a, b FROM t_parquet_whatif_codec_est WHERE b = 2)
WHERE match(trim(explain), '^(empirical_status|marks):');

DROP TABLE t_parquet_whatif_codec_est;
DROP TABLE t_parquet_whatif_codec_real;
