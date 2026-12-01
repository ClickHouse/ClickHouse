-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `parquet_row_group_granularity_bytes` limits the uncompressed size of the values that a row group stores, which
-- are the full values. The size of the inserted block in memory can be many times smaller: a sparse column has only
-- the values that are not default, and a `LowCardinality` column that shares its dictionary, as a column read from
-- a `Wide` part does, does not count the dictionary. The row groups must be sized by the former.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_rg_sparse_src;
DROP TABLE IF EXISTS t_parquet_rg_sparse_dst;
DROP TABLE IF EXISTS t_parquet_rg_lc_src;
DROP TABLE IF EXISTS t_parquet_rg_lc_dst;

-- A sparse column: 40 bytes of values in a row of the file, and about 8 bytes in a row of the block in memory.

CREATE TABLE t_parquet_rg_sparse_src (id UInt64, s UInt256)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 0.5;

INSERT INTO t_parquet_rg_sparse_src SELECT number, toUInt256(number % 1000 = 0) FROM numbers(100000);

SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_parquet_rg_sparse_src' AND active ORDER BY column;

CREATE TABLE t_parquet_rg_sparse_dst (id UInt64, s UInt256)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_bytes = 65536, parquet_row_group_granularity_rows = 1000000;

INSERT INTO t_parquet_rg_sparse_dst SELECT * FROM t_parquet_rg_sparse_src SETTINGS max_insert_threads = 1, max_threads = 1;

-- The limit is applied to the average size of the rows of a block, so a row group can exceed it, but not by times.
SELECT part_type, rows, data_uncompressed_bytes >= 4000000, data_uncompressed_bytes / marks < 2 * 65536
FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_sparse_dst' AND active;

SELECT count(), sum(s) FROM t_parquet_rg_sparse_dst;

-- A `LowCardinality` column with a shared dictionary: about 1 KiB of values in a row of the file,
-- and a few bytes in a row of the block in memory.

CREATE TABLE t_parquet_rg_lc_src (id UInt64, s LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_parquet_rg_lc_src SELECT number, concat(toString(number), repeat('x', 1024)) FROM numbers(1000);

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_lc_src' AND active;

CREATE TABLE t_parquet_rg_lc_dst (id UInt64, s LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_bytes = 65536, parquet_row_group_granularity_rows = 1000000;

INSERT INTO t_parquet_rg_lc_dst SELECT * FROM t_parquet_rg_lc_src SETTINGS max_insert_threads = 1, max_threads = 1;

SELECT part_type, rows, data_uncompressed_bytes > 1000000, data_uncompressed_bytes / marks < 2 * 65536
FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rg_lc_dst' AND active;

SELECT count(), sum(length(s)) FROM t_parquet_rg_lc_dst;

DROP TABLE t_parquet_rg_sparse_src;
DROP TABLE t_parquet_rg_sparse_dst;
DROP TABLE t_parquet_rg_lc_src;
DROP TABLE t_parquet_rg_lc_dst;
