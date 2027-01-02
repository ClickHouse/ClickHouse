-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A `Parquet` part stores a `Tuple` with a `BFloat16` element in the binary format, and its writer sizes the row groups by
-- the serialized values of a few rows of each block. Here it sees only the 4-byte value of the first row and makes two row
-- groups of 2 rows, while every row stores about the same bytes, because the binary tuple and the native string compensate
-- each other. `EXPLAIN WHATIF` cannot know which rows the writer saw, so it calls the comparison too close to call.

SET allow_experimental_parquet_parts = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_parallel_replicas = 0, prefer_optimize_projection = 0, force_optimize_projection = 0;

DROP TABLE IF EXISTS t_parquet_whatif_binary_est;
DROP TABLE IF EXISTS t_parquet_whatif_binary_real;

CREATE TABLE t_parquet_whatif_binary_est (a UInt64, b UInt64, v Tuple(BFloat16, String), s String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 2, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_parquet_whatif_binary_real AS t_parquet_whatif_binary_est;

ALTER TABLE t_parquet_whatif_binary_real ADD PROJECTION p (SELECT a, b, v, s ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 110);

-- Both tables get the rows from `numbers` in the same order: the writer samples the first row of a block, and reading the
-- source table could change the order, for example with `force_primary_key_reverse_order`.
INSERT INTO t_parquet_whatif_binary_est
SELECT number, number, tuple(toBFloat16(1), repeat('x', if(number = 0, 1, 100))), repeat('y', if(number = 0, 100, 1)) FROM numbers(4);
INSERT INTO t_parquet_whatif_binary_real
SELECT number, number, tuple(toBFloat16(1), repeat('x', if(number = 0, 1, 100))), repeat('y', if(number = 0, 100, 1)) FROM numbers(4);

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_binary_est (SELECT a, b, v, s ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 110);

SELECT 'materialized';
SELECT part_type, rows, marks FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_whatif_binary_real' AND active;
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT a, b, v, s FROM t_parquet_whatif_binary_real WHERE b = 1)
WHERE explain LIKE '%Granules:%';

SELECT 'hypothetical';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, b, v, s FROM t_parquet_whatif_binary_est WHERE b = 1)
WHERE match(trim(explain), '^(status|verdict):');

DROP TABLE t_parquet_whatif_binary_est;
DROP TABLE t_parquet_whatif_binary_real;

-- The same with one-row batches: the sizes of the binary values differ between the batches, not within one.
CREATE TABLE t_parquet_whatif_binary_est (a UInt64, b UInt64, v Tuple(BFloat16, String), s String) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_parquet_whatif_binary_real AS t_parquet_whatif_binary_est;

ALTER TABLE t_parquet_whatif_binary_real ADD PROJECTION p (SELECT a, b, v, s ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 170);

-- Both tables get the rows from `numbers` in the same order: the writer samples the first row of a block, and reading the
-- source table could change the order, for example with `force_primary_key_reverse_order`.
INSERT INTO t_parquet_whatif_binary_est
SELECT number, number, tuple(toBFloat16(1), repeat('x', if(number = 0, 1, 100))), repeat('y', if(number = 0, 100, 1)) FROM numbers(2);
INSERT INTO t_parquet_whatif_binary_real
SELECT number, number, tuple(toBFloat16(1), repeat('x', if(number = 0, 1, 100))), repeat('y', if(number = 0, 100, 1)) FROM numbers(2);

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_binary_est (SELECT a, b, v, s ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 170);

SELECT 'materialized, one-row batches';
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT a, b, v, s FROM t_parquet_whatif_binary_real WHERE b = 1)
WHERE explain LIKE '%Granules:%';

SELECT 'hypothetical, one-row batches';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, b, v, s FROM t_parquet_whatif_binary_est WHERE b = 1 SETTINGS max_block_size = 1)
WHERE match(trim(explain), '^(status|verdict):');

DROP TABLE t_parquet_whatif_binary_est;
DROP TABLE t_parquet_whatif_binary_real;
