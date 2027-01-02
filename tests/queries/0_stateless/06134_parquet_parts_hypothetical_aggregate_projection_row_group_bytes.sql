-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `EXPLAIN WHATIF` sizes the row groups of a hypothetical aggregate projection in Parquet format as the writer of
-- such parts does: the states of aggregate functions are stored in the binary format, and the writer counts their
-- serialized size. Here a row stores 8 bytes of `b` and 8 bytes of the state of `sum(a)`, so the limit of 48 bytes
-- makes the row groups of 3, 3 and 1 rows. With the 16 bytes of the state in memory they would be of 2, 2, 2 and 1 rows.

SET allow_experimental_parquet_parts = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_parquet_whatif_agg_est;
DROP TABLE IF EXISTS t_parquet_whatif_agg_real;

CREATE TABLE t_parquet_whatif_agg_est (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_parquet_whatif_agg_real AS t_parquet_whatif_agg_est;

ALTER TABLE t_parquet_whatif_agg_real ADD PROJECTION p (SELECT b, sum(a) GROUP BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 48);

INSERT INTO t_parquet_whatif_agg_est SELECT number, number FROM numbers(7);
INSERT INTO t_parquet_whatif_agg_real SELECT number, number FROM numbers(7);

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_agg_est (SELECT b, sum(a) GROUP BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 48);

SELECT 'materialized';
SELECT part_type, rows, marks FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_whatif_agg_real' AND active;

-- The group of the first row group: one mark. The group at the end of the first row group and the start of the second one: two marks.
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT b, sum(a) FROM t_parquet_whatif_agg_real WHERE b = 2 GROUP BY b)
WHERE explain LIKE '%Granules:%';
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT b, sum(a) FROM t_parquet_whatif_agg_real WHERE b = 3 GROUP BY b)
WHERE explain LIKE '%Granules:%';

SELECT 'hypothetical';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT b, sum(a) FROM t_parquet_whatif_agg_est WHERE b = 2 GROUP BY b)
WHERE match(trim(explain), '^(status|marks|verdict):');
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT b, sum(a) FROM t_parquet_whatif_agg_est WHERE b = 3 GROUP BY b)
WHERE match(trim(explain), '^(status|marks|verdict):');

DROP TABLE t_parquet_whatif_agg_est;
DROP TABLE t_parquet_whatif_agg_real;
