-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `EXPLAIN WHATIF` simulates the marks of a hypothetical projection in Parquet format the way the writer of such
-- parts fills the row groups: the rows that do not fill a row group are a row group of their own, they are not
-- attached to the previous one. Here the 7 rows make the row groups of 3, 3 and 1 rows, and the filter selects
-- the row of the last one, so the last two marks are read, as from the materialized projection.

SET allow_experimental_parquet_parts = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_parquet_whatif_est;
DROP TABLE IF EXISTS t_parquet_whatif_real;

CREATE TABLE t_parquet_whatif_est (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_parquet_whatif_real AS t_parquet_whatif_est;

ALTER TABLE t_parquet_whatif_real ADD PROJECTION p (SELECT a, b ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 3, parquet_row_group_granularity_bytes = 0);

INSERT INTO t_parquet_whatif_est SELECT number, number FROM numbers(7);
INSERT INTO t_parquet_whatif_real SELECT number, number FROM numbers(7);

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_est (SELECT a, b ORDER BY b)
WITH SETTINGS (min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 3, parquet_row_group_granularity_bytes = 0);

SELECT 'materialized';
SELECT part_type, rows, marks FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_whatif_real' AND active;
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT a, b FROM t_parquet_whatif_real WHERE b = 6)
WHERE explain LIKE '%ReadFromMergeTree%' OR explain LIKE '%Granules:%';

SELECT 'hypothetical';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, b FROM t_parquet_whatif_est WHERE b = 6)
WHERE match(trim(explain), '^(status|marks|verdict):');

-- A filter that selects the rows of the first row group reads one mark.
SELECT 'materialized';
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT a, b FROM t_parquet_whatif_real WHERE b = 1)
WHERE explain LIKE '%ReadFromMergeTree%' OR explain LIKE '%Granules:%';

SELECT 'hypothetical';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, b FROM t_parquet_whatif_est WHERE b = 1)
WHERE match(trim(explain), '^(status|marks|verdict):');

DROP TABLE t_parquet_whatif_est;
DROP TABLE t_parquet_whatif_real;
