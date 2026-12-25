-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `EXPLAIN WHATIF` builds the layouts of each format that the writer can choose for a hypothetical projection part.
-- The part does not record the settings of its insert, so the shared and the owned states of the aggregation are both
-- possible: 8000 bytes of them choose `Compact`, 12000 bytes choose `Parquet`. The interval of the estimate must include
-- the layout of the `Parquet` part with five row groups that a real insert writes, not only the ones of `Compact` and `Wide`.

SET allow_experimental_parquet_parts = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;
SET optimize_aggregation_in_order = 0, max_block_size = 65409, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000;

DROP TABLE IF EXISTS t_parquet_whatif_alt_est;
DROP TABLE IF EXISTS t_parquet_whatif_alt_real;

CREATE TABLE t_parquet_whatif_alt_est (b UInt64, v UInt8) ENGINE = MergeTree ORDER BY b
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 48, index_granularity_bytes = 1024, use_const_adaptive_granularity = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_block_number_column = 0, enable_block_offset_column = 0;

CREATE TABLE t_parquet_whatif_alt_real AS t_parquet_whatif_alt_est;

ALTER TABLE t_parquet_whatif_alt_real ADD PROJECTION p (SELECT b, sum(v) GROUP BY b)
WITH SETTINGS (index_granularity = 8192, min_bytes_for_wide_part = 100000000, min_bytes_for_parquet_part = 10000,
    parquet_row_group_granularity_rows = 100, parquet_row_group_granularity_bytes = 0);

INSERT INTO t_parquet_whatif_alt_est SELECT number, 1 FROM numbers(500);
INSERT INTO t_parquet_whatif_alt_real SETTINGS max_block_size = 100, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 100000000 SELECT number, 1 FROM numbers(500);

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_alt_est (SELECT b, sum(v) GROUP BY b)
WITH SETTINGS (index_granularity = 8192, min_bytes_for_wide_part = 100000000, min_bytes_for_parquet_part = 10000,
    parquet_row_group_granularity_rows = 100, parquet_row_group_granularity_bytes = 0);

SELECT 'real', part_type, rows, marks - 1 FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_parquet_whatif_alt_real' AND name = 'p' AND active;

SELECT 'real read', marks FROM (EXPLAIN ESTIMATE SELECT b, sum(v) FROM t_parquet_whatif_alt_real GROUP BY b);

SELECT 'whatif', replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT b, sum(v) FROM t_parquet_whatif_alt_est GROUP BY b)
WHERE match(line, '^marks_span:');

DROP TABLE t_parquet_whatif_alt_est;
DROP TABLE t_parquet_whatif_alt_real;
