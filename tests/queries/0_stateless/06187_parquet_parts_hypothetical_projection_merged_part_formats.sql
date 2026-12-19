-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A merged part records neither the parts of its merge nor the settings that chose their formats, so `EXPLAIN WHATIF` builds
-- the layouts of `Compact`, `Parquet` and `Wide` for its hypothetical projection part: three layouts of each format.
-- The estimate must weigh all of them, not stop at the room for two formats.

SET allow_experimental_parquet_parts = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0, enable_parallel_replicas = 0;
SET optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS t_parquet_whatif_merged;

CREATE TABLE t_parquet_whatif_merged (b UInt64, v UInt8) ENGINE = MergeTree ORDER BY b
SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 48, index_granularity_bytes = 1024, use_const_adaptive_granularity = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_block_number_column = 0, enable_block_offset_column = 0;

INSERT INTO t_parquet_whatif_merged SELECT number, 1 FROM numbers(250);
INSERT INTO t_parquet_whatif_merged SELECT number + 250, 1 FROM numbers(250);
OPTIMIZE TABLE t_parquet_whatif_merged FINAL;

SELECT level, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_whatif_merged' AND active;

CREATE HYPOTHETICAL PROJECTION p ON t_parquet_whatif_merged (SELECT b, sum(v) GROUP BY b)
WITH SETTINGS (index_granularity = 8192, min_bytes_for_wide_part = 100000000,
    min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 100, parquet_row_group_granularity_bytes = 0);

SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT b, sum(v) FROM t_parquet_whatif_merged GROUP BY b)
WHERE match(line, '^(status|empirical_status):');

DROP TABLE t_parquet_whatif_merged;
