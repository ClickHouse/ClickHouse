-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `min_level_for_parquet_part` of a projection is compared with the level of the parent part when the projection
-- parts are merged, as when the projection is materialized: projection parts themselves are always of level zero.

DROP TABLE IF EXISTS t_parquet_proj_level;

SET allow_experimental_parquet_parts = 1;

CREATE TABLE t_parquet_proj_level
(
    k UInt64,
    PROJECTION p (SELECT k ORDER BY k) WITH SETTINGS (min_level_for_parquet_part = 2)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_parquet_proj_level VALUES (1), (2);

OPTIMIZE TABLE t_parquet_proj_level FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'level 1', (SELECT level FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_proj_level' AND active),
    (SELECT part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_proj_level' AND active);

OPTIMIZE TABLE t_parquet_proj_level FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'level 2', (SELECT level FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_proj_level' AND active),
    (SELECT part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_proj_level' AND active);

SELECT k FROM t_parquet_proj_level ORDER BY k;

DROP TABLE t_parquet_proj_level;
