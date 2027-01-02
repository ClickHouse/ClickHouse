-- The cost of a projection with its own `index_granularity` is scaled by the rows that its granules actually hold.

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

-- Granules limited by `index_granularity_bytes` hold one row both in the table and in the projection,
-- so the projection with a smaller configured `index_granularity` gets no discount and a selective
-- read of the table by its primary key wins.
DROP TABLE IF EXISTS t_bytes;
CREATE TABLE t_bytes
(
    x UInt64, y UInt64, pad String,
    PROJECTION prj (SELECT x, y, pad ORDER BY y) WITH SETTINGS (index_granularity = 8)
)
ENGINE = MergeTree ORDER BY x
SETTINGS index_granularity = 8192, index_granularity_bytes = 1024, min_index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_bytes SELECT number, number % 16, repeat('x', 1024) FROM numbers(10000);

SELECT trimLeft(explain)
FROM (EXPLAIN projections = 1 SELECT sum(length(pad)) FROM t_bytes WHERE x < 100)
WHERE explain LIKE '%ReadFromMergeTree%';
SELECT sum(length(pad)) FROM t_bytes WHERE x < 100;

DROP TABLE t_bytes;

-- A merged projection part keeps its finer granules, so the projection is chosen right after a merge.
DROP TABLE IF EXISTS t_merged;
CREATE TABLE t_merged
(
    x UInt32, y UInt32,
    PROJECTION prj_y (SELECT x, y ORDER BY y) WITH SETTINGS (index_granularity = 8)
)
ENGINE = MergeTree ORDER BY x
SETTINGS index_granularity = 8192;

SYSTEM STOP MERGES t_merged;
INSERT INTO t_merged SELECT number, number % 16 FROM numbers(5000);
INSERT INTO t_merged SELECT number + 5000, number % 16 FROM numbers(5000);
SYSTEM START MERGES t_merged;
OPTIMIZE TABLE t_merged FINAL;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_merged' AND active;
SELECT trimLeft(explain)
FROM (EXPLAIN projections = 1 SELECT * FROM t_merged WHERE y = 0)
WHERE explain LIKE '%ReadFromMergeTree%';

DROP TABLE t_merged;
