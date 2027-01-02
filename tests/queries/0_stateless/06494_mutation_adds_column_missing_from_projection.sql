-- A mutation that adds to a part a column that a projection requires also rebuilds the projection

SET mutations_sync = 2, optimize_use_projections = 1, optimize_read_in_order = 0;

DROP TABLE IF EXISTS t_compact_projection;
DROP TABLE IF EXISTS t_compact_index;
DROP TABLE IF EXISTS t_wide_index;
DROP TABLE IF EXISTS t_wide_json;
DROP TABLE IF EXISTS t_wide_partial;

-- `MATERIALIZE PROJECTION` of a `Compact` part adds `d` to the part
CREATE TABLE t_compact_projection (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0, index_granularity = 1;

INSERT INTO t_compact_projection SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_compact_projection ADD COLUMN d UInt64 DEFAULT 500;
ALTER TABLE t_compact_projection MATERIALIZE PROJECTION p;

-- every mutation of a `Compact` part adds `d`, even one that names neither `d` nor the projection
CREATE TABLE t_compact_index (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0, index_granularity = 1;

INSERT INTO t_compact_index SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_compact_index ADD COLUMN d UInt64 DEFAULT 500, ADD INDEX i a TYPE minmax;
ALTER TABLE t_compact_index MATERIALIZE INDEX i;

-- the index is built over `d`, so the part gets `d`
CREATE TABLE t_wide_index (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;

INSERT INTO t_wide_index SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_wide_index ADD COLUMN d UInt64 DEFAULT 500, ADD INDEX i d TYPE minmax;
ALTER TABLE t_wide_index MATERIALIZE INDEX i;

-- a mutation of a `JSON` column rewrites the whole `Wide` part
CREATE TABLE t_wide_json (a UInt64, b UInt64, j JSON, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;

INSERT INTO t_wide_json SELECT number, 100 - number, '{"x" : 1}' FROM numbers(10);
ALTER TABLE t_wide_json ADD COLUMN d UInt64 DEFAULT 500;
ALTER TABLE t_wide_json MODIFY COLUMN j JSON(x UInt32);

-- the part gets `d` but not `e`: the projection must not store `e` either, or it would keep the old `DEFAULT` of `e`
CREATE TABLE t_wide_partial (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;

INSERT INTO t_wide_partial SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_wide_partial ADD COLUMN d UInt64 DEFAULT 500, ADD COLUMN e UInt64 DEFAULT 600, ADD INDEX i d TYPE minmax;
ALTER TABLE t_wide_partial MATERIALIZE INDEX i;
ALTER TABLE t_wide_partial MODIFY COLUMN e UInt64 DEFAULT 700;

SELECT table, 'part', groupArray(column)
FROM
(
    SELECT table, column FROM system.parts_columns
    WHERE database = currentDatabase() AND active AND column NOT LIKE '\\_%'
    ORDER BY table, column_position
)
GROUP BY table ORDER BY table;

SELECT table, 'projection', groupArray(column)
FROM
(
    SELECT table, column FROM system.projection_parts_columns
    WHERE database = currentDatabase() AND active
    ORDER BY table, column_position
)
GROUP BY table ORDER BY table;

SELECT a, d FROM t_compact_projection WHERE b = 95 SETTINGS force_optimize_projection = 1;
SELECT a, d FROM t_compact_index WHERE b = 95 SETTINGS force_optimize_projection = 1;
SELECT a, d FROM t_wide_index WHERE b = 95 SETTINGS force_optimize_projection = 1;
SELECT a, d FROM t_wide_json WHERE b = 95 SETTINGS force_optimize_projection = 1;
SELECT a, d, e FROM t_wide_partial WHERE b = 95 SETTINGS force_optimize_projection = 1;

DROP TABLE t_compact_projection;
DROP TABLE t_compact_index;
DROP TABLE t_wide_index;
DROP TABLE t_wide_json;
DROP TABLE t_wide_partial;
