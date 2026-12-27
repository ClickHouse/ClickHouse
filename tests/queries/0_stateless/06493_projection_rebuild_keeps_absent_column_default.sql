-- A mutation that rebuilds a projection must not store in it a column that neither the part nor the projection stores, as one added
-- by `ADD COLUMN ... DEFAULT` later: the projection would keep the values of the default of that time after the default changes.

DROP TABLE IF EXISTS t_type;
DROP TABLE IF EXISTS t_materialize;
DROP TABLE IF EXISTS t_filter;
DROP TABLE IF EXISTS t_index;
DROP TABLE IF EXISTS t_merged;

-- a type change of a column that the projection stores and the part does not
CREATE TABLE t_type (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_type SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_type ADD COLUMN d UInt64 DEFAULT 500;
ALTER TABLE t_type ADD PROJECTION p (SELECT * ORDER BY b);
ALTER TABLE t_type MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_type ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_type MODIFY COLUMN d String SETTINGS mutations_sync = 2;
ALTER TABLE t_type MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'type', d, e FROM t_type WHERE b = 95 SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'type', d, e FROM t_type WHERE b = 95 SETTINGS optimize_use_projections = 0;

-- `MATERIALIZE COLUMN` of a column that the projection stores and the part does not
CREATE TABLE t_materialize (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_materialize SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_materialize ADD COLUMN d UInt64 DEFAULT 500;
ALTER TABLE t_materialize ADD PROJECTION p (SELECT * ORDER BY b);
ALTER TABLE t_materialize MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_materialize ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_materialize MATERIALIZE COLUMN d SETTINGS mutations_sync = 2;
ALTER TABLE t_materialize MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'materialize', d, e FROM t_materialize WHERE b = 95 SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'materialize', d, e FROM t_materialize WHERE b = 95 SETTINGS optimize_use_projections = 0;

-- a type change of a column in the filter of the projection
CREATE TABLE t_filter (a UInt64, b UInt64, d UInt64, PROJECTION p (SELECT * WHERE d < 1000 ORDER BY b)) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_filter SELECT number, 100 - number, number FROM numbers(10);
ALTER TABLE t_filter ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_filter MODIFY COLUMN d UInt32 SETTINGS mutations_sync = 2;
ALTER TABLE t_filter MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'filter', d, e FROM t_filter WHERE d < 1000 AND b = 95 SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'filter', d, e FROM t_filter WHERE d < 1000 AND b = 95 SETTINGS optimize_use_projections = 0;

-- a type change of a column in the sorting key of the projection, with an index over every numeric column
CREATE TABLE t_index
(
    a UInt64,
    b UInt64,
    d UInt64,
    PROJECTION p (SELECT * ORDER BY b, d) WITH SETTINGS (add_minmax_index_for_numeric_columns = 1)
) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_index SELECT number, 100 - number, number FROM numbers(10);
ALTER TABLE t_index ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_index MODIFY COLUMN d UInt32 SETTINGS mutations_sync = 2;
ALTER TABLE t_index MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'index', d, e FROM t_index WHERE b = 95 AND e = 700 SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'index', d, e FROM t_index WHERE b = 95 AND e = 700 SETTINGS optimize_use_projections = 0;

-- projections rebuilt in several temporary parts, which are then merged: more rows than `min_insert_block_size_rows`
CREATE TABLE t_merged
(
    a UInt64,
    b UInt64,
    d UInt64,
    PROJECTION p (SELECT * ORDER BY b, d),
    PROJECTION p_index (SELECT * ORDER BY b, d) WITH SETTINGS (add_minmax_index_for_numeric_columns = 1)
) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 8192;
INSERT INTO t_merged SELECT number, 2200000 - number, number FROM numbers(2200000)
SETTINGS max_block_size = 3000000, max_insert_threads = 1, min_insert_block_size_rows = 3000000, min_insert_block_size_bytes = 0;
ALTER TABLE t_merged ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_merged MODIFY COLUMN d UInt32 SETTINGS mutations_sync = 2;
ALTER TABLE t_merged MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'merged', d, e FROM t_merged WHERE b = 2199995
SETTINGS force_optimize_projection_name = 'p', preferred_optimize_projection_name = 'p', optimize_read_in_order = 0;
SELECT 'merged', d, e FROM t_merged WHERE b = 2199995 AND e = 700
SETTINGS force_optimize_projection_name = 'p_index', preferred_optimize_projection_name = 'p_index', optimize_read_in_order = 0;
SELECT 'merged', d, e FROM t_merged WHERE b = 2199995 SETTINGS optimize_use_projections = 0;

DROP TABLE t_type;
DROP TABLE t_materialize;
DROP TABLE t_filter;
DROP TABLE t_index;
DROP TABLE t_merged;
