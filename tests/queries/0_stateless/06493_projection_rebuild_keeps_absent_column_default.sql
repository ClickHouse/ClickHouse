-- A mutation that rebuilds a projection must not store in it a column that neither the part nor the projection stores, as one added
-- by `ADD COLUMN ... DEFAULT` later: the projection would keep the values of the default of that time after the default changes.

DROP TABLE IF EXISTS t_type;
DROP TABLE IF EXISTS t_materialize;
DROP TABLE IF EXISTS t_computed;
DROP TABLE IF EXISTS t_index;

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

-- a projection with a filter and a computed column
CREATE TABLE t_computed (a UInt64, b UInt64, dt DateTime('UTC'), PROJECTION p (SELECT *, toHour(dt) WHERE a < 100 ORDER BY b)) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_computed SELECT number, 100 - number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(10);
ALTER TABLE t_computed ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_computed MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2;
ALTER TABLE t_computed MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'computed', toHour(dt), e FROM t_computed WHERE a < 100 AND b = 95 SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'computed', toHour(dt), e FROM t_computed WHERE a < 100 AND b = 95 SETTINGS optimize_use_projections = 0;

-- a projection with an index over every numeric column
CREATE TABLE t_index
(
    a UInt64,
    b UInt64,
    d UInt64,
    PROJECTION p (SELECT *, d + 1 ORDER BY b) WITH SETTINGS (add_minmax_index_for_numeric_columns = 1)
) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_index SELECT number, 100 - number, number FROM numbers(10);
ALTER TABLE t_index ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_index MODIFY COLUMN d UInt32 SETTINGS mutations_sync = 2;
ALTER TABLE t_index MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT 'index', d, e FROM t_index WHERE b = 95 AND e = 700 SETTINGS force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT 'index', d, e FROM t_index WHERE b = 95 AND e = 700 SETTINGS optimize_use_projections = 0;

DROP TABLE t_type;
DROP TABLE t_materialize;
DROP TABLE t_computed;
DROP TABLE t_index;
