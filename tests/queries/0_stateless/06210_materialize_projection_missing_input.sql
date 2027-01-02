DROP TABLE IF EXISTS t_projection_default;

CREATE TABLE t_projection_default (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
         materialize_projections_on_insert = 1, index_granularity = 1;

INSERT INTO t_projection_default SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_projection_default ADD COLUMN d UInt64 DEFAULT 500, ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_projection_default MATERIALIZE COLUMN d SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_default MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

-- The parent does not store `e`, so the projection must not store its `DEFAULT` either.
SELECT DISTINCT column FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_projection_default' AND active ORDER BY column;

SELECT e FROM t_projection_default WHERE b = 95
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT d, e FROM t_projection_default WHERE b = 95 SETTINGS optimize_use_projections = 1, optimize_read_in_order = 0;

DROP TABLE t_projection_default;
