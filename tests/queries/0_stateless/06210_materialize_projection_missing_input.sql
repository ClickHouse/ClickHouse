DROP TABLE IF EXISTS t_projection_default;

CREATE TABLE t_projection_default (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
         materialize_projections_on_insert = 1, index_granularity = 1;

INSERT INTO t_projection_default SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_projection_default ADD COLUMN d UInt64 DEFAULT 500, ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_projection_default MATERIALIZE COLUMN d SETTINGS mutations_sync = 2;
ALTER TABLE t_projection_default MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
-- With `freeze_column_defaults_on_alter = 0` the rows of the old parts take the new default expression.
ALTER TABLE t_projection_default MODIFY COLUMN e UInt64 DEFAULT 700 SETTINGS freeze_column_defaults_on_alter = 0;

SELECT e FROM t_projection_default WHERE b = 95
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT d, e FROM t_projection_default WHERE b = 95 SETTINGS optimize_use_projections = 1, optimize_read_in_order = 0;

DROP TABLE t_projection_default;
