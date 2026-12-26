-- An aggregate projection matched by a folded null check must not be read from projection parts whose parent part
-- does not store a source column: such a column reads as its current default, and a change of the default creates
-- no mutation, so the states could be computed from another default.

SET enable_analyzer = 1;
SET optimize_use_projections_with_folded_null_checks = 1;
SET mutations_sync = 2;
SET alter_sync = 2;

DROP TABLE IF EXISTS t_proj_late_default;
CREATE TABLE t_proj_late_default (x UInt8)
ENGINE = MergeTree ORDER BY x SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_proj_late_default VALUES (1), (2);
ALTER TABLE t_proj_late_default ADD COLUMN v UInt64 DEFAULT 1;
ALTER TABLE t_proj_late_default ADD PROJECTION p (SELECT sumIf(v, x IS NOT NULL));
ALTER TABLE t_proj_late_default MATERIALIZE PROJECTION p;
ALTER TABLE t_proj_late_default MODIFY COLUMN v DEFAULT 10;

SELECT sum(v) FROM t_proj_late_default SETTINGS optimize_use_projections = 0;
SELECT sum(v) FROM t_proj_late_default SETTINGS prefer_optimize_projection = 1;
SELECT sum(v) FROM t_proj_late_default SETTINGS prefer_optimize_projection = 1, optimize_use_projections_with_folded_null_checks = 0;

-- Once the parent part stores the column, the projection is rebuilt from it and used.
ALTER TABLE t_proj_late_default MATERIALIZE COLUMN v;
ALTER TABLE t_proj_late_default MATERIALIZE PROJECTION p;
SELECT sum(v) FROM t_proj_late_default SETTINGS force_optimize_projection = 1, force_optimize_projection_name = 'p';

DROP TABLE t_proj_late_default;
