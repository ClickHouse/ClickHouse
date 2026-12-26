-- An aggregate projection matched by a folded null check must not be read from projection parts whose states were
-- computed while another source column was nullable: the analysis folds `ifNull(v, 10)` into `v` for a non-nullable `v`.

SET enable_analyzer = 1;
SET optimize_use_projections = 1;
SET optimize_use_projections_with_folded_null_checks = 1;
SET mutations_sync = 2;
SET alter_sync = 2;

-- A late-added nullable column changes its type: the parent part does not store it, so the mutation keeps the projection part.
DROP TABLE IF EXISTS t_proj_other_nullability;
CREATE TABLE t_proj_other_nullability (id UInt64, x UInt8)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_proj_other_nullability VALUES (1, 1), (2, 1);
ALTER TABLE t_proj_other_nullability ADD COLUMN v Nullable(UInt64);
ALTER TABLE t_proj_other_nullability ADD PROJECTION p (SELECT sumIf(ifNull(v, 10), x IS NOT NULL));
ALTER TABLE t_proj_other_nullability MATERIALIZE PROJECTION p;
ALTER TABLE t_proj_other_nullability MODIFY COLUMN v UInt64 DEFAULT 0;

SELECT sum(ifNull(v, 10)) FROM t_proj_other_nullability SETTINGS optimize_use_projections = 0;
SELECT sum(ifNull(v, 10)) FROM t_proj_other_nullability SETTINGS prefer_optimize_projection = 1;

-- A merge rebuilds the projection part, which then records `v` and serves the query.
OPTIMIZE TABLE t_proj_other_nullability FINAL;
SELECT sum(ifNull(v, 10)) FROM t_proj_other_nullability SETTINGS force_optimize_projection_name = 'p';
DROP TABLE t_proj_other_nullability;

-- The same after a killed type mutation: the parts keep the states computed from the nullable `v`.
DROP TABLE IF EXISTS t_proj_other_nullability_killed;
CREATE TABLE t_proj_other_nullability_killed (id UInt64, x UInt8, v Nullable(UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
ALTER TABLE t_proj_other_nullability_killed ADD PROJECTION p (SELECT argMax(ifNull(v, 10), isNull(x)));
INSERT INTO t_proj_other_nullability_killed VALUES (1, 1, NULL);
SYSTEM STOP MERGES t_proj_other_nullability_killed;
ALTER TABLE t_proj_other_nullability_killed MODIFY COLUMN v UInt64 DEFAULT 0 SETTINGS alter_sync = 0, mutations_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_proj_other_nullability_killed' SYNC FORMAT Null;
SYSTEM START MERGES t_proj_other_nullability_killed;

SELECT argMax(ifNull(v, 10), isNull(x)) FROM t_proj_other_nullability_killed SETTINGS optimize_use_projections = 0;
SELECT argMax(ifNull(v, 10), isNull(x)) FROM t_proj_other_nullability_killed SETTINGS prefer_optimize_projection = 1;
DROP TABLE t_proj_other_nullability_killed;
