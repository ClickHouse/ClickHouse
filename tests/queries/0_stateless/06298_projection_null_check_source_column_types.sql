-- An aggregate projection matched by a folded null check must not be read from projection parts whose states were
-- computed from another type of a source column: a type mutation does not rewrite a column the parent part does not store.

SET enable_analyzer = 1;
SET optimize_use_projections = 1;
SET optimize_use_projections_with_folded_null_checks = 1;
SET mutations_sync = 2;
SET alter_sync = 2;

-- A late-added column changes from non-nullable to nullable.
DROP TABLE IF EXISTS t_proj_types_to_nullable;
CREATE TABLE t_proj_types_to_nullable (id UInt64, x UInt8)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_proj_types_to_nullable VALUES (1, 1), (2, 1);
ALTER TABLE t_proj_types_to_nullable ADD COLUMN v UInt64;
ALTER TABLE t_proj_types_to_nullable ADD PROJECTION p (SELECT sumIf(ifNull(v, 10), x IS NOT NULL));
ALTER TABLE t_proj_types_to_nullable MATERIALIZE PROJECTION p;
ALTER TABLE t_proj_types_to_nullable MODIFY COLUMN v Nullable(UInt64);

SELECT sum(ifNull(v, 10)) FROM t_proj_types_to_nullable SETTINGS optimize_use_projections = 0;
SELECT sum(ifNull(v, 10)) FROM t_proj_types_to_nullable SETTINGS prefer_optimize_projection = 1;
SELECT sum(ifNull(v, 10)) FROM t_proj_types_to_nullable SETTINGS prefer_optimize_projection = 1, optimize_use_projections_with_folded_null_checks = 0;

-- A merge rebuilds the projection part, which then records the new type. It serves the query once the parent part
-- stores the column: a column it does not store reads as its current default, which can change without a mutation.
OPTIMIZE TABLE t_proj_types_to_nullable FINAL;
ALTER TABLE t_proj_types_to_nullable UPDATE v = v WHERE 1;
SELECT sum(ifNull(v, 10)) FROM t_proj_types_to_nullable SETTINGS force_optimize_projection_name = 'p';
DROP TABLE t_proj_types_to_nullable;

-- A nullable element of a `Tuple` becomes non-nullable, while the `Tuple` itself stays non-nullable.
DROP TABLE IF EXISTS t_proj_types_nested;
CREATE TABLE t_proj_types_nested (id UInt64, x UInt8)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_proj_types_nested VALUES (1, 1), (2, 1);
ALTER TABLE t_proj_types_nested ADD COLUMN v Tuple(a Nullable(UInt64));
ALTER TABLE t_proj_types_nested ADD PROJECTION p (SELECT sumIf(ifNull(v.a, 10), x IS NOT NULL));
ALTER TABLE t_proj_types_nested MATERIALIZE PROJECTION p;
ALTER TABLE t_proj_types_nested MODIFY COLUMN v Tuple(a UInt64) DEFAULT tuple(0);

SELECT sum(ifNull(v.a, 10)) FROM t_proj_types_nested SETTINGS optimize_use_projections = 0;
SELECT sum(ifNull(v.a, 10)) FROM t_proj_types_nested SETTINGS prefer_optimize_projection = 1;

-- A rebuild of a projection over a subcolumn fails: https://github.com/ClickHouse/ClickHouse/issues/120901
DROP TABLE t_proj_types_nested;
