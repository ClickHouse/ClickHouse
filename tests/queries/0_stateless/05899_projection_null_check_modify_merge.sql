-- https://github.com/ClickHouse/ClickHouse/pull/126018#discussion_r4307283951
-- Projection states computed from a nullable column must not answer `isNull` of the column after it became non-nullable.

SET optimize_use_projections_with_folded_null_checks = 1;

DROP TABLE IF EXISTS projection_null_check_modify;
CREATE TABLE projection_null_check_modify
(
    id UInt64,
    x Nullable(UInt8),
    PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)))
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO projection_null_check_modify VALUES (1, NULL), (2, 1);

-- A completed change of the nullability rebuilds the projection.
ALTER TABLE projection_null_check_modify MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 2;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_modify
SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_modify
SETTINGS force_optimize_projection = 1;
DROP TABLE projection_null_check_modify;

-- A merge of a part which kept the old nullable column (the mutation was killed) rebuilds the projection.
DROP TABLE IF EXISTS projection_null_check_merge;
CREATE TABLE projection_null_check_merge
(
    id UInt64,
    x Nullable(UInt8),
    PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)))
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO projection_null_check_merge VALUES (1, NULL), (2, 1);
SYSTEM STOP MERGES projection_null_check_merge;
ALTER TABLE projection_null_check_merge DROP COLUMN x, ADD COLUMN x UInt8 SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 'projection_null_check_merge' SYNC FORMAT Null;
INSERT INTO projection_null_check_merge VALUES (3, 7);
SYSTEM START MERGES projection_null_check_merge;
OPTIMIZE TABLE projection_null_check_merge FINAL;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_merge
SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_merge
SETTINGS force_optimize_projection = 1;
DROP TABLE projection_null_check_merge;

-- A projection materialized over a late-added nullable column that the parent part does not store:
-- after the column becomes non-nullable, a merge rebuilds the projection instead of merging the old states.
DROP TABLE IF EXISTS projection_null_check_late_add;
CREATE TABLE projection_null_check_late_add (id UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO projection_null_check_late_add VALUES (1), (2);
ALTER TABLE projection_null_check_late_add ADD COLUMN x Nullable(UInt8);
ALTER TABLE projection_null_check_late_add ADD PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)));
ALTER TABLE projection_null_check_late_add MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE projection_null_check_late_add MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 2;
INSERT INTO projection_null_check_late_add VALUES (3, 7);
OPTIMIZE TABLE projection_null_check_late_add FINAL;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_late_add
SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_late_add
SETTINGS force_optimize_projection = 1;
DROP TABLE projection_null_check_late_add;

-- The same, but a mutation (materialization of an index over the column) writes the late-added column
-- into the old part without a merge: the mutation rebuilds the projection instead of keeping the old states.
DROP TABLE IF EXISTS projection_null_check_late_add_mutation;
CREATE TABLE projection_null_check_late_add_mutation (id UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO projection_null_check_late_add_mutation VALUES (1), (2);
ALTER TABLE projection_null_check_late_add_mutation ADD COLUMN x Nullable(UInt8);
ALTER TABLE projection_null_check_late_add_mutation ADD PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)));
ALTER TABLE projection_null_check_late_add_mutation MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE projection_null_check_late_add_mutation MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 2;
ALTER TABLE projection_null_check_late_add_mutation ADD INDEX idx x TYPE minmax GRANULARITY 1;
ALTER TABLE projection_null_check_late_add_mutation MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_late_add_mutation
SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_late_add_mutation
SETTINGS force_optimize_projection = 1;
DROP TABLE projection_null_check_late_add_mutation;

-- The same, but `MATERIALIZE COLUMN` writes the late-added column: the mutation rebuilds the projection.
DROP TABLE IF EXISTS projection_null_check_late_add_materialize;
CREATE TABLE projection_null_check_late_add_materialize (id UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO projection_null_check_late_add_materialize VALUES (1), (2);
ALTER TABLE projection_null_check_late_add_materialize ADD COLUMN x Nullable(UInt8);
ALTER TABLE projection_null_check_late_add_materialize ADD PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)));
ALTER TABLE projection_null_check_late_add_materialize MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE projection_null_check_late_add_materialize MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 2;
ALTER TABLE projection_null_check_late_add_materialize MATERIALIZE COLUMN x SETTINGS mutations_sync = 2;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_late_add_materialize
SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_late_add_materialize
SETTINGS force_optimize_projection = 1;
DROP TABLE projection_null_check_late_add_materialize;

-- An unrelated update of a `Compact` part after a killed type change rewrites the column with its current type:
-- the mutation rebuilds the projection instead of keeping the states computed from the nullable values.
DROP TABLE IF EXISTS projection_null_check_compact_update;
CREATE TABLE projection_null_check_compact_update
(
    id UInt64,
    x Nullable(UInt8),
    y UInt8,
    PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(x)))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO projection_null_check_compact_update VALUES (1, NULL, 1), (2, 1, 2);
SYSTEM STOP MERGES projection_null_check_compact_update;
ALTER TABLE projection_null_check_compact_update MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 'projection_null_check_compact_update' SYNC FORMAT Null;
SYSTEM START MERGES projection_null_check_compact_update;
ALTER TABLE projection_null_check_compact_update UPDATE y = y + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_compact_update
SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), countIf(isNotNull(x)) FROM projection_null_check_compact_update
SETTINGS force_optimize_projection = 1;
DROP TABLE projection_null_check_compact_update;
