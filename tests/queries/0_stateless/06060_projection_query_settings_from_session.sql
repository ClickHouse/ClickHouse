-- The settings of the session that creates a projection or alters the table do not change the expressions of the projection:
-- `transform_null_in`, `aggregate_functions_null_for_empty` and `legacy_column_name_of_tuple_literal` are fixed for its query.
-- Otherwise the columns of the projection parts get other names than the ones that the table expects after it is loaded again.

DROP TABLE IF EXISTS t_proj_null_in;
CREATE TABLE t_proj_null_in (x UInt32, n Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

SET transform_null_in = 1;
ALTER TABLE t_proj_null_in ADD PROJECTION p (SELECT sum(x) GROUP BY n IN (1, NULL));
INSERT INTO t_proj_null_in VALUES (1, 1), (10, NULL), (100, 2);
SET transform_null_in = 0;

SELECT 'transform_null_in';
SELECT DISTINCT column, type FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_proj_null_in' AND active ORDER BY column;
SELECT * EXCEPT (`sum(x)`), finalizeAggregation(`sum(x)`) FROM mergeTreeProjection(currentDatabase(), 't_proj_null_in', 'p') ORDER BY ALL;

DETACH TABLE t_proj_null_in;
ATTACH TABLE t_proj_null_in;

SELECT 'transform_null_in, the table is loaded again';
SELECT * EXCEPT (`sum(x)`), finalizeAggregation(`sum(x)`) FROM mergeTreeProjection(currentDatabase(), 't_proj_null_in', 'p') ORDER BY ALL;

DROP TABLE t_proj_null_in;

DROP TABLE IF EXISTS t_proj_null_for_empty;
CREATE TABLE t_proj_null_for_empty (x UInt32, k UInt8) ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

SET aggregate_functions_null_for_empty = 1;
ALTER TABLE t_proj_null_for_empty ADD PROJECTION p (SELECT k, sum(x) GROUP BY k);
INSERT INTO t_proj_null_for_empty VALUES (1, 1), (10, 1), (100, 2);
SET aggregate_functions_null_for_empty = 0;

SELECT 'aggregate_functions_null_for_empty';
SELECT DISTINCT column, type FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_proj_null_for_empty' AND active ORDER BY column;
SELECT k, finalizeAggregation(`sum(x)`) FROM mergeTreeProjection(currentDatabase(), 't_proj_null_for_empty', 'p') ORDER BY ALL;

DETACH TABLE t_proj_null_for_empty;
ATTACH TABLE t_proj_null_for_empty;

SELECT 'aggregate_functions_null_for_empty, the table is loaded again';
SELECT k, finalizeAggregation(`sum(x)`) FROM mergeTreeProjection(currentDatabase(), 't_proj_null_for_empty', 'p') ORDER BY ALL;

-- An `ALTER` of something else builds the description of the projection again.
SET aggregate_functions_null_for_empty = 1;
ALTER TABLE t_proj_null_for_empty ADD COLUMN y UInt8;
INSERT INTO t_proj_null_for_empty VALUES (1000, 3, 0);
SET aggregate_functions_null_for_empty = 0;

SELECT 'aggregate_functions_null_for_empty, another ALTER';
SELECT DISTINCT column, type FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_proj_null_for_empty' AND active ORDER BY column;
SELECT k, finalizeAggregation(`sum(x)`) FROM mergeTreeProjection(currentDatabase(), 't_proj_null_for_empty', 'p') ORDER BY ALL;

DROP TABLE t_proj_null_for_empty;

DROP TABLE IF EXISTS t_proj_tuple_literal;
CREATE TABLE t_proj_tuple_literal (x UInt32, t Tuple(UInt8, UInt8)) ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

SET legacy_column_name_of_tuple_literal = 1;
ALTER TABLE t_proj_tuple_literal ADD PROJECTION p (SELECT sum(x) GROUP BY t = (1, 2));
INSERT INTO t_proj_tuple_literal VALUES (1, (1, 2)), (10, (3, 4));
SET legacy_column_name_of_tuple_literal = 0;

SELECT 'legacy_column_name_of_tuple_literal';
SELECT DISTINCT column, type FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 't_proj_tuple_literal' AND active ORDER BY column;

DETACH TABLE t_proj_tuple_literal;
ATTACH TABLE t_proj_tuple_literal;

SELECT 'legacy_column_name_of_tuple_literal, the table is loaded again';
SELECT * EXCEPT (`sum(x)`), finalizeAggregation(`sum(x)`) FROM mergeTreeProjection(currentDatabase(), 't_proj_tuple_literal', 'p') ORDER BY ALL;

DROP TABLE t_proj_tuple_literal;
