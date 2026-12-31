DROP TABLE IF EXISTS aggregate_functions_null_for_empty;

CREATE TABLE aggregate_functions_null_for_empty (`x` UInt32, `y` UInt64, PROJECTION p (SELECT sum(y))) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO aggregate_functions_null_for_empty SELECT number, number * 2 FROM numbers(8192 * 10) SETTINGS aggregate_functions_null_for_empty = true;

SELECT count() FROM aggregate_functions_null_for_empty;

DROP TABLE aggregate_functions_null_for_empty;

DROP TABLE IF EXISTS transform_null_in;

CREATE TABLE transform_null_in (`x` UInt32, `y` UInt64, PROJECTION p (SELECT sum(y in (1,2,3)))) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO transform_null_in SELECT number, number * 2 FROM numbers(8192 * 10) SETTINGS transform_null_in = true;

SELECT count() FROM transform_null_in;

DROP TABLE transform_null_in;

DROP TABLE IF EXISTS legacy_column_name_of_tuple_literal;

CREATE TABLE legacy_column_name_of_tuple_literal (`x` UInt32, `y` UInt64, PROJECTION p (SELECT sum(y in (1,2,3)))) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO legacy_column_name_of_tuple_literal SELECT number, number * 2 FROM numbers(8192 * 10) SETTINGS legacy_column_name_of_tuple_literal = true;

SELECT count() FROM legacy_column_name_of_tuple_literal;

DROP TABLE legacy_column_name_of_tuple_literal;

-- `cast_keep_nullable` changes the type of `CAST` of a `Nullable` or `Dynamic` value: a projection uses the server's value
DROP TABLE IF EXISTS cast_keep_nullable_alter;
CREATE TABLE cast_keep_nullable_alter (a JSON) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO cast_keep_nullable_alter VALUES ('{"y":11}'), ('{"y":22}');
SET cast_keep_nullable = 1;
ALTER TABLE cast_keep_nullable_alter ADD PROJECTION p (SELECT sum(toUInt64(a.y)));
SET cast_keep_nullable = 0;
ALTER TABLE cast_keep_nullable_alter MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT type FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 'cast_keep_nullable_alter' AND active;
SELECT sum(toUInt64(a.y)) FROM cast_keep_nullable_alter SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 0;
SELECT sum(toUInt64(a.y)) FROM cast_keep_nullable_alter SETTINGS optimize_use_projections = 1, force_optimize_projection = 0, cast_keep_nullable = 1;
SELECT sum(toUInt64(a.y)) FROM cast_keep_nullable_alter SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 1; -- { serverError PROJECTION_NOT_USED }
DROP TABLE cast_keep_nullable_alter;

DROP TABLE IF EXISTS cast_keep_nullable_insert;
CREATE TABLE cast_keep_nullable_insert (x Nullable(Int32), PROJECTION p (SELECT sum(CAST(x AS Int64)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO cast_keep_nullable_insert SETTINGS cast_keep_nullable = 1 VALUES (1), (2);
SELECT sum(CAST(x AS Int64)) FROM cast_keep_nullable_insert SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 0;
SELECT sum(CAST(x AS Int64)) FROM cast_keep_nullable_insert SETTINGS optimize_use_projections = 1, force_optimize_projection = 0, cast_keep_nullable = 1;
SELECT sum(CAST(x AS Int64)) FROM cast_keep_nullable_insert SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 1; -- { serverError PROJECTION_NOT_USED }
INSERT INTO cast_keep_nullable_insert SETTINGS cast_keep_nullable = 1, async_insert = 0 VALUES (NULL); -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
DROP TABLE cast_keep_nullable_insert;

DROP TABLE IF EXISTS cast_keep_nullable_normal;
CREATE TABLE cast_keep_nullable_normal (x Nullable(Int32)) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO cast_keep_nullable_normal VALUES (1), (2);
ALTER TABLE cast_keep_nullable_normal ADD PROJECTION p (SELECT x ORDER BY CAST(x AS Int64)) SETTINGS cast_keep_nullable = 1;
ALTER TABLE cast_keep_nullable_normal MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
INSERT INTO cast_keep_nullable_normal VALUES (3);
SELECT count() FROM cast_keep_nullable_normal WHERE CAST(x AS Int64) = 1 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, force_optimize_projection_name = 'p', cast_keep_nullable = 0;
DROP TABLE cast_keep_nullable_normal;

DROP TABLE IF EXISTS cast_keep_nullable_where;
CREATE TABLE cast_keep_nullable_where (d Dynamic, PROJECTION p (SELECT count() WHERE toUInt64(d) = 0)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO cast_keep_nullable_where SETTINGS cast_keep_nullable = 1 VALUES (NULL), (0), (1);
SELECT count() FROM cast_keep_nullable_where WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 1, cast_keep_nullable = 0;
SELECT count() FROM cast_keep_nullable_where WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 0, cast_keep_nullable = 1;
SELECT count() FROM cast_keep_nullable_where WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 1, cast_keep_nullable = 1; -- { serverError PROJECTION_NOT_USED }
-- a filter of an enclosing query with another `cast_keep_nullable` than the subquery that reads the table
-- `parallel_replicas_plan_based = 0` here and below: a plan-based replica builds the enclosing filter with the settings of the subquery and fails
SELECT count() FROM (SELECT * FROM cast_keep_nullable_where SETTINGS cast_keep_nullable = 0) WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 0, cast_keep_nullable = 1, parallel_replicas_plan_based = 0;
SELECT count() FROM (SELECT * FROM cast_keep_nullable_where SETTINGS cast_keep_nullable = 0) WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 1, cast_keep_nullable = 1, parallel_replicas_plan_based = 0; -- { serverError PROJECTION_NOT_USED }
SELECT count() FROM (SELECT * FROM cast_keep_nullable_where WHERE toUInt64(d) = 0 SETTINGS cast_keep_nullable = 0) WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, force_optimize_projection = 0, cast_keep_nullable = 1, parallel_replicas_plan_based = 0;
DROP TABLE cast_keep_nullable_where;

DROP TABLE IF EXISTS cast_keep_nullable_where_normal;
CREATE TABLE cast_keep_nullable_where_normal (k UInt64, d Dynamic, PROJECTION p (SELECT k, d WHERE isNull(toUInt64(d)) ORDER BY k)) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO cast_keep_nullable_where_normal SETTINGS cast_keep_nullable = 1 VALUES (1, NULL), (2, 0), (3, 1);
SELECT count() FROM cast_keep_nullable_where_normal WHERE isNull(toUInt64(d)) SETTINGS optimize_use_projections = 1, force_optimize_projection = 0, cast_keep_nullable = 1;
SELECT count() FROM cast_keep_nullable_where_normal WHERE isNull(toUInt64(d)) SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 1; -- { serverError PROJECTION_NOT_USED }
SELECT count() FROM (SELECT * FROM cast_keep_nullable_where_normal SETTINGS cast_keep_nullable = 0) WHERE isNull(toUInt64(d)) SETTINGS optimize_use_projections = 1, force_optimize_projection = 0, cast_keep_nullable = 1, parallel_replicas_plan_based = 0;
DROP TABLE cast_keep_nullable_where_normal;

DROP TABLE IF EXISTS cast_keep_nullable_where_normal_used;
CREATE TABLE cast_keep_nullable_where_normal_used (k UInt64, d Dynamic, PROJECTION p (SELECT k, d WHERE toUInt64(d) = 0 ORDER BY k)) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO cast_keep_nullable_where_normal_used VALUES (1, NULL), (2, 0), (3, 1);
SELECT count() FROM cast_keep_nullable_where_normal_used WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 0;
SELECT count() FROM (SELECT * FROM cast_keep_nullable_where_normal_used SETTINGS cast_keep_nullable = 0) WHERE toUInt64(d) = 0 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 0;
DROP TABLE cast_keep_nullable_where_normal_used;

DROP TABLE IF EXISTS cast_keep_nullable_where_time;
CREATE TABLE cast_keep_nullable_where_time (x String, PROJECTION p (SELECT x WHERE toString(CAST(x, 'Time')) = '00:00:01' ORDER BY x), PROJECTION a (SELECT count() WHERE toString(CAST(x, 'Time')) = '00:00:01')) ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 0;
INSERT INTO cast_keep_nullable_where_time VALUES ('00:00:01'), ('01:00:01');
-- the subquery that reads the table forbids a type of the enclosing filter
SELECT count() FROM (SELECT * FROM cast_keep_nullable_where_time SETTINGS enable_time_time64_type = 0) WHERE toString(CAST(x, 'Time')) = '00:00:01' SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 0, enable_time_time64_type = 1, parallel_replicas_plan_based = 0;
SELECT x FROM (SELECT * FROM cast_keep_nullable_where_time SETTINGS enable_time_time64_type = 0) WHERE toString(CAST(x, 'Time')) = '00:00:01' SETTINGS optimize_use_projections = 1, enable_time_time64_type = 1, parallel_replicas_plan_based = 0;
DROP TABLE cast_keep_nullable_where_time;
