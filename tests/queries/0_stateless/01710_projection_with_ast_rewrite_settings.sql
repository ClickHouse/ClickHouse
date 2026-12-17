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
DROP TABLE cast_keep_nullable_alter;

DROP TABLE IF EXISTS cast_keep_nullable_insert;
CREATE TABLE cast_keep_nullable_insert (x Nullable(Int32), PROJECTION p (SELECT sum(CAST(x AS Int64)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO cast_keep_nullable_insert SETTINGS cast_keep_nullable = 1 VALUES (1), (2);
SELECT sum(CAST(x AS Int64)) FROM cast_keep_nullable_insert SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, cast_keep_nullable = 0;
SELECT sum(CAST(x AS Int64)) FROM cast_keep_nullable_insert SETTINGS optimize_use_projections = 1, force_optimize_projection = 0, cast_keep_nullable = 1;
DROP TABLE cast_keep_nullable_insert;
