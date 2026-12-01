-- The schema-mismatch guard of views must see `array_join_use_nulls` as the query is executed with it,
-- that is, after the `SETTINGS` clauses of the view query are clamped by the constraints of the settings profile.
-- Here a `CONST` constraint keeps the setting disabled, so the views are read and filled without an error.

DROP VIEW IF EXISTS v_aj_constraint;
DROP VIEW IF EXISTS mv_aj_constraint;
DROP TABLE IF EXISTS src_aj_constraint;
DROP TABLE IF EXISTS dst_aj_constraint;
DROP SETTINGS PROFILE IF EXISTS aj_constraint_05979;

CREATE VIEW v_aj_constraint (x UInt8) SQL SECURITY INVOKER AS
SELECT x
FROM (SELECT CAST([1], 'Array(Nullable(UInt8))') AS arr)
LEFT ARRAY JOIN arr AS x
SETTINGS array_join_use_nulls = 1;

CREATE TABLE src_aj_constraint (id UInt32, arr Array(UInt32)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dst_aj_constraint (id UInt32, x UInt32) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv_aj_constraint TO dst_aj_constraint AS
SELECT id, x FROM src_aj_constraint LEFT ARRAY JOIN arr AS x SETTINGS array_join_use_nulls = 1;

CREATE SETTINGS PROFILE aj_constraint_05979 SETTINGS array_join_use_nulls = 0 CONST;
SET profile = 'aj_constraint_05979';

SELECT x, toTypeName(x) FROM v_aj_constraint;

INSERT INTO src_aj_constraint VALUES (1, [1, 2]), (2, []);
SELECT * FROM dst_aj_constraint ORDER BY ALL;

DROP VIEW v_aj_constraint;
DROP VIEW mv_aj_constraint;
DROP TABLE src_aj_constraint;
DROP TABLE dst_aj_constraint;
DROP SETTINGS PROFILE aj_constraint_05979;
