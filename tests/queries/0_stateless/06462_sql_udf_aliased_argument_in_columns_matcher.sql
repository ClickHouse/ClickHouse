-- Tags: no-parallel
-- ^ creates user defined functions, which are global.

-- An aliased argument of a SQL function put into `COLUMNS(...)` does not keep its alias, so a stored view loads back.

DROP VIEW IF EXISTS v_udf_columns_alias;
DROP VIEW IF EXISTS v_udf_columns_alias_nested;
DROP TABLE IF EXISTS t_udf_columns_alias;
DROP FUNCTION IF EXISTS udf_columns_alias_wrap;
DROP FUNCTION IF EXISTS udf_columns_alias;

CREATE TABLE t_udf_columns_alias (q UInt8) ENGINE = Memory;
INSERT INTO t_udf_columns_alias VALUES (2);

CREATE FUNCTION udf_columns_alias AS p -> tuple(COLUMNS(p));
CREATE FUNCTION udf_columns_alias_wrap AS x -> udf_columns_alias(x);

CREATE VIEW v_udf_columns_alias AS SELECT udf_columns_alias(q AS z) AS c FROM t_udf_columns_alias;
CREATE VIEW v_udf_columns_alias_nested AS SELECT udf_columns_alias_wrap(q AS z) AS c FROM t_udf_columns_alias;

DETACH TABLE v_udf_columns_alias;
DETACH TABLE v_udf_columns_alias_nested;
ATTACH TABLE v_udf_columns_alias;
ATTACH TABLE v_udf_columns_alias_nested;

SELECT * FROM v_udf_columns_alias;
SELECT * FROM v_udf_columns_alias_nested;

DROP VIEW v_udf_columns_alias;
DROP VIEW v_udf_columns_alias_nested;
DROP TABLE t_udf_columns_alias;
DROP FUNCTION udf_columns_alias_wrap;
DROP FUNCTION udf_columns_alias;
