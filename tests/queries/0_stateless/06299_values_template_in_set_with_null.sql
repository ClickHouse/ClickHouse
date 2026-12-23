-- A set of `IN` with `NULL` in a template of a constant expression of `VALUES`.
DROP TABLE IF EXISTS t_values_in_null;
CREATE TABLE t_values_in_null (x UInt8) ENGINE = Memory;
INSERT INTO t_values_in_null SETTINGS input_format_values_interpret_expressions = 0 VALUES (1 IN (1, NULL)), (2 IN (1, NULL)), (1 IN [NULL]);
SELECT x FROM t_values_in_null;
DROP TABLE t_values_in_null;
