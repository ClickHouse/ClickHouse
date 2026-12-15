-- With `input_format_null_as_default`, the interpreted `VALUES` path replaces nested `NULL` values by defaults
-- also when the value contains `Dynamic` or `Variant` and is evaluated as a column.

SET input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1;
DROP TABLE IF EXISTS t;
CREATE TABLE t (x Tuple(UInt8, Dynamic)) ENGINE = Memory;
INSERT INTO t VALUES (tuple(CAST(NULL, 'Nullable(UInt8)'), CAST(2, 'Dynamic')));
SELECT * FROM t;
DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (x Tuple(a UInt8, b String)) ENGINE = Memory;
INSERT INTO t2 VALUES (CAST(tuple(CAST(NULL, 'Nullable(UInt8)'), 'x'), 'Dynamic'));
INSERT INTO t2 VALUES (CAST(tuple(CAST(NULL, 'Nullable(UInt8)'), 'y'), 'Variant(Tuple(Nullable(UInt8), String), UInt64)'));
INSERT INTO t2 VALUES (CAST(tuple('b', 'a')('z', CAST(NULL, 'Nullable(UInt8)')), 'Dynamic'));
SELECT * FROM t2 ORDER BY ALL;
DROP TABLE IF EXISTS t3;
CREATE TABLE t3 (x Tuple(Array(UInt8), Map(String, UInt8), Dynamic)) ENGINE = Memory;
INSERT INTO t3 VALUES (tuple([1, NULL], map('k', NULL), CAST(1, 'Dynamic')));
SELECT * FROM t3;
DROP TABLE IF EXISTS t4;
CREATE TABLE t4 (x Tuple(UInt8, Dynamic)) ENGINE = Memory;
INSERT INTO t4 SETTINGS input_format_null_as_default = 0 VALUES (tuple(CAST(NULL, 'Nullable(UInt8)'), CAST(2, 'Dynamic'))); -- { error CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT count() FROM t4;

DROP TABLE t;
DROP TABLE t2;
DROP TABLE t3;
DROP TABLE t4;
