-- An expression template of `VALUES` under `enable_named_columns_in_function_tuple`: the functions of the expression
-- see the setting as it is, and the elements of a tuple are inserted by position, whatever the aliases of the arguments are.

SET enable_named_columns_in_function_tuple = 1;

DROP TABLE IF EXISTS t_values_setting;
CREATE TABLE t_values_setting (id UInt64, x Bool) ENGINE = Memory;

SELECT 'getSetting';
INSERT INTO t_values_setting VALUES (1, getSetting('enable_named_columns_in_function_tuple')), (2, getSetting('enable_named_columns_in_function_tuple'));
SELECT id, x FROM t_values_setting ORDER BY id;
TRUNCATE TABLE t_values_setting;

SELECT 'getSettingOrDefault';
INSERT INTO t_values_setting VALUES (1, getSettingOrDefault('enable_named_columns_in_function_tuple', false)), (2, getSettingOrDefault('enable_named_columns_in_function_tuple', false));
SELECT id, x FROM t_values_setting ORDER BY id;
TRUNCATE TABLE t_values_setting;

SELECT 'getSetting without templates';
INSERT INTO t_values_setting SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (1, getSetting('enable_named_columns_in_function_tuple')), (2, getSetting('enable_named_columns_in_function_tuple'));
SELECT id, x FROM t_values_setting ORDER BY id;
TRUNCATE TABLE t_values_setting;

SELECT 'element of a tuple by the alias';
INSERT INTO t_values_setting VALUES (1, (tuple(toUInt8(1) AS q, toUInt8(0) AS p)).q), (2, (tuple(toUInt8(0) AS q, toUInt8(1) AS p)).q);
SELECT id, x FROM t_values_setting ORDER BY id;

DROP TABLE t_values_setting;

DROP TABLE IF EXISTS t_values_tuple;
CREATE TABLE t_values_tuple (id UInt64, x Tuple(p UInt8, q UInt8)) ENGINE = Memory;

SELECT 'tuple syntax';
INSERT INTO t_values_tuple VALUES (1, (toUInt8(1) AS q, toUInt8(2) AS p)), (2, (toUInt8(3) AS q, toUInt8(4) AS p));
SELECT id, x FROM t_values_tuple ORDER BY id;
TRUNCATE TABLE t_values_tuple;

SELECT 'alias used again';
INSERT INTO t_values_tuple VALUES (1, tuple(toUInt8(1) AS q, q + toUInt8(1) AS p)), (2, tuple(toUInt8(3) AS q, q + toUInt8(1) AS p));
SELECT id, x FROM t_values_tuple ORDER BY id;
TRUNCATE TABLE t_values_tuple;

SELECT 'lambda and IN';
INSERT INTO t_values_tuple VALUES (1, tuple(arraySum(arrayMap((a, b) -> a + b, [1], [2])) AS q, toUInt8(1 IN tuple(1, 2)) AS p)), (2, tuple(arraySum(arrayMap((a, b) -> a + b, [3], [4])) AS q, toUInt8(5 IN tuple(1, 2)) AS p));
SELECT id, x FROM t_values_tuple ORDER BY id;
TRUNCATE TABLE t_values_tuple;

SELECT 'only with templates';
INSERT INTO t_values_tuple SETTINGS input_format_values_interpret_expressions = 0 VALUES (1, tuple(toUInt8(1 IN tuple(1, 2)) AS q, toUInt8(2) AS p)), (2, tuple(toUInt8(5 IN tuple(1, 2)) AS q, toUInt8(4) AS p));
SELECT id, x FROM t_values_tuple ORDER BY id;

DROP TABLE t_values_tuple;

DROP TABLE IF EXISTS t_values_tuple_array;
CREATE TABLE t_values_tuple_array (id UInt64, x Array(Tuple(p UInt8, q UInt8))) ENGINE = Memory;

SELECT 'array';
INSERT INTO t_values_tuple_array VALUES (1, [tuple(toUInt8(1) AS q, toUInt8(2) AS p)]), (2, [tuple(toUInt8(3) AS q, toUInt8(4) AS p)]);
SELECT id, x FROM t_values_tuple_array ORDER BY id;
TRUNCATE TABLE t_values_tuple_array;

SELECT 'body of a lambda';
INSERT INTO t_values_tuple_array VALUES (1, arrayMap(x -> tuple(toUInt8(x) AS q, toUInt8(x + 1) AS p), [1])), (2, arrayMap(x -> tuple(toUInt8(x) AS q, toUInt8(x + 1) AS p), [3]));
SELECT id, x FROM t_values_tuple_array ORDER BY id;
TRUNCATE TABLE t_values_tuple_array;

SELECT 'body of a lambda without templates';
INSERT INTO t_values_tuple_array SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (1, arrayMap(x -> tuple(toUInt8(x) AS q, toUInt8(x + 1) AS p), [1])), (2, arrayMap(x -> tuple(toUInt8(x) AS q, toUInt8(x + 1) AS p), [3]));
SELECT id, x FROM t_values_tuple_array ORDER BY id;

DROP TABLE t_values_tuple_array;

DROP TABLE IF EXISTS t_values_tuple_nested;
CREATE TABLE t_values_tuple_nested (id UInt64, x Tuple(a Tuple(p Nullable(UInt8), q Nullable(UInt8)), b UInt8)) ENGINE = Memory;

SELECT 'nested tuples';
INSERT INTO t_values_tuple_nested VALUES (1, tuple(tuple(toUInt8(1) AS q, toUInt8(2) AS p) AS b, toUInt8(3) AS a)), (2, tuple(tuple(toUInt8(4) AS q, toUInt8(5) AS p) AS b, toUInt8(6) AS a));
SELECT id, x FROM t_values_tuple_nested ORDER BY id;
TRUNCATE TABLE t_values_tuple_nested;

SELECT 'NULL';
INSERT INTO t_values_tuple_nested VALUES (1, tuple(tuple(NULL AS q, toUInt8(2) AS p) AS b, toUInt8(3) AS a)), (2, tuple(tuple(NULL AS q, toUInt8(5) AS p) AS b, toUInt8(6) AS a));
SELECT id, x FROM t_values_tuple_nested ORDER BY id;

DROP TABLE t_values_tuple_nested;
