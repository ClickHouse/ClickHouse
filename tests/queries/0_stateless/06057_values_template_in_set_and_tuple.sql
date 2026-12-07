-- The set of `IN` in an expression of `INSERT ... VALUES` is a constant,
-- whether the rows are calculated with a template of the expression or one by one.

DROP TABLE IF EXISTS t_values_in;
CREATE TABLE t_values_in (id UInt64, x UInt64) ENGINE = Memory;

SELECT 'default';
INSERT INTO t_values_in VALUES (1, 1 IN (1.0, 2.5)), (2, 2 IN (1.0, 2.5)), (3, 3 IN (1.0, 2.5)), (4, 2.5 IN (1.0, 2.5));
SELECT id, x FROM t_values_in ORDER BY id;
TRUNCATE TABLE t_values_in;

SELECT 'only with templates';
SET input_format_values_interpret_expressions = 0;
INSERT INTO t_values_in VALUES (1, 1 IN (1.0, 2.5)), (2, 2 IN (1.0, 2.5)), (3, 3 IN (1.0, 2.5)), (4, 2.5 IN (1.0, 2.5));
SELECT id, x FROM t_values_in ORDER BY id;
TRUNCATE TABLE t_values_in;
SET input_format_values_interpret_expressions = 1;

SELECT 'without templates';
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_values_in VALUES (1, 1 IN (1.0, 2.5)), (2, 2 IN (1.0, 2.5)), (3, 3 IN (1.0, 2.5)), (4, 2.5 IN (1.0, 2.5));
SELECT id, x FROM t_values_in ORDER BY id;
TRUNCATE TABLE t_values_in;
SET input_format_values_deduce_templates_of_expressions = 1;

SELECT 'different sets';
INSERT INTO t_values_in VALUES (1, 2 IN (1, 2)), (2, 2 IN (3, 4)), (3, 2 IN (2, 5)), (4, 2 IN (6, 7));
SELECT id, x FROM t_values_in ORDER BY id;
TRUNCATE TABLE t_values_in;

SELECT 'strings, tuples, NOT IN';
INSERT INTO t_values_in VALUES (1, 'a' IN ('a', 'b')), (2, 'c' IN ('a', 'b')), (3, (1, 'x') IN ((1, 'x'), (2, 'y'))), (4, (3, 'x') IN ((1, 'x'), (2, 'y'))), (5, 1 NOT IN (1, 2)), (6, 3 NOT IN (1, 2));
SELECT id, x FROM t_values_in ORDER BY id;

DROP TABLE t_values_in;

-- The elements of a tuple are inserted by position, also when the arguments of `tuple` have aliases.

DROP TABLE IF EXISTS t_values_tuple;
CREATE TABLE t_values_tuple (id UInt64, x Tuple(p UInt8, q UInt8)) ENGINE = Memory;
SET enable_named_columns_in_function_tuple = 1;

SELECT 'tuple';
INSERT INTO t_values_tuple VALUES (1, tuple(toUInt8(1) AS q, toUInt8(2) AS p)), (2, tuple(toUInt8(3) AS q, toUInt8(4) AS p));
SELECT id, x FROM t_values_tuple ORDER BY id;
TRUNCATE TABLE t_values_tuple;

SELECT 'tuple without templates';
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO t_values_tuple VALUES (1, tuple(toUInt8(1) AS q, toUInt8(2) AS p)), (2, tuple(toUInt8(3) AS q, toUInt8(4) AS p));
SELECT id, x FROM t_values_tuple ORDER BY id;

DROP TABLE t_values_tuple;
