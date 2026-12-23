-- The analysis of a standalone expression (an expression template of `VALUES`, a `CHECK` constraint) turns `rewrite_in_to_join` off
-- only for an expression that the setting can rewrite, so that the functions of other expressions see the setting as it is.

SET rewrite_in_to_join = 1;

DROP TABLE IF EXISTS t_values_rewrite_in;
CREATE TABLE t_values_rewrite_in (id UInt64, x String) ENGINE = Memory;

SELECT 'template';
INSERT INTO t_values_rewrite_in VALUES (1, toString(getSetting('rewrite_in_to_join'))), (2, toString(getSetting('rewrite_in_to_join')));
SELECT * FROM t_values_rewrite_in ORDER BY id;
TRUNCATE TABLE t_values_rewrite_in;

SELECT 'only templates';
INSERT INTO t_values_rewrite_in SETTINGS input_format_values_interpret_expressions = 0 VALUES (1, toString(getSetting('rewrite_in_to_join'))), (2, toString(getSetting('rewrite_in_to_join')));
SELECT * FROM t_values_rewrite_in ORDER BY id;
TRUNCATE TABLE t_values_rewrite_in;

SELECT 'without templates';
INSERT INTO t_values_rewrite_in SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (1, toString(getSetting('rewrite_in_to_join'))), (2, toString(getSetting('rewrite_in_to_join')));
SELECT * FROM t_values_rewrite_in ORDER BY id;
TRUNCATE TABLE t_values_rewrite_in;

SELECT 'template with IN over constants';
INSERT INTO t_values_rewrite_in VALUES (1, toString((1 IN (1, 2), getSetting('rewrite_in_to_join')))), (2, toString((3 IN (1, 2), getSetting('rewrite_in_to_join'))));
SELECT * FROM t_values_rewrite_in ORDER BY id;

DROP TABLE t_values_rewrite_in;

DROP TABLE IF EXISTS t_rewrite_in_set;
CREATE TABLE t_rewrite_in_set (k UInt64) ENGINE = Memory;
INSERT INTO t_rewrite_in_set VALUES (1), (2);

DROP TABLE IF EXISTS t_constraint_rewrite_in;

SELECT 'constraint without IN';
CREATE TABLE t_constraint_rewrite_in (x UInt64, CONSTRAINT c CHECK getSetting('rewrite_in_to_join') OR x < 10) ENGINE = Memory;
INSERT INTO t_constraint_rewrite_in VALUES (100);
SELECT * FROM t_constraint_rewrite_in ORDER BY x;
DROP TABLE t_constraint_rewrite_in;

-- The constraint is checked on a block alone, so its `IN` stays an `IN` with a set.
SELECT 'constraint with IN (subquery)';
CREATE TABLE t_constraint_rewrite_in (x UInt64, CONSTRAINT c CHECK x IN (SELECT k FROM t_rewrite_in_set)) ENGINE = Memory;
INSERT INTO t_constraint_rewrite_in VALUES (1), (2);
INSERT INTO t_constraint_rewrite_in VALUES (3); -- { serverError VIOLATED_CONSTRAINT }
SELECT * FROM t_constraint_rewrite_in ORDER BY x;
DROP TABLE t_constraint_rewrite_in;

DROP TABLE t_rewrite_in_set;
