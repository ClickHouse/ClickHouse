-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/139482:
-- an atom of a multi-atom `OR` group of a constraint is not always false; only an atom of a single-atom group is.

SET convert_query_to_cnf = 1;
SET optimize_using_constraints = 1;

DROP TABLE IF EXISTS t_constraint_or_2;
DROP TABLE IF EXISTS t_constraint_or_3;
DROP TABLE IF EXISTS t_constraint_and_or;
DROP TABLE IF EXISTS t_constraint_or_and_unit;

SELECT 'two alternatives';
CREATE TABLE t_constraint_or_2 (tenant Int32, cid Int32, id UInt8, CONSTRAINT c ASSUME tenant != 7 OR cid = 42) ENGINE = Memory;
INSERT INTO t_constraint_or_2 VALUES (7, 42, 1), (8, 42, 2), (8, 99, 3);
SELECT id FROM t_constraint_or_2 WHERE tenant = 7 ORDER BY id;
SELECT id FROM t_constraint_or_2 WHERE cid != 42 ORDER BY id;
SELECT id FROM t_constraint_or_2 WHERE tenant = 7 AND cid = 42 ORDER BY id;
SELECT id FROM t_constraint_or_2 WHERE tenant != 7 OR cid = 42 ORDER BY id;

SELECT 'three alternatives';
CREATE TABLE t_constraint_or_3 (a Int32, b Int32, c Int32, id UInt8, CONSTRAINT c ASSUME a != 1 OR b != 2 OR c = 3) ENGINE = Memory;
INSERT INTO t_constraint_or_3 VALUES (1, 2, 3, 1), (1, 5, 0, 2), (0, 2, 0, 3), (0, 0, 0, 4);
SELECT id FROM t_constraint_or_3 WHERE a = 1 ORDER BY id;
SELECT id FROM t_constraint_or_3 WHERE b = 2 ORDER BY id;
SELECT id FROM t_constraint_or_3 WHERE c != 3 ORDER BY id;
SELECT id FROM t_constraint_or_3 WHERE a = 1 AND b = 2 ORDER BY id;

SELECT 'OR inside AND';
CREATE TABLE t_constraint_and_or (a Int32, b Int32, id UInt8, CONSTRAINT c ASSUME a != 0 AND (a != 1 OR b = 5)) ENGINE = Memory;
INSERT INTO t_constraint_and_or VALUES (1, 5, 1), (2, 0, 2), (2, 5, 3);
SELECT id FROM t_constraint_and_or WHERE a = 1 ORDER BY id;
SELECT id FROM t_constraint_and_or WHERE b != 5 ORDER BY id;
SELECT id FROM t_constraint_and_or WHERE a = 0 ORDER BY id;
-- The single-atom group `a != 0` still makes `a = 0` always false, while `a = 1` is kept.
SELECT count() FROM (EXPLAIN QUERY TREE SELECT id FROM t_constraint_and_or WHERE a = 0) WHERE explain ILIKE '%function_name: equals%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT id FROM t_constraint_and_or WHERE a = 1) WHERE explain ILIKE '%function_name: equals%';

SELECT 'same atom in a multi-atom and a single-atom group';
CREATE TABLE t_constraint_or_and_unit (a Int32, b Int32, id UInt8, CONSTRAINT c1 ASSUME a != 1 OR b = 5, CONSTRAINT c2 ASSUME a != 1) ENGINE = Memory;
INSERT INTO t_constraint_or_and_unit VALUES (2, 0, 1), (2, 5, 2);
SELECT id FROM t_constraint_or_and_unit WHERE b != 5 ORDER BY id;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT id FROM t_constraint_or_and_unit WHERE a = 1) WHERE explain ILIKE '%function_name: equals%';

DROP TABLE t_constraint_or_2;
DROP TABLE t_constraint_or_3;
DROP TABLE t_constraint_and_or;
DROP TABLE t_constraint_or_and_unit;
