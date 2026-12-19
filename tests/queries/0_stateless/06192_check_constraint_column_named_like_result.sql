-- A table column named like the result of a CHECK constraint (`greater(x, 0)` for `x > 0`) is read as the column
-- by the other constraints, and does not collide with that result.

DROP TABLE IF EXISTS t_constraint_result_shadow;
CREATE TABLE t_constraint_result_shadow
(
    x Int32,
    `greater(x, 0)` UInt8,
    CONSTRAINT c1 CHECK x > 0,
    CONSTRAINT c2 CHECK `greater(x, 0)` = 1
) ENGINE = Memory;
INSERT INTO t_constraint_result_shadow VALUES (1, 0); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO t_constraint_result_shadow VALUES (1, 1);
SELECT * FROM t_constraint_result_shadow;
DROP TABLE t_constraint_result_shadow;

DROP TABLE IF EXISTS t_constraint_result_valid;
CREATE TABLE t_constraint_result_valid
(
    x Int32,
    `greater(x, 0)` UInt8,
    CONSTRAINT c1 CHECK x > 0,
    CONSTRAINT c2 CHECK `greater(x, 0)` = 0
) ENGINE = Memory;
INSERT INTO t_constraint_result_valid VALUES (1, 0);
SELECT * FROM t_constraint_result_valid;
DROP TABLE t_constraint_result_valid;

DROP TABLE IF EXISTS t_constraint_result_other_type;
CREATE TABLE t_constraint_result_other_type
(
    x Int32,
    `greater(x, 0)` String,
    CONSTRAINT c1 CHECK x > 0
) ENGINE = Memory;
INSERT INTO t_constraint_result_other_type VALUES (1, 'ok');
INSERT INTO t_constraint_result_other_type VALUES (0, 'ok'); -- { serverError VIOLATED_CONSTRAINT }
SELECT * FROM t_constraint_result_other_type;
DROP TABLE t_constraint_result_other_type;
