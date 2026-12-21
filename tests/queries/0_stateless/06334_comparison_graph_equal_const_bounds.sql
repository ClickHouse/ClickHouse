-- The comparison graph built from the constraints of a table keeps, for every expression, the strongest
-- constant lower and upper bound. A constant is a node of that graph by its value *and* its data type, so
-- bounds of the same value written with different types (`toInt16(10)`, `toInt64(10)`, ...) are several
-- different nodes of the same value and the graph has to choose between them: of two bounds of equal value
-- the strict one (`a > 10`) is the stronger and must replace the non-strict one (`a >= 10`), whichever of
-- the two the graph reaches first.
-- `ASSUME` constraints are not verified, the optimizer simply trusts them, so a row that contradicts them
-- is returned by a filter exactly when the optimizer did not use the constraint: every result below is 0 or
-- holds the row `(10, 10)` only because the strict bound of equal value won the tie.
-- Constraints and their use by the optimizer: docs/reference/statements/create/table.mdx
-- (sections "Constraints" and "ASSUME").
-- The two tables differ only in which of the four equal-valued bounds of a column are the strict ones, so
-- in one of them the graph meets a non-strict bound first and has to replace it; they are mirror images and
-- one of them always exercises the replacement, whichever order the graph visits the constants in.

DROP TABLE IF EXISTS t_const_bounds_strict_last;
DROP TABLE IF EXISTS t_const_bounds_strict_first;

-- Strict bounds declared last: `a > 10` and `c < 10` are the strongest bounds of this table.
CREATE TABLE t_const_bounds_strict_last
(
    a Int64,
    c Int64,
    CONSTRAINT a_ge_int16 ASSUME a >= toInt16(10),
    CONSTRAINT a_ge_int32 ASSUME a >= toInt32(10),
    CONSTRAINT a_gt_int64 ASSUME a > toInt64(10),
    CONSTRAINT a_gt_float64 ASSUME a > toFloat64(10),
    CONSTRAINT c_le_int16 ASSUME c <= toInt16(10),
    CONSTRAINT c_le_int32 ASSUME c <= toInt32(10),
    CONSTRAINT c_lt_int64 ASSUME c < toInt64(10),
    CONSTRAINT c_lt_float64 ASSUME c < toFloat64(10)
)
ENGINE = MergeTree ORDER BY tuple();

-- The first row contradicts the strict bounds on purpose.
INSERT INTO t_const_bounds_strict_last VALUES (10, 10), (20, 5);

-- The same bounds with the strictness of the four types swapped.
CREATE TABLE t_const_bounds_strict_first
(
    a Int64,
    c Int64,
    CONSTRAINT a_gt_int16 ASSUME a > toInt16(10),
    CONSTRAINT a_gt_int32 ASSUME a > toInt32(10),
    CONSTRAINT a_ge_int64 ASSUME a >= toInt64(10),
    CONSTRAINT a_ge_float64 ASSUME a >= toFloat64(10),
    CONSTRAINT c_lt_int16 ASSUME c < toInt16(10),
    CONSTRAINT c_lt_int32 ASSUME c < toInt32(10),
    CONSTRAINT c_le_int64 ASSUME c <= toInt64(10),
    CONSTRAINT c_le_float64 ASSUME c <= toFloat64(10)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_const_bounds_strict_first VALUES (10, 10), (20, 5);

-- `10` in the query is a `UInt8` constant and therefore not a node of the graph, so such an atom is answered
-- from the constant bounds of the column.

-- The lower bound is `> 10`, so `a <= 10` holds for no row and the row `(10, 10)` is not counted: 0.
SELECT count() FROM t_const_bounds_strict_last WHERE a <= 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT count() FROM t_const_bounds_strict_first WHERE a <= 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

-- The upper bound is `< 10`, so `c >= 10` holds for no row: 0.
SELECT count() FROM t_const_bounds_strict_last WHERE c >= 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT count() FROM t_const_bounds_strict_first WHERE c >= 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

-- `a > 10` is what the lower bound states, so it holds for every row of the table, the contradicting one
-- included: both rows.
SELECT a, c FROM t_const_bounds_strict_last WHERE a > 10 ORDER BY a
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT a, c FROM t_const_bounds_strict_first WHERE a > 10 ORDER BY a
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

-- The same for the upper bound of `c`.
SELECT a, c FROM t_const_bounds_strict_last WHERE c < 10 ORDER BY a
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT a, c FROM t_const_bounds_strict_first WHERE c < 10 ORDER BY a
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

-- Both atoms are what the bounds state: 2.
SELECT count() FROM t_const_bounds_strict_last WHERE a > 10 AND c < 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT count() FROM t_const_bounds_strict_first WHERE a > 10 AND c < 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

-- Both atoms contradict the bounds: 0.
SELECT count() FROM t_const_bounds_strict_last WHERE a <= 10 OR c >= 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;
SELECT count() FROM t_const_bounds_strict_first WHERE a <= 10 OR c >= 10
SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1;

DROP TABLE t_const_bounds_strict_last;
DROP TABLE t_const_bounds_strict_first;
