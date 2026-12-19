-- Inside a lambda body, a name the lambda declares as an argument must mean that argument, and an outer
-- column of the same name has to reach the body under a different name. The planner creates the lambda
-- argument lazily, on the first reference to the name, so when the outer column came first it created the
-- argument and gave it the outer column's type. The body was then built for a type the argument does not
-- have, and executing it threw `Unexpected return type from plus`.
--
-- Only the operand order differs within each pair of queries below; both orders must give the same answer.

DROP TABLE IF EXISTS t_05233;
CREATE TABLE t_05233 (value UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_05233 VALUES (10);

-- `PREWHERE` does not use column identifiers as action node names, so the table column keeps the name
-- `value`, which is also the lambda argument. `toUInt8(t_05233.value) + 1` matches the single row.
SELECT value FROM t_05233 PREWHERE arrayMap(value -> toUInt8(t_05233.value) + value, [1])[1] = 11;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> value + toUInt8(t_05233.value), [1])[1] = 11;

-- The same one lambda deeper: the nested lambda references the argument of the outer lambda first,
-- so the table column must not reuse that argument node. `y` is unused; the result is 1 + 10 = 11.
SELECT value FROM t_05233 PREWHERE arrayMap(value -> arrayMap(y -> value + t_05233.value, [1])[1], [toUInt8(1)])[1] = 11;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> arrayMap(y -> t_05233.value + value, [1])[1], [toUInt8(1)])[1] = 11;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> arrayMap(y -> arrayMap(z -> value + t_05233.value, [1])[1], [1])[1], [toUInt8(1)])[1] = 11;

-- A correlated column of the outer query cannot be read together with the table of the subquery, and binding
-- `PREWHERE` to the outer table would filter the outer query instead, so it is rejected in `PREWHERE`,
-- whether captured by a lambda or not.
SET allow_experimental_correlated_subqueries = 1;
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 PREWHERE arrayMap(value -> t1.value + value, [toUInt8(1)])[1] = 11); -- { serverError ILLEGAL_PREWHERE }
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 PREWHERE arrayMap(value -> value + t1.value, [toUInt8(1)])[1] = 11); -- { serverError ILLEGAL_PREWHERE }
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 PREWHERE arrayMap(value -> t2.value + t1.value + value, [toUInt8(1)])[1] = 21); -- { serverError ILLEGAL_PREWHERE }
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 PREWHERE t2.value + arrayMap(value -> t1.value + value, [toUInt8(1)])[1] = 21); -- { serverError ILLEGAL_PREWHERE }
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 PREWHERE t1.value + 1 = 11); -- { serverError ILLEGAL_PREWHERE }
SELECT value, (SELECT count() FROM t_05233 AS t2 PREWHERE arrayMap(x -> t1.value + x, [toUInt8(1)])[1] = 11) FROM t_05233 AS t1; -- { serverError ILLEGAL_PREWHERE }

-- In `WHERE` the shadowed correlated column works. `t1.value + 1` matches the single row.
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 WHERE arrayMap(value -> t1.value + value, [toUInt8(1)])[1] = 11);
SELECT 1 FROM t_05233 AS t1 WHERE EXISTS (SELECT 1 FROM t_05233 AS t2 WHERE arrayMap(value -> value + t1.value, [toUInt8(1)])[1] = 11);

-- The functions and lambdas that use the shadowed column are named after it as well, so that a function of the
-- column and the same function of the lambda argument are different actions: (10 + 1) + (1 + 1) = 13.
SELECT value FROM t_05233 PREWHERE arrayMap(value -> (t_05233.value + value) + (value + value), [toUInt8(1)])[1] = 13;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> (value + value) + (t_05233.value + value), [toUInt8(1)])[1] = 13;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> (t_05233.value + value) + (value + value), [toUInt8(1)])[1] = 22;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> arrayMap(y -> (t_05233.value + value) + (value + value), [1])[1], [toUInt8(1)])[1] = 13;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> t_05233.value + value, [toUInt8(1)])[1] = 11 AND arrayMap(value -> value + value, [toUInt8(1)])[1] = 2;
SELECT value FROM t_05233 PREWHERE arrayMap(value -> value + value, [toUInt8(1)])[1] = 2 AND arrayMap(value -> t_05233.value + value, [toUInt8(1)])[1] = 11;
-- The same expression of the column outside of the lambda and inside it, where the column is shadowed.
SELECT value FROM t_05233 PREWHERE t_05233.value + 1 = 11 AND arrayMap(value -> (t_05233.value + 1) + (value + 1), [toUInt8(1)])[1] = 13;
WITH t_05233.value + 1 AS a SELECT value FROM t_05233 PREWHERE a = 11 AND arrayMap(value -> a + (value + 1), [toUInt8(1)])[1] = 13;

DROP TABLE t_05233;

-- A quoted column name may coincide with the column identifier of another column, here `__table1.value`.
-- It must not share a node with the shadowed column `t.value`, whichever is visited first. 100 + 10 + 1 = 111.
-- Query-based parallel replicas send the query to the replicas as SQL text, where the two columns are not distinguished.
DROP TABLE IF EXISTS t_05233_identifier;
CREATE TABLE t_05233_identifier (`__table1.value` UInt64, value UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_05233_identifier VALUES (100, 10);
SELECT value FROM t_05233_identifier AS t PREWHERE arrayMap(value -> `__table1.value` + t.value + value, [toUInt8(1)])[1] = 111 SETTINGS enable_parallel_replicas = 0;
SELECT value FROM t_05233_identifier AS t PREWHERE arrayMap(value -> t.value + `__table1.value` + value, [toUInt8(1)])[1] = 111 SETTINGS enable_parallel_replicas = 0;
DROP TABLE t_05233_identifier;

-- The synthetic column of an `INTERPOLATE` expression has no column identifier at all.
-- The interpolated `value` is 10, so `d` is `10 % 3` = 1 and the fill row is 1 + (1 + 1) = 3.
SELECT number, toUInt64(10) AS value
FROM numbers(1)
ORDER BY number WITH FILL FROM 0 TO 2
INTERPOLATE (value AS (moduloOrNull(value, 3) AS d) + arrayMap(value -> d + value, [1])[1]);

SELECT number, toUInt64(10) AS value
FROM numbers(1)
ORDER BY number WITH FILL FROM 0 TO 2
INTERPOLATE (value AS (moduloOrNull(value, 3) AS d) + arrayMap(value -> value + d, [1])[1]);

-- The same without `Nullable`: `d` is `UInt16` while the lambda argument is `UInt8`.
SELECT number, toUInt64(10) AS value
FROM numbers(1)
ORDER BY number WITH FILL FROM 0 TO 2
INTERPOLATE (value AS (toUInt8(value) + 1 AS d) + arrayMap(value -> d + value, [1])[1]);

SELECT number, toUInt64(10) AS value
FROM numbers(1)
ORDER BY number WITH FILL FROM 0 TO 2
INTERPOLATE (value AS (toUInt8(value) + 1 AS d) + arrayMap(value -> value + d, [1])[1]);

-- `d` is `value + 1` of the interpolated column, and the lambda has `value + 1` of its argument: (10 + 1) + (11 + 1 + (1 + 1)) = 25.
SELECT number, toUInt64(10) AS value
FROM numbers(1)
ORDER BY number WITH FILL FROM 0 TO 2
INTERPOLATE (value AS (value + 1 AS d) + arrayMap(value -> d + value + (value + 1), [toUInt8(1)])[1]);

SELECT number, toUInt64(10) AS value
FROM numbers(1)
ORDER BY number WITH FILL FROM 0 TO 2
INTERPOLATE (value AS arrayMap(value -> (value + 1) + d + value, [toUInt8(1)])[1] + (value + 1 AS d));

-- A matcher inside a lambda in `PREWHERE` takes the `USING` column from the left table, like an identifier does,
-- so the lambda reads only the table of `PREWHERE`. A column of the other table is rejected.
DROP TABLE IF EXISTS t_05233_using_left;
DROP TABLE IF EXISTS t_05233_using_right;
CREATE TABLE t_05233_using_left (a UInt8, v UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_05233_using_right (a UInt8, w UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_05233_using_left VALUES (1, 10), (9, 90);
INSERT INTO t_05233_using_right VALUES (1, 11), (5, 55);
SELECT a, v, w FROM t_05233_using_left FULL JOIN t_05233_using_right USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 9 ORDER BY a SETTINGS join_use_nulls = 1;
SELECT a, v, w FROM t_05233_using_left RIGHT JOIN t_05233_using_right USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 1 ORDER BY a SETTINGS join_use_nulls = 1;
SELECT a, v, w FROM t_05233_using_left FULL JOIN t_05233_using_right USING (a) PREWHERE arrayMap(z -> tuple(*), [1])[1].1 = 9 ORDER BY a SETTINGS join_use_nulls = 1; -- { serverError ILLEGAL_PREWHERE }

-- The `USING` column keeps the storage type of the left table even when the common `USING` type differs,
-- because `PREWHERE` reads it before the join.
DROP TABLE IF EXISTS t_05233_using_wide;
CREATE TABLE t_05233_using_wide (a Int256, w UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_05233_using_wide VALUES (1, 11), (5, 55);
SELECT a, v, w FROM t_05233_using_left FULL JOIN t_05233_using_wide USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 9 ORDER BY a SETTINGS join_use_nulls = 1;
SELECT a, v, w FROM t_05233_using_left FULL JOIN t_05233_using_wide USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 9 ORDER BY a SETTINGS join_use_nulls = 0;
SELECT a, v, w FROM t_05233_using_left FULL JOIN t_05233_using_wide USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = materialize(toNullable(toUInt128(9))) ORDER BY a SETTINGS join_use_nulls = 1;

-- With nested joins the `USING` column is still the column of the leftmost table.
SELECT a, v FROM t_05233_using_left FULL JOIN t_05233_using_right USING (a) FULL JOIN t_05233_using_wide USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT (w)), [1])[1].1 = 9 ORDER BY a SETTINGS join_use_nulls = 1;
SELECT a, v FROM t_05233_using_left FULL JOIN t_05233_using_right USING (a) FULL JOIN t_05233_using_wide USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT (w)), [1])[1].1 = 9 ORDER BY a SETTINGS join_use_nulls = 0;

-- An inner `RIGHT JOIN` resolves its `USING` key to the column of its right table, but `PREWHERE` still reads the leftmost table.
DROP TABLE IF EXISTS t_05233_using_semi;
CREATE TABLE t_05233_using_semi (a UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_05233_using_semi VALUES (9);
SELECT a FROM t_05233_using_left RIGHT JOIN t_05233_using_right USING (a) FULL JOIN t_05233_using_semi USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 9 ORDER BY a;

-- The same when the right side of a `SEMI`/`ANTI` join is hidden.
SELECT a FROM t_05233_using_left FULL JOIN t_05233_using_right USING (a) LEFT SEMI JOIN t_05233_using_semi USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 9 ORDER BY a SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT a FROM t_05233_using_left FULL JOIN t_05233_using_right USING (a) LEFT ANTI JOIN t_05233_using_semi USING (a) PREWHERE arrayMap(z -> tuple(* EXCEPT w), [1])[1].1 = 9 ORDER BY a SETTINGS anti_join_include_columns_from_both_sides = 0;
SELECT a FROM t_05233_using_semi RIGHT SEMI JOIN t_05233_using_left USING (a) PREWHERE arrayMap(z -> tuple(*), [1])[1].1 = 9 ORDER BY a SETTINGS semi_join_include_columns_from_both_sides = 0;

-- A matcher directly in `PREWHERE`, not in a lambda, keeps working as before.
DROP TABLE IF EXISTS t_05233_top_left;
DROP TABLE IF EXISTS t_05233_top_right;
CREATE TABLE t_05233_top_left (a UInt8) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_05233_top_right (a UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_05233_top_left VALUES (9);
INSERT INTO t_05233_top_right VALUES (1);
SELECT a FROM t_05233_top_left FULL JOIN t_05233_top_right USING (a) PREWHERE tuple(*).1 = 9 ORDER BY a;
SELECT a FROM t_05233_top_left FULL JOIN t_05233_top_right USING (a) PREWHERE tuple(COLUMNS('^a$')).1 = 9 ORDER BY a;
DROP TABLE t_05233_top_left;
DROP TABLE t_05233_top_right;

DROP TABLE t_05233_using_left;
DROP TABLE t_05233_using_right;
DROP TABLE t_05233_using_wide;
DROP TABLE t_05233_using_semi;
