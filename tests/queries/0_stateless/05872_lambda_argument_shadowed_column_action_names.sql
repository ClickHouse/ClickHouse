-- The names of the actions that use a column shadowed by a lambda argument are the same for the actions
-- and for their consumers: the descriptions of aggregate functions, window functions, and sorting.

DROP TABLE IF EXISTS t_shadowed_names;
CREATE TABLE t_shadowed_names (value UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_shadowed_names VALUES (10), (20);

-- A quoted lambda argument may coincide with the column identifier of a table column, here `__table1.value`.
-- Query-based parallel replicas send the query to the replicas as SQL text, where the argument and the column are not distinguished.
SELECT sum(arrayMap(`__table1.value` -> t.value + `__table1.value`, [toUInt8(1)])[1]) FROM t_shadowed_names AS t SETTINGS enable_parallel_replicas = 0;
SELECT t.value FROM t_shadowed_names AS t ORDER BY arrayMap(`__table1.value` -> t.value + `__table1.value`, [toUInt8(1)])[1] DESC SETTINGS enable_parallel_replicas = 0;
SELECT arrayMap(`__table1.value` -> t.value + `__table1.value`, [toUInt8(1)])[1] AS k, count() FROM t_shadowed_names AS t GROUP BY k ORDER BY k SETTINGS enable_parallel_replicas = 0;
SELECT max(arrayMap(`__table1.value` -> t.value + `__table1.value`, [toUInt8(1)])[1])
    OVER (ORDER BY arrayMap(`__table1.value` -> t.value * `__table1.value`, [toUInt8(2)])[1]) AS m
FROM t_shadowed_names AS t ORDER BY m SETTINGS enable_parallel_replicas = 0;

-- A `GROUP BY` key and an aggregate function in the body of the lambda are inputs of the actions.
SELECT arrayMap(`__table1.value` -> (t.value + 1) + `__table1.value`, [toUInt8(1)])[1] AS k, count() FROM t_shadowed_names AS t GROUP BY t.value + 1 ORDER BY k SETTINGS enable_parallel_replicas = 0;
SELECT arrayMap(`__table1.value` -> sum(t.value) + `__table1.value`, [toUInt8(1)])[1] FROM t_shadowed_names AS t SETTINGS enable_parallel_replicas = 0;

-- The lambda with the shadowed column and the lambda without it are different actions. 11 + 2 = 13.
SELECT value FROM t_shadowed_names AS t PREWHERE arrayMap(value -> t.value + value, [1])[1] + arrayMap(value -> value + value, [1])[1] = 13;

-- The argument of the nested lambda shadows the column as well. (10 + 1) + 10 = 21.
SELECT value FROM t_shadowed_names AS t PREWHERE arrayMap(value -> arrayMap(value -> toUInt8(t.value) + value, [value])[1] + t.value, [1])[1] = 21;

DROP TABLE t_shadowed_names;

-- A column may be named like a shadowed column is named inside a lambda. 100 + 10 + 1 = 111, 100 + 10 + 1 + 2 = 113.
DROP TABLE IF EXISTS t_shadowed_names_form;
CREATE TABLE t_shadowed_names_form (`__shadowed_0.value` UInt64, value UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_shadowed_names_form VALUES (100, 10);
SELECT value FROM t_shadowed_names_form AS t PREWHERE arrayMap(value -> `__shadowed_0.value` + t.value + value, [toUInt8(1)])[1] = 111 AND `__shadowed_0.value` + 1 = 101;
SELECT value FROM t_shadowed_names_form AS t PREWHERE arrayMap((value, `__shadowed_0.value`) -> toUInt8(t.`__shadowed_0.value`) + t.value + value + `__shadowed_0.value`, [toUInt8(1)], [toUInt8(2)])[1] = 113;
DROP TABLE t_shadowed_names_form;

-- A column may be named like a function of a shadowed column is named inside a lambda. (10 + 1) + 100 = 111.
-- The argument may be named so as well. (10 + 1) + 1000 + 100 = 1111.
DROP TABLE IF EXISTS t_shadowed_function_names_form;
CREATE TABLE t_shadowed_function_names_form (value UInt64, `plus(__shadowed_0.value, value)` UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_shadowed_function_names_form VALUES (10, 100);
SELECT value FROM t_shadowed_function_names_form AS t PREWHERE arrayMap(value -> (t.value + value) + t.`plus(__shadowed_0.value, value)`, [toUInt64(1)])[1] = 111;
SELECT value FROM t_shadowed_function_names_form AS t PREWHERE arrayMap(value -> t.`plus(__shadowed_0.value, value)` + (t.value + value), [toUInt64(1)])[1] = 111;
SELECT value FROM t_shadowed_function_names_form AS t PREWHERE arrayMap(value -> (t.value + value) + t.`plus(__shadowed_0.value, value)`, [toUInt64(1)])[1] = 22;
SELECT value FROM t_shadowed_function_names_form AS t PREWHERE arrayMap((value, `plus(__shadowed_0.value, value)`) -> (t.value + value) + `plus(__shadowed_0.value, value)` + t.`plus(__shadowed_0.value, value)`, [toUInt64(1)], [toUInt64(1000)])[1] = 1111;
DROP TABLE t_shadowed_function_names_form;

-- A lambda is named after its arguments, so its name may start like the name of an escaped column. 10.
DROP TABLE IF EXISTS t_shadowed_lambda_names_form;
CREATE TABLE t_shadowed_lambda_names_form (`x UInt8 -> x` UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_shadowed_lambda_names_form VALUES (10);
SELECT * FROM t_shadowed_lambda_names_form AS t PREWHERE arrayMap((x, `x UInt8 -> x`) -> (t.`x UInt8 -> x`, arrayMap(`__shadowed_0.x` -> x, [toUInt8(2)])), [toUInt8(1)], [toUInt8(3)])[1].1 = 10;
DROP TABLE t_shadowed_lambda_names_form;
