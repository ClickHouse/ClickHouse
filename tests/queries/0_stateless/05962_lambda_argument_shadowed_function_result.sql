-- A lambda argument named like the action node of a function result calculated outside of the lambda body
-- (an aggregate function, a window function, or a function that does not depend on the arguments)
-- must not be confused with that result.

SELECT arrayMap(`count()` -> count() + `count()`, [toUInt64(2), toUInt64(3)]) FROM numbers(1);
SELECT arrayMap(`count()` -> `count()` + count(), [toUInt64(2), toUInt64(3)]) FROM numbers(1);
SELECT arrayMap(`count()` -> count() + `count()`, [toUInt8(2), toUInt8(3)]) FROM numbers(1);

SELECT arrayMap(`plus(__table1.number, 1_UInt8)` -> (number + 1) + `plus(__table1.number, 1_UInt8)`, [toUInt64(2), toUInt64(3)]) FROM numbers(1);
SELECT arrayMap(`plus(__table1.number, 1_UInt8)` -> (number + 1) + `plus(__table1.number, 1_UInt8)`, [toUInt8(2), toUInt8(3)]) FROM numbers(1);

SELECT arrayMap(`count() OVER ()` -> count() OVER () + `count() OVER ()`, [toUInt64(2)]) FROM numbers(1);

-- Nested lambdas, including an argument named like the disambiguated name of the function result.
SELECT arrayMap(`sum(__table1.number)` -> arrayMap(y -> sum(number) + `sum(__table1.number)` + y, [10]), [toUInt64(2)]) FROM numbers(3);
SELECT arrayMap(`count()` -> arrayMap(`__shadowed_0.count()` -> count() + `count()` + `__shadowed_0.count()`, [toUInt64(10)]), [toUInt64(2)]) FROM numbers(1);

-- The lambda in `GROUP BY` and in an aggregate function argument.
SELECT number % 2 AS k, arrayMap(`count()` -> count() + `count()`, [k]) FROM numbers(4) GROUP BY k ORDER BY k;
SELECT sum(arraySum(arrayMap(`plus(__table1.number, 1_UInt8)` -> (number + 1) + `plus(__table1.number, 1_UInt8)`, [number]))) FROM numbers(4);
