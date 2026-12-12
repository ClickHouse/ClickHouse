-- A lambda argument named like the action node of a literal constant must not be confused with the constant.

SELECT arrayMap(`1_UInt8` -> 1 + `1_UInt8`, [2, 3]);
SELECT arrayMap(`1_UInt8` -> `1_UInt8` + 1, [2, 3]);
SELECT arrayMap(`'a'_String` -> concat('a', `'a'_String`), ['x', 'y']);

-- Nested lambdas, including an argument named like the disambiguated name of the constant.
SELECT arrayMap(`1_UInt8` -> arrayMap(`__shadowed_0.1_UInt8` -> 1 + `1_UInt8` + `__shadowed_0.1_UInt8`, [10]), [2, 3]);

-- The lambda in the projection, `ORDER BY`, `GROUP BY` and in an aggregate function argument.
SELECT number, arrayMap(`1_UInt8` -> 1 + `1_UInt8`, [number]) FROM numbers(3) ORDER BY arrayMap(`1_UInt8` -> 1 + `1_UInt8`, [number]);
SELECT arrayMap(`1_UInt8` -> 1 + `1_UInt8`, [number]) AS a, count() FROM numbers(3) GROUP BY a ORDER BY a;
SELECT sum(arraySum(arrayMap(`1_UInt8` -> `1_UInt8` * 1, [number]))) FROM numbers(4);
