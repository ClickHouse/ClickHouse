-- The result and the value of an empty state of `argMin` and `argMax` are the defaults of their types.
SELECT argMin(CAST('zero' AS Enum8('first' = -1, 'zero' = 0)), number) FROM numbers(0);
SELECT argMax(CAST('b' AS Enum16('a' = 1000, 'b' = 2000)), number) FROM numbers(0);
SELECT argAndMax(number, CAST('a' AS Enum8('a' = 1))) FROM numbers(0);
SELECT argAndMin(toUInt32(number), CAST('y' AS Enum16('x' = -5, 'y' = 7))) FROM numbers(0);
SELECT number % 2 AS k, argMaxIf(CAST('zero' AS Enum8('first' = -1, 'zero' = 0)), number, number > 100) FROM numbers(4) GROUP BY k ORDER BY k;
