-- Random settings limits: optimize_injective_functions_in_group_by=(1, 1)
-- A GROUP BY key is found for an equal expression or grouping() argument when their constants hash differently.
-- `0.` and `-0.` are other constants: a function can give other results for them, e.g. `cityHash64`.
-- The `key` queries are planned only when GROUP BY tuple(...) is rewritten into the tuple elements.

SELECT 'signed zero', grouping(-0.) AS g FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()) ORDER BY g; -- { serverError BAD_ARGUMENTS }
SELECT 'same signed zero', grouping(-0.) AS g FROM numbers(2) GROUP BY GROUPING SETS ((-0.), ()) ORDER BY g;
SELECT 'bool', grouping(true) AS g FROM numbers(2) GROUP BY GROUPING SETS ((toUInt8(1)), ()) ORDER BY g;
SELECT 'float32', grouping(toFloat32(-0.)) AS g FROM numbers(2) GROUP BY GROUPING SETS ((toFloat32(0.)), ()) ORDER BY g; -- { serverError BAD_ARGUMENTS }
SELECT 'tuple', grouping((-0., 1)) AS g FROM numbers(2) GROUP BY GROUPING SETS (((0., 1)), ()) ORDER BY g; -- { serverError BAD_ARGUMENTS }
SELECT 'array', grouping([-0.]) AS g FROM numbers(2) GROUP BY GROUPING SETS (([0.]), ()) ORDER BY g; -- { serverError BAD_ARGUMENTS }
SELECT 'nan', grouping(nan) AS g FROM numbers(2) GROUP BY GROUPING SETS ((nan), ()) ORDER BY g;
-- NaNs with other bits are other constants. `inf - inf` is not used: its bits depend on the CPU.
SELECT grouping(reinterpretAsFloat64(0x7FF8000000000001)) FROM numbers(2) GROUP BY GROUPING SETS ((nan), ()); -- { serverError BAD_ARGUMENTS }
SELECT 'use nulls', grouping(-0.) AS g FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()) ORDER BY g SETTINGS group_by_use_nulls = 1; -- { serverError BAD_ARGUMENTS }
SELECT 'having', sum(number) FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()) HAVING grouping(-0.) = 0; -- { serverError BAD_ARGUMENTS }
SELECT grouping(1.) FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()); -- { serverError BAD_ARGUMENTS }

SELECT 'key signed zero', (number, -0.) AS t FROM numbers(2) GROUP BY tuple(tuple(number, 0.)) ORDER BY t; -- { serverError NOT_AN_AGGREGATE }
SELECT 'key same signed zero', (number, -0.) AS t FROM numbers(2) GROUP BY tuple(tuple(number, -0.)) ORDER BY t;
SELECT 'key bool', (number, true) AS t FROM numbers(2) GROUP BY tuple(tuple(number, toUInt8(1))) ORDER BY t;
SELECT 'key nan', (number, nan) AS t FROM numbers(2) GROUP BY tuple(tuple(number, nan)) ORDER BY t;
SELECT (number, reinterpretAsFloat64(0x7FF8000000000001)) FROM numbers(2) GROUP BY tuple(tuple(number, nan)); -- { serverError NOT_AN_AGGREGATE }
SELECT 'key nested', ((number, number + 1), -0.) AS t FROM numbers(2) GROUP BY tuple(((number, number + 1), 0.)) ORDER BY t; -- { serverError NOT_AN_AGGREGATE }
SELECT 'key having', count() FROM numbers(2) GROUP BY tuple(tuple(number, 0.)) HAVING (number, -0.).1 >= 0; -- { serverError NOT_AN_AGGREGATE }
SELECT 'key order by', count() FROM numbers(2) GROUP BY tuple(tuple(number, 0.)) ORDER BY (number, -0.); -- { serverError NOT_AN_AGGREGATE }
SELECT 'key limit by', count() FROM numbers(2) GROUP BY tuple(tuple(number, 0.)) ORDER BY 1 LIMIT 1 BY (number, -0.); -- { serverError NOT_AN_AGGREGATE }
SELECT (number, 1.) FROM numbers(2) GROUP BY tuple(tuple(number, 0.)); -- { serverError NOT_AN_AGGREGATE }
SELECT ((number, number + 1), -0.), number + 2 FROM numbers(2) GROUP BY tuple(((number, number + 1), 0.)); -- { serverError NOT_AN_AGGREGATE }
