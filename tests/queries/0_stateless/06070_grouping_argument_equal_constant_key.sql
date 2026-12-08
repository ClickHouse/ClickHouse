-- grouping() finds the GROUP BY key equal to its argument when the two constants hash differently.

SELECT 'signed zero', grouping(-0.) AS g FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()) ORDER BY g;
SELECT 'bool', grouping(true) AS g FROM numbers(2) GROUP BY GROUPING SETS ((toUInt8(1)), ()) ORDER BY g;
SELECT 'float32', grouping(toFloat32(-0.)) AS g FROM numbers(2) GROUP BY GROUPING SETS ((toFloat32(0.)), ()) ORDER BY g;
SELECT 'tuple', grouping((-0., 1)) AS g FROM numbers(2) GROUP BY GROUPING SETS (((0., 1)), ()) ORDER BY g;
SELECT 'array', grouping([-0.]) AS g FROM numbers(2) GROUP BY GROUPING SETS (([0.]), ()) ORDER BY g;
SELECT 'nan', grouping(inf - inf) AS g FROM numbers(2) GROUP BY GROUPING SETS ((nan), ()) ORDER BY g;
SELECT 'use nulls', grouping(-0.) AS g FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()) ORDER BY g SETTINGS group_by_use_nulls = 1;
SELECT 'having', sum(number) FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()) HAVING grouping(-0.) = 0;
SELECT grouping(1.) FROM numbers(2) GROUP BY GROUPING SETS ((0.), ()); -- { serverError BAD_ARGUMENTS }
