-- With `group_by_use_nulls` the projection is resolved after `GROUP BY`, `ORDER BY` and `LIMIT BY`.
-- The positional arguments and `ALL` of these clauses count each column produced by `untuple`, as without the setting,
-- and the columns of `untuple` equal to a `GROUP BY` key become Nullable.

SET enable_analyzer = 1;
SET enable_positional_arguments = 1;

SELECT untuple(tuple(* APPLY toInt64))
FROM (SELECT number AS a, number + 1 AS b FROM numbers(3))
GROUP BY GROUPING SETS ((1, 2))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '-- ROLLUP by positions';
SELECT untuple(tuple(* APPLY toInt64))
FROM (SELECT number AS a, number + 1 AS b FROM numbers(3))
GROUP BY 1, 2 WITH ROLLUP
ORDER BY 1, 2
SETTINGS group_by_use_nulls = 1;

SELECT '-- positions after untuple';
SELECT 'x', untuple(tuple(* APPLY toInt64)), count()
FROM (SELECT number AS a, number + 1 AS b FROM numbers(3))
GROUP BY 3, 2 WITH ROLLUP
ORDER BY 2, 3
SETTINGS group_by_use_nulls = 1;

SELECT '-- CUBE and ORDER BY ALL';
SELECT untuple(tuple(a, b)), toTypeName(b)
FROM (SELECT number AS a, number + 1 AS b FROM numbers(2))
GROUP BY CUBE(1, 2)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '-- LIMIT BY ALL';
SELECT untuple(tuple(a, b))
FROM (SELECT number AS a, number % 2 AS b FROM numbers(4))
GROUP BY 2, 1 WITH ROLLUP
ORDER BY ALL
LIMIT 1 BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '-- LIMIT BY position';
SELECT untuple(tuple(a, b))
FROM (SELECT number AS a, number % 2 AS b FROM numbers(4))
GROUP BY a, b WITH ROLLUP
ORDER BY 1, 2
LIMIT 1 BY 2
SETTINGS group_by_use_nulls = 1;

SELECT '-- explicit keys';
SELECT untuple(tuple(a, b))
FROM (SELECT number AS a, number + 1 AS b FROM numbers(2))
GROUP BY untuple(tuple(a, b)) WITH ROLLUP
ORDER BY 1, 2
SETTINGS group_by_use_nulls = 1;

SELECT untuple(tuple(a, b))
FROM (SELECT number AS a, number + 1 AS b FROM numbers(2))
GROUP BY tupleElement(tuple(a, b), '1'), tupleElement(tuple(a, b), '2') WITH ROLLUP
ORDER BY 1, 2
SETTINGS group_by_use_nulls = 1;

SELECT '-- without group_by_use_nulls';
SELECT untuple(tuple(* APPLY toInt64))
FROM (SELECT number AS a, number + 1 AS b FROM numbers(3))
GROUP BY GROUPING SETS ((1, 2))
ORDER BY ALL
SETTINGS group_by_use_nulls = 0;
