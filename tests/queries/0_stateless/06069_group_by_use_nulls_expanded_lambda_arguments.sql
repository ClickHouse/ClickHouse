-- With `group_by_use_nulls`, an argument of a lambda that the body uses before the aggregation is resolved again, as it is
-- before the aggregation. If an argument as it is written is resolved into several arguments of the lambda (`untuple`,
-- a matcher), only the one that is used before the aggregation is resolved again: the others can be valid only after it.

SET enable_analyzer = 1;
SET group_by_use_nulls = 1;

SELECT 'untuple';
WITH ((x, y) -> sum(x) + y) AS f SELECT f(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f SELECT f(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f SELECT f(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f SELECT f(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH ((x, y) -> sum(y) + x) AS f SELECT f(untuple((toUInt64(if(isNullable(number), '1', 'invalid')), number))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + sum(y)) AS f SELECT f(untuple((number, number + 1))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> toTypeName(any(x)) || ' ' || toTypeName(y)) AS f SELECT DISTINCT f(untuple((number, number))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'matcher';
WITH ((x, y) -> sum(x) + y) AS f SELECT f(* REPLACE (toUInt64(if(isNullable(a), '1', 'invalid')) AS b)) AS r
FROM (SELECT number AS a, number AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> y + sum(x)) AS f SELECT f(* REPLACE (toUInt64(if(isNullable(a), '1', 'invalid')) AS b)) AS r
FROM (SELECT number AS a, number AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + sum(y)) AS f SELECT f(*) AS r
FROM (SELECT number AS a, number * 10 AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(y) + x) AS f SELECT f(* APPLY (c -> c + 1)) AS r
FROM (SELECT number AS a, number * 10 AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f SELECT f(* REPLACE STRICT (toUInt64(if(isNullable(a), '1', 'invalid')) AS b)) AS r
FROM (SELECT number AS a, number AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;

SELECT 'SQL user defined function';
DROP FUNCTION IF EXISTS 06069_f;
CREATE FUNCTION 06069_f AS (x, y) -> sum(x) + y;
SELECT 06069_f(untuple((number, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
DROP FUNCTION 06069_f;
