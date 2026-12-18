-- Tags: no-parallel
-- Tag no-parallel: SQL user defined functions are global, so concurrent runs of the test would drop the function of each other.

-- With `group_by_use_nulls`, the `REPLACE` transformers reachable from the clauses resolved before `GROUP BY` are found
-- through the callable aliases of the parent scopes and through SQL user defined functions, while a function name
-- never refers to an expression alias. A function-form `APPLY` of a lambda that ignores its input does not need
-- the result of the preceding transformer as an aggregate function argument.

SET group_by_use_nulls = 1;

SELECT 'function-form APPLY of a lambda alias ignoring its input';
WITH (y -> 0) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY f APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL;

SELECT 'function-form APPLY of a lambda alias using its input';
WITH (y -> y + 0) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY f APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL; -- { serverError ILLEGAL_COLUMN }

SELECT 'callable alias of a parent scope';
WITH (x -> identity(COLUMNS('c') REPLACE (1 AS c))) AS cond
SELECT *
FROM
(
    SELECT * APPLY (x -> x % 2), count()
    FROM (SELECT number AS c FROM numbers(3)) AS t
    WHERE cond(1)
    GROUP BY GROUPING SETS ((c))
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

SELECT 'SQL user defined function';
DROP FUNCTION IF EXISTS udf_06057_cond;
CREATE FUNCTION udf_06057_cond AS x -> identity(COLUMNS('c') REPLACE (1 AS c));
SELECT * APPLY (x -> x % 2), count()
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE udf_06057_cond(1)
GROUP BY GROUPING SETS ((c))
ORDER BY ALL;
DROP FUNCTION udf_06057_cond;

SELECT 'scalar alias with the name of a builtin function';
WITH identity(COLUMNS('c') REPLACE (1 AS c)) AS abs
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE abs(1)
GROUP BY c WITH ROLLUP
ORDER BY ALL;
