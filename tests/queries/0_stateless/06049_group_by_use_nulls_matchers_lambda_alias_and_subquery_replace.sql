-- With `group_by_use_nulls`, the matchers of the projection are expanded before `GROUP BY`, and the transformer results
-- that an aggregate function takes are resolved with the GROUP BY keys in their original types.

-- A `REPLACE` transformer inside a lambda alias called from `WHERE`, or inside an alias referenced in a lambda,
-- is resolved in the scope of the lambda and does not rewrite the `GROUP BY` key, as without `group_by_use_nulls`.
WITH (x -> identity(COLUMNS('c') REPLACE (1 AS c))) AS cond
SELECT * APPLY (x -> x % 2), count()
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE cond(1)
GROUP BY GROUPING SETS ((c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH identity(COLUMNS('c') REPLACE (1 AS c)) AS cond
SELECT * APPLY (x -> x % 2), count()
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE arrayAll(x -> cond, [1])
GROUP BY GROUPING SETS ((c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A transformer that is valid only for the Nullable keys does not fail an aggregate function over a following
-- transformer that ignores its input.
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> 0) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- But it does if the following transformer uses its input.
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> x + 0) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- The `REPLACE` transformer of a subquery inside a transformer applies to the clauses of that subquery.
SELECT * APPLY (x -> (SELECT * REPLACE (1 AS c) FROM (SELECT 0 AS c) WHERE c = 1)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
