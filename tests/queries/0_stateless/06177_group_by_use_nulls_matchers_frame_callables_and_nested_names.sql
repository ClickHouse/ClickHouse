-- With `group_by_use_nulls`, the analysis of the matchers before `GROUP BY` must agree with the resolution of the lambdas and the names of the nested matchers.

-- A lambda-local function shadows the builtin function in a constant condition: the input of `sum` is consumed.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> if(abs(1), 0, x)
             + arraySum(arrayMap((y -> 0) AS abs, [0]))) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- A nested matcher keeps the name its transformers give.
SELECT `(p_c)` FROM
(
    SELECT tuple(COLUMNS('^c$') APPLY (x -> toString(x), 'p_'))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY t.c WITH ROLLUP
)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
SELECT `(c)` FROM
(
    SELECT tuple(COLUMNS('^c$') REPLACE (toString(c) AS c))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY t.c WITH ROLLUP
)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A column of the subquery in `FROM` shadows the lambda argument.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT 1 AS x))) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- The subquery refers to the lambda argument: the input of `sum` is consumed.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT 1 AS y))) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- A lambda-local function shadows an unused outer callable alias with a `REPLACE` transformer.
WITH (y -> identity(COLUMNS('c') REPLACE (1 AS c))) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null')
    + f(0) + arraySum(arrayMap((y -> 1) AS f, [0])))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- Without `enable_positional_arguments`, the literal in `GROUP BY` is an ordinary constant.
SELECT c, untuple(tuple(getSubcolumn(c, 'null')))
FROM (SELECT number AS c FROM numbers(3))
GROUP BY c, 2 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1, enable_positional_arguments = 0;
