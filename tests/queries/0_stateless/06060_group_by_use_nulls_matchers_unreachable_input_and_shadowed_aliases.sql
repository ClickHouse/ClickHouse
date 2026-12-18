-- The input of the `APPLY` lambda is only in an unreachable branch, so the aggregate takes a constant.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> if(1, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> multiIf(0, x, 1, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- The selected branch uses the input, so the aggregate takes the non-Nullable key.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> if(0, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- The input is passed to a lambda alias that ignores it.
WITH (y -> 0) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> f(x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH (y -> y + 0) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> f(x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- A function name refers to an identifier alias of a scalar alias, so the builtin function is called.
WITH identity(COLUMNS('c') REPLACE (1 AS c)) AS v,
     v AS abs
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE abs(1)
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- The argument of the `APPLY` lambda shadows an equally named alias.
WITH identity(COLUMNS('c') REPLACE (1 AS c)) AS x
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
