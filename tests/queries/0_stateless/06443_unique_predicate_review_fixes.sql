-- The operator `UNIQUE` and an ordinary call of a function named `__unique` are different expressions,
-- so two different lambdas with the same alias are reported as ambiguous in any order.
WITH x -> 42 AS __unique,
     x -> UNIQUE(SELECT 1) AS f,
     x -> __unique((SELECT 1)) AS f
SELECT f(1); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

WITH x -> 42 AS __unique,
     x -> __unique((SELECT 1)) AS f,
     x -> UNIQUE(SELECT 1) AS f
SELECT f(1); -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- A renamed `INTERPOLATE` target sent to a shard: the fresh name of a lambda parameter must not collide with an alias in its body.
SELECT y
FROM
(
    SELECT number + 10 AS x
    FROM remote('127.0.0.1', numbers(2))
    ORDER BY number WITH FILL TO 4
    INTERPOLATE (x AS arraySum(arrayMap(y -> (1 AS y_1) - y, [1])))
) AS t(y)
SETTINGS prefer_localhost_replica = 0;

-- A renamed `INTERPOLATE` target sent to a shard: an alias in the expression with the new name of the column must not collide with it.
SELECT y
FROM
(
    SELECT number + 10 AS x
    FROM remote('127.0.0.1', numbers(2))
    ORDER BY number WITH FILL TO 4
    INTERPOLATE (x AS x * 0 + (1 AS y) - 1)
) AS t(y)
SETTINGS prefer_localhost_replica = 0;

-- The same, with the alias referenced in the expression.
SELECT y
FROM
(
    SELECT number + 10 AS x
    FROM remote('127.0.0.1', numbers(2))
    ORDER BY number WITH FILL TO 4
    INTERPOLATE (x AS x + (1 AS y) + y)
) AS t(y)
SETTINGS prefer_localhost_replica = 0;
