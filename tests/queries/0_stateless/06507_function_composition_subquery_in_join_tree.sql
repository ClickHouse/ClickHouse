-- A subquery in the `ON` condition of a JOIN or in an expression that is an argument of a table function exposes no columns to the query around it.
-- So `y` in `max(y)` is the argument of the right lambda, which the composition cannot substitute into a subquery.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS t JOIN (SELECT 1 AS b) AS s ON a = b AND a = (SELECT 1 AS y))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS t JOIN (SELECT 1 AS b) AS s ON a = b AND a = (SELECT 1 AS z))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM numbers(assumeNotNull((SELECT 1 AS y))))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
-- `view` in an expression is a scalar function, which can be a user-defined one, and exposes no columns either.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM numbers(assumeNotNull(view(SELECT 1 AS y))))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM zeros(view(SELECT 1 AS y)))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
-- The columns of `viewIfPermitted` are those of the function after `ELSE`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM viewIfPermitted(SELECT 5 AS y ELSE numbers(1)))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
-- The same in the condition of an inner JOIN of a chain.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS t JOIN (SELECT 1 AS b) AS s ON a = b AND a IN (SELECT 1 AS y) JOIN (SELECT 1 AS c) AS u ON c = a)), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }

-- An alias in the condition says nothing about the members of the expression: `b` has no `k`, so `y.k` is an outer reference.
SELECT arrayMap((x -> CAST(tuple(x + 1), 'Tuple(k UInt8)')) | (y -> y.k + (SELECT max(y.k) FROM (SELECT 1 AS a) AS t JOIN (SELECT 1 AS b) AS s ON a = (b AS y))), [1]) FROM (SELECT CAST(tuple(100), 'Tuple(k UInt8)') AS y); -- { serverError NOT_IMPLEMENTED }

-- A reference in a subquery of the condition is still found.
WITH 100 AS y SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(b) FROM (SELECT 1 AS a) AS t JOIN (SELECT 1 AS b) AS s ON a = b AND b IN (SELECT y))), [1]); -- { serverError NOT_IMPLEMENTED }

-- The columns of both sides of the JOIN are local, so the composition works: `(1 + 1) + 7`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a, 7 AS y) AS t JOIN (SELECT 1 AS b) AS s ON a = b)), [1]) FROM (SELECT 100 AS y);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS t JOIN (SELECT 1 AS b, 7 AS y) AS s ON a = b AND a = (SELECT 1 AS y))), [1]) FROM (SELECT 100 AS y);

-- `view` takes a query, not an expression, and its columns are local: `(1 + 1) + 5`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM view(SELECT 5 AS y))), [1]) FROM (SELECT 100 AS y);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM remote('127.0.0.1', view(SELECT 5 AS y)))), [1]) FROM (SELECT 100 AS y);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT y FROM loop(view(SELECT 5 AS y)) LIMIT 1)), [1]) FROM (SELECT 100 AS y);
