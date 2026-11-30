-- The free names of a function called from the lambda function of `einsum` are bound where it is called, also transitively:
-- by the parameters of its callers, but not by a parameter of a lambda function passed to a builtin function,
-- which is a value and does not hide a function with the same name. Every accepted query is followed by its `arrayMap` equivalent.

SET enable_analyzer = 1;

-- `i` in `g` is the parameter of the caller `f`, not the index of `einsum`, so `f(3)` is computed outside.
WITH x -> i AS g, i -> g(0) AS f SELECT einsum(i -> a[i] + f(3)) FROM (SELECT [10, 20] AS a);
WITH x -> i AS g, i -> g(0) AS f SELECT arrayMap(i -> a[i] + f(3), [1, 2]) FROM (SELECT [10, 20] AS a);

-- The same through a chain of three functions.
WITH x -> i AS h, y -> h(y) AS g, i -> g(0) + 1 AS f SELECT einsum(i -> a[i] + f(3)) FROM (SELECT [10, 20] AS a);
WITH x -> i AS h, y -> h(y) AS g, i -> g(0) + 1 AS f SELECT arrayMap(i -> a[i] + f(3), [1, 2]) FROM (SELECT [10, 20] AS a);

-- The parameter `g` of the lambda function of `arrayMap` is a value, so `g(0)` calls the outer `g`, which depends on the index `i`.
WITH x -> a[i] AS g, x -> arraySum(arrayMap(g -> g(0), [0])) AS f
SELECT einsum(i -> b[i] + f(0)) FROM (SELECT [1, 2] AS a, [10, 20] AS b, 1 AS i); -- { serverError BAD_ARGUMENTS }
WITH x -> a[i] AS g, x -> arraySum(arrayMap(g -> g(0), [0])) AS f
SELECT arrayMap(i -> b[i] + f(0), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b, 1 AS i);

-- The same in a tensor element.
WITH x -> [a[i], a[i]] AS g, x -> arrayMap(g -> g(0), [0])[1] AS f
SELECT einsum(i -> f(0)[i]) FROM (SELECT [1, 2] AS a, 1 AS i); -- { serverError BAD_ARGUMENTS }
WITH x -> [a[i], a[i]] AS g, x -> arrayMap(g -> g(0), [0])[1] AS f
SELECT arrayMap(i -> f(0)[i], [1, 2]) FROM (SELECT [1, 2] AS a, 1 AS i);

-- A parameter of a lambda function passed to a lambda function bound in the query can be a function, so it hides the outer `g`.
WITH x -> a[i] AS g, (h, y) -> h(y) AS invoke, x -> invoke((g -> g(0)), (x -> 5)) AS f
SELECT einsum(i -> b[i] + f(0)) FROM (SELECT [1, 2] AS a, [10, 20] AS b);
WITH x -> a[i] AS g, (h, y) -> h(y) AS invoke, x -> invoke((g -> g(0)), (x -> 5)) AS f
SELECT arrayMap(i -> b[i] + f(0), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b);
