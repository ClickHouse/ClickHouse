-- The lambda form of `einsum` rejects an element of a tensor inside a lambda function passed to a function that is not builtin
-- when that function binds a name used by the element, also inside the functions that the element calls, also as the name
-- of a called function, and also when the lambda function is a part of a function composition.

-- A free name of a function called by the element is bound by the called function.
WITH x -> a[x] AS get_a, (fn, a) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> get_a(1)[i], [[100, 200]])) FROM (SELECT [[1, 2]] AS a, [10, 20] AS b); -- { serverError BAD_ARGUMENTS }
WITH x -> a[x] AS get_a, (fn, a) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> get_a(1)[i], [[100, 200]]), [1, 2]) FROM (SELECT [[1, 2]] AS a, [10, 20] AS b);

-- The name of a function called by the element is bound by the called function.
WITH x -> a[x] AS get_a, (fn, get_a) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> get_a(1)[i], (y -> [100, 200]))) FROM (SELECT [[1, 2]] AS a, [10, 20] AS b); -- { serverError BAD_ARGUMENTS }
WITH x -> a[x] AS get_a, (fn, get_a) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> get_a(1)[i], (y -> [100, 200])), [1, 2]) FROM (SELECT [[1, 2]] AS a, [10, 20] AS b);

-- A function composition.
WITH (fn, a) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(((x -> a[i]) | (y -> y)), [100, 200])) FROM (SELECT [1, 2] AS a, [10, 20] AS b); -- { serverError BAD_ARGUMENTS }
WITH (fn, a) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(((x -> a[i]) | (y -> y)), [100, 200]), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b);

-- Without shadowing, the result agrees with `arrayMap`.
WITH x -> a[x] AS get_a, (fn, c) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> get_a(1)[i], 0)) FROM (SELECT [[1, 2]] AS a, [10, 20] AS b);
WITH x -> a[x] AS get_a, (fn, c) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> get_a(1)[i], 0), [1, 2]) FROM (SELECT [[1, 2]] AS a, [10, 20] AS b);
