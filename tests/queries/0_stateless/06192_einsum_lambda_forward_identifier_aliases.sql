-- The aliases of identifiers are visible in the whole scope where they are defined, so a chain of them that refers forward,
-- like `h AS g` before `f AS h`, resolves to the local function, and not to an outer function with the same name.
-- Every query is followed by its `arrayMap` equivalent.

WITH x -> a[i] AS g,
     x -> tuple(arrayMap(h AS g, [0]), arrayMap(f AS h, [0]), arrayMap((y -> 7) AS f, [0]), g(0)).4 AS call
SELECT einsum(i -> a[i] + call(0)) FROM (SELECT [1, 2] AS a, 1 AS i);
WITH x -> a[i] AS g,
     x -> tuple(arrayMap(h AS g, [0]), arrayMap(f AS h, [0]), arrayMap((y -> 7) AS f, [0]), g(0)).4 AS call
SELECT arrayMap(i -> a[i] + call(0), [1, 2]) FROM (SELECT [1, 2] AS a, 1 AS i);

-- The definitions in the order of the chain.
WITH x -> a[i] AS g,
     x -> tuple(arrayMap((y -> 7) AS f, [0]), arrayMap(f AS h, [0]), arrayMap(h AS g, [0]), g(0)).4 AS call
SELECT einsum(i -> a[i] + call(0)) FROM (SELECT [1, 2] AS a, 1 AS i);

-- The chain ends at a name that is not a function, so `g` is the outer function, which depends on the index.
WITH x -> a[i] AS g,
     x -> tuple(arrayMap(h AS g, [0]), arrayMap(k AS h, [0]), g(0)).3 AS call
SELECT einsum(i -> a[i] + call(0)) FROM (SELECT [1, 2] AS a, 1 AS i); -- { serverError BAD_ARGUMENTS }
