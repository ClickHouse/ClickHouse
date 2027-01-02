SET allow_experimental_fixed_array_type = 1;

-- A local alias of an identifier that names a function of the query is a function as well: `g` is `h`, not the outer `g`,
-- so `call` does not depend on the index. The query is followed by its `arrayMap` equivalent.
WITH x -> 7 AS h, x -> a[i] AS g,
     x -> tuple(arrayMap(h AS g, [0]), g(0)).2 AS call
SELECT einsum(i -> a[i] + call(0)) FROM (SELECT [1, 2] AS a, 1 AS i);
WITH x -> 7 AS h, x -> a[i] AS g,
     x -> tuple(arrayMap(h AS g, [0]), g(0)).2 AS call
SELECT arrayMap(i -> a[i] + call(0), [1, 2]) FROM (SELECT [1, 2] AS a, 1 AS i);

-- An alias does not bind its name inside its own expression, so `v` in `(v * a[i]) AS v` is the column,
-- which does not have the index, and `i` is not a summation index.
SELECT einsum(i -> (v * a[i]) AS v) FROM (SELECT [1, 2] AS a, 10 AS v);
SELECT arrayMap(i -> (v * a[i]) AS v, [1, 2]) FROM (SELECT [1, 2] AS a, 10 AS v);

-- The rewrite generates the calls of `array` only for the subscripts that are calculated outside of the generated lambda functions.
WITH x -> [x] AS array SELECT einsum(i -> m[i][1]) FROM (SELECT [[1, 9], [2, 8]] AS m);
WITH x -> [x] AS array SELECT einsum(i -> m[i][toUInt64(1)]) FROM (SELECT [[1, 9], [2, 8]] AS m); -- { serverError BAD_ARGUMENTS }

-- An empty output has no terms, whatever the number of the contracted terms.
SELECT einsum('a,b,c,d->a', CAST([], 'Array(UInt64)'), range(16384), range(16384), range(16384));

-- The arrays of the dimensions before an empty last one are limited like the terms.
SELECT einsum('a,b,c->abc', range(2), range(3), CAST([], 'Array(UInt64)'));
SELECT einsum('a,b,c->abc', range(1048577), range(1048577), CAST([], 'Array(UInt64)')); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- The minimum and the maximum are found independently, so a value after NaN can be both.
SELECT x FROM values('x FixedArray(1, Float64)', ([nan]), ([1])) SETTINGS extremes = 1;
SELECT x FROM values('x Array(Float64)', ([nan]), ([1])) SETTINGS extremes = 1;

-- A trailing empty subscript inside the square brackets of literals makes a literal, the same as without it.
SELECT [[1, 2][]];
SELECT formatQuery('SELECT [[1, 2][]]');
