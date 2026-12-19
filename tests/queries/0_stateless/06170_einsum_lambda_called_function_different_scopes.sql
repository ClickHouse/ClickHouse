-- Every call of a lambda function bound by an alias is resolved in the scope of the call, so the same function
-- called inside and outside of `arrayMap(v -> ..., [10])` in one factor of a product can depend on different
-- indices: the outer call of `f` follows `v` to the alias of `a[i]`, and `i` is a summation index.
SELECT einsum(i ->
    length(arrayMap((x -> v) AS f, [a[i] AS v]))
    + (arraySum(arrayMap(v -> f(0), [10])) + f(0)) * a[i])
FROM (SELECT [1, 2] AS a);

-- The same expression without the summation.
SELECT arrayMap(i ->
    length(arrayMap((x -> v) AS f, [a[i] AS v]))
    + (arraySum(arrayMap(v -> f(0), [10])) + f(0)) * a[i], [1, 2])
FROM (SELECT [1, 2] AS a);

-- The calls in the other order.
SELECT einsum(i ->
    length(arrayMap((x -> v) AS f, [a[i] AS v]))
    + (f(0) + arraySum(arrayMap(v -> f(0), [10]))) * a[i])
FROM (SELECT [1, 2] AS a);
