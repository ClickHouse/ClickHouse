-- The analyzer resolves the expression of a lambda function called by its alias in the scope of the call:
-- inside `arrayMap(v -> ..., [10])` the free `v` of `f` is the parameter, not the outer alias of `a[i]`,
-- so only one factor of the product depends on `i`, and `i` is not a summation index.
SELECT einsum(i ->
    length(arrayMap((x -> v) AS f, [a[i] AS v]))
    + arraySum(arrayMap(v -> f(0) * a[i], [10])))
FROM (SELECT [1, 2] AS a);

SELECT arrayMap(i ->
    length(arrayMap((x -> v) AS f, [a[i] AS v]))
    + arraySum(arrayMap(v -> f(0) * a[i], [10])), [1, 2])
FROM (SELECT [1, 2] AS a);

-- Without the parameter around the call, `v` is the outer alias, and both factors depend on `i`.
SELECT einsum(i ->
    length(arrayMap((x -> v) AS f, [a[i] AS v]))
    + arraySum(arrayMap(w -> f(0) * a[i], [10])))
FROM (SELECT [1, 2] AS a);
