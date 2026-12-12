-- The parameter `g` of a lambda function passed to a builtin function is a value, so `g(0)` in a tensor element
-- calls the outer `g`, which depends on the index `i`: the element cannot be moved out of the lambda function of `einsum`.
WITH x -> a[i] AS g
SELECT einsum(i -> arrayMap(g -> g(0), [0])[1][i]) FROM (SELECT [[1, 2], [3, 4]] AS a, 1 AS i); -- { serverError BAD_ARGUMENTS }
WITH x -> a[i] AS g
SELECT arrayMap(i -> arrayMap(g -> g(0), [0])[1][i], [1, 2]) FROM (SELECT [[1, 2], [3, 4]] AS a, 1 AS i);

-- The same in a subscript that is not an index.
WITH x -> i AS g
SELECT einsum(i -> a[i][arrayMap(g -> g(0), [0])[1]]) FROM (SELECT [[1, 2], [3, 4]] AS a, 1 AS i); -- { serverError BAD_ARGUMENTS }
WITH x -> i AS g
SELECT arrayMap(i -> a[i][arrayMap(g -> g(0), [0])[1]], [1, 2]) FROM (SELECT [[1, 2], [3, 4]] AS a, 1 AS i);

-- A parameter of a lambda function passed to a lambda function bound in the query can be a function, so it hides the outer `g`.
WITH x -> a[i] AS g, (h, y) -> h(y) AS invoke
SELECT einsum(i -> invoke((g -> g(0)), (x -> [x + 5, x + 6]))[i]) FROM (SELECT [[1, 2], [3, 4]] AS a, 1 AS i);
WITH x -> a[i] AS g, (h, y) -> h(y) AS invoke
SELECT arrayMap(i -> invoke((g -> g(0)), (x -> [x + 5, x + 6]))[i], [1, 2]) FROM (SELECT [[1, 2], [3, 4]] AS a, 1 AS i);

-- An array of another size in a set of literals is not a member, like for `Array`.
SELECT [1, 2]::FixedArray(2, UInt8) IN ([], [1, 2]);
SELECT [1, 2]::Array(UInt8) IN ([], [1, 2]);
SELECT [1, 2]::FixedArray(2, UInt8) IN ([1, 2, 3], [1, 2]);
SELECT [1, 2]::FixedArray(2, UInt8) NOT IN ([], [1, 2]);
SELECT [1, 2]::FixedArray(2, UInt8) IN ([], [1]);
SELECT arr IN ([], [1, 2]) FROM (SELECT CAST([number, number + 1], 'FixedArray(2, UInt64)') AS arr FROM numbers(3));
-- The conversion of a value of another size still throws outside of sets.
SELECT CAST([1, 2, 3], 'FixedArray(2, UInt8)'); -- { serverError TYPE_MISMATCH, SIZES_OF_ARRAYS_DONT_MATCH }

-- Higher-order functions with `FixedArray` of `LowCardinality`.
SELECT arrayMap(x -> concat(x, '!'), ['a', 'b']::FixedArray(2, LowCardinality(String)));
SELECT arrayMap(x -> concat(x, '!'), materialize(['a', 'b']::FixedArray(2, LowCardinality(String))));
SELECT arrayFilter(x -> x != 'a', ['a', 'b']::FixedArray(2, LowCardinality(String)));
SELECT arrayAll(x -> x != '', ['a', 'b']::FixedArray(2, LowCardinality(String)));
SELECT arraySum(x -> length(x), ['a', 'bc']::FixedArray(2, LowCardinality(String)));
SELECT arrayMap(x -> concat(x, '!'), arr) FROM (SELECT CAST([toString(number), 'x'], 'FixedArray(2, LowCardinality(String))') AS arr FROM numbers(2));
