-- arraySlice(arr, offset) with a constant negative offset and no length argument is the only
-- caller of GatherUtils::sliceFromRightConstantOffsetUnbounded. It picks a different array
-- source adapter for nullable, plain and lazily replicated arrays.
-- Expected behaviour, from the FunctionDocumentation block of arraySlice in
-- src/Functions/array/arraySlice.cpp: `offset` is an "indent from the edge of the array ...
-- a negative value is an indent on the right", and an omitted `length` returns the slice
-- "[offset, the_end_of_array]". An indent longer than the array keeps the whole array, the
-- same clamping as the documented bounded form arraySlice(arr, -n, n).

SELECT '-- Array(Nullable(UInt8)): the last two, then the last three elements';
SELECT arraySlice([1, NULL, 3, 4]::Array(Nullable(UInt8)), -2);
SELECT arraySlice([1, 2, NULL, 4]::Array(Nullable(UInt8)), -3);
SELECT arraySlice(materialize([1, NULL, 3, 4]::Array(Nullable(UInt8))), -2);
SELECT arraySlice(materialize([1, 2, NULL, 4]::Array(Nullable(UInt8))), -3);

SELECT '-- an indent that reaches or passes the left edge keeps the whole array';
SELECT arraySlice(materialize([1, NULL]::Array(Nullable(UInt8))), -2);
SELECT arraySlice(materialize([1, NULL]::Array(Nullable(UInt8))), -5);
SELECT arraySlice(materialize([]::Array(Nullable(UInt8))), -3);
-- the clamp agrees with the bounded form, which takes at most `length` elements from the indent
SELECT arraySlice(materialize([1, NULL]::Array(Nullable(UInt8))), -5)
     = arraySlice(materialize([1, NULL]::Array(Nullable(UInt8))), -5, 5);

SELECT '-- one block with rows of different length';
SELECT arraySlice(arrayMap(i -> if(i % 2 = 0, NULL, i), range(number))::Array(Nullable(UInt8)), -2)
FROM numbers(5);

SELECT '-- nullable String and nullable Tuple elements';
SELECT arraySlice(materialize(['a', NULL, 'c', 'd']::Array(Nullable(String))), -3);
SELECT arraySlice(materialize([(1, 'a'), NULL, (3, 'c'), (4, 'd')]::Array(Nullable(Tuple(UInt8, String)))), -3);

SELECT '-- an array without NULL inside takes the plain adapter';
SELECT arraySlice(materialize([11, 12, 13, 14]::Array(UInt8)), -2);
SELECT arraySlice(materialize(['x', 'y', 'z']::Array(String)), -2);

SELECT '-- lazily replicated arrays: the LIMIT keeps the slice above the ARRAY JOIN expansion';
-- enable_lazy_columns_replication is pinned because the test harness randomizes it and only its
-- enabled form hands a lazily replicated array to the function; max_threads,
-- enable_parallel_replicas and compile_expressions are pinned for the same reasons as in
-- 04628_lazy_replicated_array_slice_element. The slices do not depend on any of them, which is
-- why the query is repeated with the replication disabled.
SELECT arraySlice(a, -2) AS nullable_suffix, arraySlice(p, -2) AS plain_suffix
FROM
(
    SELECT a, p
    FROM
    (
        SELECT [1, NULL, 3, number]::Array(Nullable(UInt8)) AS a, [5, 6, number]::Array(UInt8) AS p, [10, 20] AS r
        FROM numbers(2)
    ) ARRAY JOIN r AS x
    LIMIT 100
)
ORDER BY ALL
SETTINGS enable_lazy_columns_replication = 1, max_threads = 1, enable_parallel_replicas = 0, compile_expressions = 0;
SELECT arraySlice(a, -2) AS nullable_suffix, arraySlice(p, -2) AS plain_suffix
FROM
(
    SELECT a, p
    FROM
    (
        SELECT [1, NULL, 3, number]::Array(Nullable(UInt8)) AS a, [5, 6, number]::Array(UInt8) AS p, [10, 20] AS r
        FROM numbers(2)
    ) ARRAY JOIN r AS x
    LIMIT 100
)
ORDER BY ALL
SETTINGS enable_lazy_columns_replication = 0, max_threads = 1, enable_parallel_replicas = 0, compile_expressions = 0;
