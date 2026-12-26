-- `transformAggregateFunction` in src/AggregateFunctions/Combinators/AggregateFunctionMap.cpp chooses the
-- implementation behind a `<aggregate_function>Map` combinator. Per the `Documentation` block of
-- `registerAggregateFunctionCombinatorMap` (same file), the key comes either from a single `Map` argument
-- or from an additional last argument, e.g. `sumMap(value, key)`. Three decisions of that choice are
-- asserted here, each next to the input that takes the other side of the same condition:
--   * a `Tuple` of arrays is redirected to `<nested>MappedArrays` only when the tuple is the ONLY
--     argument (AggregateFunctionMap.cpp:775-776); the two queries below pass the very same tuple of
--     arrays and differ only in the key argument next to it, so the second one must stay on the nested
--     aggregate path and return a `Map` keyed by that argument instead of a tuple of arrays;
--   * for a lone `Map` argument the key type of the map picks the specialization (:805): `String` and
--     `FixedString` share one, and a key that is neither numeric-based, nor `Decimal`, nor one of those
--     two is refused with ILLEGAL_TYPE_OF_ARGUMENT;
--   * with an explicit key argument the same choice runs on the last argument (:822), where a
--     `FixedString` key has to reach the `String` specialization as well.
-- The result type is asserted next to every value because it names the specialization that was chosen.
-- Sibling tests of the combinator: 00502_sum_map, 01280_min_map_max_map, 01852_map_combinator.

SELECT '-- Tuple of two arrays as the only argument: the mapped-arrays redirection';
-- `maxMappedArrays` reads the keys from the first array and the values from the second and merges the
-- three rows key-wise: key 3 appears with the value 1 and with the value 20 and keeps 20.
SELECT maxMap((a, b)) AS m, toTypeName(m)
FROM (SELECT ['x', 'y', 'x'][number + 1] AS k,
             [toUInt8(number + 1), toUInt8(number + 3)] AS a,
             [toUInt8(number * 10), toUInt8(number * 10 + 1)] AS b
      FROM numbers(3));

SELECT '-- the same Tuple of arrays next to a key argument: the Tuple is a value of the nested max';
-- Identical first argument, one more argument: the tuple is not redirected, so `max` aggregates the
-- whole tuple `(a, b)` per key `k`. Key 'x' sees ([1,3],[0,1]) and ([3,5],[20,21]) and keeps the larger
-- one, key 'y' sees ([2,4],[10,11]) only. The result is a `Map` keyed by `k`, not a tuple of arrays.
SELECT maxMap((a, b), k) AS m, toTypeName(m)
FROM (SELECT ['x', 'y', 'x'][number + 1] AS k,
             [toUInt8(number + 1), toUInt8(number + 3)] AS a,
             [toUInt8(number * 10), toUInt8(number * 10 + 1)] AS b
      FROM numbers(3));

SELECT '-- lone Map argument: a String key is supported, a Tuple key is not';
-- The key type of the argument is the key type of the result, and `sum` runs per key.
SELECT sumMap(map('a', 1, 'b', 2)) AS m, toTypeName(m);
-- `Tuple(UInt8, UInt8)` is neither numeric-based, nor `Decimal`, nor `String`/`FixedString`, so the
-- combinator refuses the map instead of aggregating it.
SELECT sumMap(CAST(([(1, 2)], [3]), 'Map(Tuple(UInt8, UInt8), UInt8)')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- explicit key argument of type FixedString: the String specialization';
-- Key-wise sum over the last argument: 'abc' sums 1 and 3, 'def' keeps 2. The result keeps the
-- `FixedString(3)` key type, although the keys themselves are held by the `String` specialization.
SELECT sumMap(v, toFixedString(k, 3)) AS m, toTypeName(m)
FROM (SELECT ['abc', 'def', 'abc'][number + 1] AS k, toUInt64(number + 1) AS v FROM numbers(3));
