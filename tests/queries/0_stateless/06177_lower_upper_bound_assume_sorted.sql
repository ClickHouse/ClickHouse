-- Lower and upper bounds with duplicates, below the minimum, and above the maximum.
SELECT lowerBoundAssumeSorted([1, 3, 3, 5], [0, 3, 6]), upperBoundAssumeSorted([1, 3, 3, 5], [0, 3, 6]);

-- Equality with the lambda over each code path: scalar needles, sorted needles (galloping), unsorted needles (binary search),
-- for the typed comparison (numbers) and the generic one (`String`).
WITH arraySort(arrayMap(i -> intHash32(i * 7 + number) % 50, range(number % 30))) AS arr,
    arrayMap(i -> intHash32(i * 13 + number) % 60, range(number % 20)) AS needles,
    arraySort(arrayMap(e -> toString(e), arr)) AS arr_s,
    arrayMap(e -> toString(e), needles) AS needles_s
SELECT
    countIf(lowerBoundAssumeSorted(arr, needles[1]) != arrayCount(e -> e < needles[1], arr)),
    countIf(upperBoundAssumeSorted(arr, arraySort(needles)) != arrayMap(y -> arrayCount(e -> e <= y, arr), arraySort(needles))),
    countIf(lowerBoundAssumeSorted(arr, needles) != arrayMap(y -> arrayCount(e -> e < y, arr), needles)),
    countIf(upperBoundAssumeSorted(arr_s, arraySort(needles_s)) != arrayMap(y -> arrayCount(e -> e <= y, arr_s), arraySort(needles_s))),
    countIf(lowerBoundAssumeSorted(arr_s, needles_s) != arrayMap(y -> arrayCount(e -> e < y, arr_s), needles_s))
FROM numbers(1000);

-- A constant array with a column of needles, and a constant array of needles with a column of arrays.
SELECT groupArray(lowerBoundAssumeSorted([10, 20, 20, 30], number * 10)), groupArray(upperBoundAssumeSorted(range(number), [0, 2])) FROM numbers(4);

-- NaN and NULL are greater than any value, as in `arraySort`; NULL needles in an array of non-nullable elements.
SELECT lowerBoundAssumeSorted(arraySort([nan, 2., 1.]), [inf, nan]), upperBoundAssumeSorted([1, 2, NULL], NULL), upperBoundAssumeSorted([1, 2, 3], [2, NULL]);

-- The common type, and `Enum` compared by value rather than by name.
SELECT upperBoundAssumeSorted([1::UInt8, 2, 200], [-5::Int64, 1000]), lowerBoundAssumeSorted(CAST(['b', 'a'], 'Array(Enum8(\'b\' = 1, \'a\' = 2))'), 'a'), lowerBoundAssumeSorted(CAST(['b', 'a', NULL], 'Array(Nullable(Enum8(\'b\' = 1, \'a\' = 2)))'), 'a');
SELECT lowerBoundAssumeSorted(CAST([('b', 1), ('a', 1)], 'Array(Tuple(Enum8(\'b\' = 1, \'a\' = 2), UInt8))'), ('a', 1)),
    lowerBoundAssumeSorted(CAST([('a', 10), ('a', 200)], 'Array(Tuple(Enum8(\'a\' = 1), UInt8))'), ('a', 300::UInt16));
SELECT lowerBoundAssumeSorted(CAST(['a', 'b'], 'Array(Enum8(\'a\' = 1, \'b\' = 2))'), 1.5), upperBoundAssumeSorted(CAST(['a', 'b'], 'Array(Enum8(\'a\' = 1, \'b\' = 2))'), 257::UInt16);
SELECT lowerBoundAssumeSorted(CAST(['a', 'b'], 'Array(Enum8(\'a\' = 1, \'b\' = 2))'), CAST('z', 'Enum16(\'z\' = 257)')),
    lowerBoundAssumeSorted(CAST([('a', 10), ('b', 20)], 'Array(Tuple(a Enum8(\'a\' = 1, \'b\' = 2), b UInt8))'), CAST((2, 20), 'Tuple(b UInt8, a UInt8)'));

-- A `FixedString` is compared with a `String` as if padded with zero bytes, as by `less`.
SELECT lowerBoundAssumeSorted([toFixedString('a', 3)], unhex('610000')), upperBoundAssumeSorted([unhex('610000')], toFixedString('a', 3));

-- A `LowCardinality` needle is not searched on its dictionary.
SELECT lowerBoundAssumeSorted(CAST(['a', 'b'], 'Array(Enum8(\'a\' = 1, \'b\' = 2))'), toLowCardinality(materialize('b'))), toTypeName(lowerBoundAssumeSorted([1, 2, 3], toLowCardinality(2)));

-- The needle is an element or an array of elements, by depth.
SELECT lowerBoundAssumeSorted([[1], [1, 2], [3]], [1, 2]), lowerBoundAssumeSorted([[1], [1, 2], [3]], [[1, 2], [3]]);
SELECT lowerBoundAssumeSorted([1, 2], [[1]]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT lowerBoundAssumeSorted([1, 2], 'a'); -- { serverError NO_COMMON_TYPE }
SELECT lowerBoundAssumeSorted([1, 2], 2::Dynamic); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT lowerBoundAssumeSorted([tuple(1::Int16)], tuple(1::Dynamic)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
