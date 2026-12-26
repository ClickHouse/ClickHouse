-- Lower and upper bounds with duplicates, below the minimum, and above the maximum.
SELECT lowerBoundAssumeSorted([1, 3, 3, 5], [0, 3, 6]), upperBoundAssumeSorted([1, 3, 3, 5], [0, 3, 6]);

-- Equality with the lambda for elements and needles of the same type: scalar needles, sorted needles (galloping),
-- unsorted needles (binary search), for numbers and for `String`.
WITH arraySort(arrayMap(i -> intHash32(i * 7 + number) % 50, range(number % 30))) AS arr,
    arrayMap(i -> intHash32(i * 13 + number) % 60, range(number % 20)) AS needles,
    arraySort(arrayMap(e -> toString(e), arr)) AS arr_s,
    arraySort(arrayMap(e -> toString(e), needles)) AS needles_s
SELECT
    countIf(lowerBoundAssumeSorted(arr, needles[1]) != arrayCount(e -> e < needles[1], arr)),
    countIf(upperBoundAssumeSorted(arr, arraySort(needles)) != arrayMap(y -> arrayCount(e -> e <= y, arr), arraySort(needles))),
    countIf(lowerBoundAssumeSorted(arr, needles) != arrayMap(y -> arrayCount(e -> e < y, arr), needles)),
    countIf(upperBoundAssumeSorted(arr_s, needles_s) != arrayMap(y -> arrayCount(e -> e <= y, arr_s), needles_s))
FROM numbers(1000);

-- Equality with the lambda for elements and needles of different types, compared by `less` and `lessOrEquals`:
-- integers with fractions, unsigned integers with negative numbers, `FixedString` with `String`.
WITH arraySort(arrayMap(i -> toInt64(intHash32(i * 7 + number) % 50), range(number % 30))) AS arr,
    arrayMap(i -> (intHash32(i * 13 + number) % 60) / 4 - 2, range(number % 10)) AS needles,
    arraySort(arrayMap(i -> toFixedString(substring(unhex('0061ff62'), 1 + intHash32(i * 7 + number) % 4, intHash32(i + number) % 3), 3), range(number % 12))) AS arr_fs,
    arrayMap(i -> substring(unhex('0061ff6200'), 1 + intHash32(i * 13 + number) % 5, intHash32(i * 3 + number) % 4), range(number % 8)) AS needles_s
SELECT
    countIf(lowerBoundAssumeSorted(arr, needles) != arrayMap(y -> arrayCount(e -> e < y, arr), needles)),
    countIf(upperBoundAssumeSorted(arrayMap(e -> toUInt64(e), arr), toInt8(needles[1])) != arrayCount(e -> e <= toInt8(needles[1]), arrayMap(e -> toUInt64(e), arr))),
    countIf(lowerBoundAssumeSorted(arr_fs, needles_s) != arrayMap(y -> arrayCount(e -> e < y, arr_fs), needles_s))
FROM numbers(1000);

-- A constant array with a column of needles, and a constant array of needles with a column of arrays.
SELECT groupArray(lowerBoundAssumeSorted([10, 20, 20, 30]::Array(UInt64), number * 10)), groupArray(upperBoundAssumeSorted(range(number), [0, 2]::Array(UInt64)))
FROM numbers(4);

-- A comparison with NULL or NaN is not true, for elements and for needles.
SELECT lowerBoundAssumeSorted([1, 2, NULL], NULL), upperBoundAssumeSorted([1, 2, NULL], 5), upperBoundAssumeSorted(arraySort([nan, 2., 1.]), [inf, nan]);

-- `Nullable` columns without NULLs, which can have no null map.
SELECT lowerBoundAssumeSorted(CAST(materialize([1, 2, 3]) AS Array(Nullable(UInt8))), toNullable(materialize(2))),
    upperBoundAssumeSorted(CAST(materialize([1, 2, 3]) AS Array(Nullable(UInt8))), materialize([toNullable(2), 3]));

-- A constant needle is compared as a constant, which converts a string to the type of the elements, and `Variant` elements.
SELECT lowerBoundAssumeSorted([toDate('2020-01-01'), toDate('2020-01-03')], '2020-01-02'), lowerBoundAssumeSorted(arraySort(CAST([1, 2, 3], 'Array(Variant(UInt8, String))')), 2);

-- The result for constant arguments is constant, and needles keep their values: of the same type as `Bool` elements,
-- and decimals of a smaller scale.
SELECT isConstant(lowerBoundAssumeSorted([1, 2, 3], 2)), lowerBoundAssumeSorted([false, true, true], toLowCardinality(5::UInt8)),
    lowerBoundAssumeSorted([toDecimal32(1, 4)], toDecimal32(9999999.99, 2));

-- A `LowCardinality` needle is not searched on its dictionary.
SELECT lowerBoundAssumeSorted(CAST(['a', 'b'], 'Array(Enum8(\'a\' = 1, \'b\' = 2))'), toLowCardinality(materialize('b'))), toTypeName(lowerBoundAssumeSorted([1, 2, 3], toLowCardinality(2)));

-- The needle is an element or an array of elements, by depth, and NULL is an element.
SELECT lowerBoundAssumeSorted([[1], [1, 2], [3]], [1, 2]), lowerBoundAssumeSorted([[1], [1, 2], [3]], [[1, 2], [3]]), lowerBoundAssumeSorted([[1]], NULL);
SELECT lowerBoundAssumeSorted([1, 2], [[1]]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT lowerBoundAssumeSorted([1, 2], 'a'); -- { serverError TYPE_MISMATCH }
