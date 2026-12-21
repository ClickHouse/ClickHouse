-- Constant and materialized inputs, including no matches and all matches.
SELECT arrayReplace([1, 2, 1, 3], 1, 9);
SELECT arrayReplace(materialize([1, 2, 1, 3]), 1, 9);
SELECT arrayReplace([1, 2, 1, 3], materialize(1), 9);
SELECT arrayReplace([1, 2, 1, 3], 1, materialize(9));
SELECT arrayReplace([1, 2, 3], 4, 9), arrayReplace([1, 1], 1, 9);
SELECT arrayReplace(['a', '', 'a', 'b'], 'a', 'replacement');

-- Empty arrays preserve their row offsets and infer their result element type.
SELECT arrayReplace([], 1, 9), toTypeName(arrayReplace([], 1, 9));
SELECT arrayReplace(CAST([], 'Array(String)'), 'a', 'b');
SELECT arrayReplace([], NULL, NULL), toTypeName(arrayReplace([], NULL, NULL));
SELECT arr, old_value, new_value, arrayReplace(arr, old_value, new_value)
FROM values('arr Array(UInt8), old_value UInt8, new_value UInt16',
    ([1, 2, 1], 1, 300), ([], 2, 400), ([2, 3], 2, 500), ([], 0, 0), ([1], 9, 600));
SELECT number, arrayReplace([0, 1, 2], number, number + 10) FROM numbers(3);

-- NULL is a value to match or insert, rather than a NULL result for the whole array.
SELECT arrayReplace([1, NULL, 2, NULL], NULL, 9);
SELECT arrayReplace([1, NULL, 2, 1], 1, NULL);
SELECT arrayReplace([1, NULL, 2], NULL, NULL);
SELECT arrayReplace([1, 2], NULL, 9);
SELECT arrayReplace([NULL, NULL], NULL, 'x');
SELECT arrayReplace(NULL, 1, 2);
SELECT arrayReplace(arr, old_value, new_value)
FROM values('arr Array(Nullable(UInt8)), old_value Nullable(UInt8), new_value Nullable(UInt8)',
    ([1, NULL], NULL, 9), ([1, NULL], 1, NULL), ([], NULL, NULL), ([2, NULL], 9, 3));

-- Widen the result type, but compare the search value in its original type.
SELECT arrayReplace([toUInt8(1), 2], 1, toUInt16(300)), toTypeName(arrayReplace([toUInt8(1), 2], 1, toUInt16(300)));
SELECT arrayReplace([toUInt8(255)], toInt16(-1), toUInt8(0));
SELECT arrayReplace([toUInt64(18446744073709551615)], toInt64(-1), toUInt64(0));
SELECT arrayReplace([toDecimal64('1.25', 2), toDecimal64('2.50', 2)], toDecimal64('1.25', 2), toDecimal64('3.75', 2));
SELECT arrayReplace([toDate('2026-01-01'), toDate('2026-01-02')], toDate('2026-01-01'), toDate('2026-02-01'));

-- Complex elements and LowCardinality columns use the existing comparison and selection rules.
SELECT arrayReplace([[1, 2], [3], [1, 2]], [1, 2], [9]);
SELECT arrayReplace([(1, 'a'), (2, 'b'), (1, 'a')], (1, 'a'), (9, 'z'));
SELECT arrayReplace([(1, NULL), (2, 'b')], (1, NULL), (9, 'z'));
SELECT arrayReplace(CAST(['a', 'b', 'a'], 'Array(LowCardinality(String))'), 'a', 'c');
SELECT arrayReplace(['a', 'b', 'a'], toLowCardinality('a'), toLowCardinality('c'));

-- Exercise multiple blocks and independently verify the per-row result and array length.
SELECT countIf(result != expected), countIf(length(result) != length(arr))
FROM
(
    SELECT range(number % 7) AS arr, number % 4 AS old_value, number + 10 AS new_value,
        arrayReplace(arr, old_value, new_value) AS result,
        arrayMap(x -> if(isNotDistinctFrom(x, old_value), new_value, x), arr) AS expected
    FROM numbers(100)
)
SETTINGS max_block_size = 3;

SELECT arrayReplace([1, 2], 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT arrayReplace([1, 2], 1, 3, 4); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT arrayReplace(1, 1, 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReplace([1, 2], 'x', 3); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT arrayReplace([1, 2], 1, 'x'); -- { serverError NO_COMMON_TYPE }
