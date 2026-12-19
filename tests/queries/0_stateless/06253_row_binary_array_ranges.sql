-- `RowBinary` of arrays: empty, one and several elements, at nonzero offsets into the nested column.
SELECT hex(formatRowNoNewline('RowBinary', a)) FROM (SELECT arrayMap(x -> repeat('s', x), range(number % 4)) AS a FROM numbers(8)) ORDER BY ALL;
SELECT hex(formatRowNoNewline('RowBinary', a)) FROM (SELECT arrayMap(x -> toUInt16(x + number), range(number % 4)) AS a FROM numbers(8)) ORDER BY ALL;
SELECT hex(formatRowNoNewline('RowBinary', a, b)) FROM (SELECT arrayMap(x -> toDate(x + number), range(number % 3)) AS a, arrayMap(x -> toLowCardinality(toString(x + number)), range(number % 3)) AS b FROM numbers(6)) ORDER BY ALL;
SELECT hex(formatRowNoNewline('RowBinary', a)) FROM (SELECT arrayMap(x -> if(x % 2 = 0, NULL, toInt32(x - 2)), range(number % 4)) AS a FROM numbers(6)) ORDER BY ALL;

SELECT hex(arrayStringConcat(groupArray(formatRowNoNewline('RowBinary', a, s)))) FROM
(
    SELECT * FROM values('a Array(String), s String', ([], 'x'), (['a'], 'y'), (['bc', 'def'], 'z'), ([], ''), (['g', 'hi', 'jkl'], 'w'))
);

-- The arrays of the shared variant of `Dynamic` are written in the same format.
SELECT dynamicType(d), isDynamicElementInSharedData(d), hex(formatRowNoNewline('RowBinary', d)) FROM
(
    SELECT multiIf(number % 3 = 0, range(number % 5)::Dynamic(max_types = 1), number % 3 = 1, arrayMap(x -> toString(x), range(number % 5))::Dynamic(max_types = 1), toFloat64(number)::Dynamic(max_types = 1)) AS d FROM numbers(9)
) ORDER BY ALL;

-- The size limit is checked for every string of the array.
SELECT formatRowNoNewline('RowBinary', ['ok', 'abc']) SETTINGS format_binary_max_string_size = 2; -- { serverError TOO_LARGE_STRING_SIZE }
SELECT length(formatRowNoNewline('RowBinary', ['ok', 'ab'])) SETTINGS format_binary_max_string_size = 2;
