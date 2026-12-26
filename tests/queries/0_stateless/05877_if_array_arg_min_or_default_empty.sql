-- `Array` must track admitted elements, including empty and nullable condition arrays.
SELECT avgIfArrayOrDefault([1, 2, 3], [0, 0, 0]), avgIfArrayOrNull([1, 2, 3], [0, 0, 0]);
SELECT avgIfArrayOrDefault([]::Array(UInt64), []::Array(UInt8)), avgIfArrayOrNull([]::Array(UInt64), []::Array(UInt8));
SELECT avgIfArrayOrDefault([10, 20, 30], [0, 2, 1]), avgIfArrayOrNull([10, 20, 30], [0, 2, 1]);
SELECT avgIfArrayOrDefault([1, 2], [NULL, NULL]::Array(Nullable(UInt8))),
       avgIfArrayOrNull([1, 2], [NULL, NULL]::Array(Nullable(UInt8)));
SELECT avgIfDistinctArrayOrDefault([10, 10, 20], [0, 1, 1]),
       avgIfDistinctArrayOrNull([10, 10, 20], [0, 1, 1]);
SELECT toUInt8(number % 2) AS k,
       avgIfArrayOrDefault([number], [number % 2 = 1]), avgIfArrayOrNull([number], [number % 2 = 1])
FROM numbers(6) GROUP BY k ORDER BY k;
SELECT avgIfArrayOrDefaultIf([1, 2], [1, 1], 0), avgIfArrayOrNullIf([1, 2], [1, 1], 0);

-- `ArgMin`/`ArgMax` admit only values at the selected key, even if a previous key admitted input.
SELECT avgIfArgMinOrDefault(number, number > 100, number), avgIfArgMinOrNull(number, number > 100, number),
       avgIfArgMaxOrDefault(number, number > 100, number), avgIfArgMaxOrNull(number, number > 100, number)
FROM numbers(10);
SELECT avgIfArgMinOrDefault(number, number > 0, 9 - number), avgIfArgMinOrNull(number, number > 0, 9 - number),
       avgIfArgMaxOrDefault(number, number < 9, number), avgIfArgMaxOrNull(number, number < 9, number)
FROM numbers(10) SETTINGS max_threads = 1;
SELECT avgIfArgMinOrDefault(number, number < 9, 9 - number), avgIfArgMinOrNull(number, number < 9, 9 - number),
       avgIfArgMaxOrDefault(number, number > 0, number), avgIfArgMaxOrNull(number, number > 0, number)
FROM numbers(10) SETTINGS max_threads = 1;
SELECT avgIfArgMinOrDefault(number, number % 2 = 1, 0), avgIfArgMinOrNull(number, number % 2 = 1, 0)
FROM numbers(10);
SELECT avgIfArgMinArrayOrDefault([10, 20, 30], [1, 1, 0], [3, 2, 1]),
       avgIfArgMinArrayOrNull([10, 20, 30], [1, 1, 0], [3, 2, 1]);
SELECT avgIfArrayArgMinOrDefault([10, 20], [0, 0], number),
       avgIfArrayArgMinOrNull([10, 20], [0, 0], number)
FROM numbers(3);

-- State merges must replace the presence byte with the winning key's admission, and combine ties.
SELECT avgIfArgMinOrDefaultMerge(d), avgIfArgMinOrNullMerge(n)
FROM
(
    SELECT avgIfArgMinOrDefaultState(number, number < 9, 9 - number) AS d,
           avgIfArgMinOrNullState(number, number < 9, 9 - number) AS n
    FROM numbers(10) GROUP BY number % 3
);
SELECT avgIfArgMaxOrDefaultMerge(d), avgIfArgMaxOrNullMerge(n)
FROM
(
    SELECT avgIfArgMaxOrDefaultState(number, number > 0, number) AS d,
           avgIfArgMaxOrNullState(number, number > 0, number) AS n
    FROM numbers(10) GROUP BY number % 3
);
SELECT avgIfArgMinOrDefaultMerge(d), avgIfArgMinOrNullMerge(n)
FROM
(
    SELECT avgIfArgMinOrDefaultState(number, number % 2 = 1, 0) AS d,
           avgIfArgMinOrNullState(number, number % 2 = 1, 0) AS n
    FROM numbers(10) GROUP BY number % 3
);

-- `Distinct` serializes only its input history: rebuild admission while replaying that history.
CREATE TABLE if_arg_min_states ENGINE = TinyLog AS
SELECT avgIfArgMinDistinctOrDefaultState(number, number < 9, 9 - number) AS d,
       avgIfArgMinDistinctOrNullState(number, number < 9, 9 - number) AS n
FROM numbers(10) GROUP BY number % 3;
SELECT avgIfArgMinDistinctOrDefaultMerge(d), avgIfArgMinDistinctOrNullMerge(n) FROM if_arg_min_states;
DROP TABLE if_arg_min_states;

-- Window updates can replace an accepted key with a rejected key.
SELECT number,
       avgIfArgMinOrDefault(number, number < 2, 3 - number) OVER (ORDER BY number ROWS UNBOUNDED PRECEDING),
       avgIfArgMinOrNull(number, number < 2, 3 - number) OVER (ORDER BY number ROWS UNBOUNDED PRECEDING)
FROM numbers(4);

-- A nullable condition still counts only accepted values; an accepted `NaN` remains a value.
SELECT avgIfArgMinOrDefault(number, toNullable(number > 100), number),
       avgIfArgMinOrNull(number, toNullable(number > 100), number)
FROM numbers(10);
SELECT isNaN(avgIfArrayOrDefault([nan], [1])), isNaN(avgIfArrayOrNull([nan], [1])),
       isNaN(avgIfArgMinOrDefault(nan, 1, 0)), isNaN(avgIfArgMinOrNull(nan, 1, 0));
