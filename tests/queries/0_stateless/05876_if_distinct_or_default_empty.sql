-- https://github.com/ClickHouse/ClickHouse/pull/134387#discussion_r4846535528
SELECT avgIfDistinctOrDefault(number, number > 100), avgDistinctIfOrDefault(number, number > 100)
FROM numbers(10);

SELECT avgIfDistinctOrDefault(x, cond), avgDistinctIfOrDefault(x, cond)
FROM values('x UInt64, cond UInt8', (10, 1), (10, 1), (20, 1), (90, 0));

SELECT avgIfDistinctOrDefault(number, 1), avgDistinctIfOrDefault(number, 1)
FROM numbers(0);

-- Small-key and general grouped aggregation.
SELECT toUInt8(number % 3) AS k,
    avgIfDistinctOrDefault(number, number % 3 = 0), avgDistinctIfOrDefault(number, number % 3 = 0)
FROM numbers(10) GROUP BY k ORDER BY k;

SELECT number % 3 AS k,
    avgIfDistinctOrDefault(number, number % 3 = 0), avgDistinctIfOrDefault(number, number % 3 = 0)
FROM numbers(10) GROUP BY k ORDER BY k;

SELECT
    avgIfDistinctOrDefault(toNullable(number), number > 100),
    avgDistinctIfOrDefault(toNullable(number), number > 100),
    avgIfDistinctOrDefault(number, if(number % 2 = 0, NULL, number > 100)),
    avgDistinctIfOrDefault(number, if(number % 2 = 0, NULL, number > 100))
FROM numbers(10);

SELECT avgIfDistinctOrDefault(CAST(NULL AS Nullable(UInt64)), 1),
    avgDistinctIfOrDefault(CAST(NULL AS Nullable(UInt64)), 1)
FROM numbers(10);

SELECT DISTINCT
    avgIfDistinctOrDefault(number, number > 100) OVER (),
    avgDistinctIfOrDefault(number, number > 100) OVER (),
    avgIfDistinctOrDefault(number, number % 2 = 0) OVER (),
    avgDistinctIfOrDefault(number, number % 2 = 0) OVER ()
FROM numbers(10);

SELECT arrayReduce('avgIfDistinctOrDefault', [1, 2, 3], [0, 0, 0]),
    arrayReduce('avgDistinctIfOrDefault', [1, 2, 3], [0, 0, 0]);

SELECT avgIfDistinctOrDefaultIf(number, number % 2 = 0, number % 2 = 1),
    avgDistinctIfOrDefaultIf(number, number % 2 = 0, number % 2 = 1)
FROM numbers(10);

SELECT avgIfDistinctOrDefaultMerge(s1), avgDistinctIfOrDefaultMerge(s2)
FROM
(
    SELECT avgIfDistinctOrDefaultState(number, number > 100) AS s1,
        avgDistinctIfOrDefaultState(number, number > 100) AS s2
    FROM numbers(10) GROUP BY number % 3
);

SELECT avgIfDistinctOrDefaultMerge(s1), avgDistinctIfOrDefaultMerge(s2)
FROM
(
    SELECT avgIfDistinctOrDefaultState(number % 5, number % 2 = 0) AS s1,
        avgDistinctIfOrDefaultState(number % 5, number % 2 = 0) AS s2
    FROM numbers(20) GROUP BY number % 3
);

-- Every nested `-If` must accept a row, even across several `-Distinct` wrappers.
SELECT avgIfDistinctIfOrDefault(number, number > 100, 1),
    avgIfDistinctIfDistinctOrDefault(number, number > 100, 1),
    avgIfDistinctIfDistinctOrDefault(number, number % 2 = 0, number < 5)
FROM numbers(10);

-- Conditions are true for any nonzero `UInt8`, so combine them logically.
SELECT avgIfDistinctIfOrDefault(number, toUInt8(2), toUInt8(1)),
    avgIfDistinctIfDistinctOrDefault(number, toUInt8(2), toUInt8(1))
FROM numbers(10);

-- `IfDistinct` deduplicates pairs; it must not be rewritten into `DistinctIf`.
SELECT round(avgIfDistinctOrDefault(x, cond), 3), avgDistinctIfOrDefault(x, cond)
FROM values('x UInt64, cond UInt8', (10, 1), (10, 2), (20, 1));

SELECT isNaN(avgIfDistinctOrDefault(toFloat64('nan'), 1)),
    isNaN(avgDistinctIfOrDefault(toFloat64('nan'), 1)),
    avgIfDistinctOrDefault(toFloat64('nan'), 0), avgDistinctIfOrDefault(toFloat64('nan'), 0);

SELECT avgIfDistinctOrNull(number, number > 100), avgDistinctIfOrNull(number, number > 100)
FROM numbers(10);
