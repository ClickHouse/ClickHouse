-- A group whose rows are all outside of the range must stay in the result of `GROUP BY` over a `UInt8` key
-- (the lookup table of the aggregator is filled by `addBatchLookupTable8`).
SELECT toUInt8(number % 2) AS k, countSparkbar(3, 10, 12)(number) FROM numbers(4) GROUP BY k ORDER BY k SETTINGS max_threads = 1;
SELECT toUInt8(number % 3) AS k, sumSparkbar(3, 0, 5)(number, 1) FROM numbers(9) GROUP BY k ORDER BY k SETTINGS max_threads = 1;

-- Signed keys with a negative lower bound.
SELECT countSparkbar(4, -2, 1)(toInt64(number) - 2) FROM numbers(4);
SELECT countSparkbar(4, -9223372036854775808, 9223372036854775807)(arrayJoin([-9223372036854775808, -1, 0, 9223372036854775807]::Array(Int64)));
SELECT countSparkbar(2, -5, 5)(toInt32(number) - 5) FROM numbers(11);

-- A cumulative window frame adds the rows one by one.
SELECT sum(length(s)) FROM
(
    SELECT countSparkbar(2, 0, 65535)(number) OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s
    FROM numbers(65536)
)
SETTINGS max_threads = 1, max_block_size = 65536;
SELECT number, countSparkbar(3, 0, 5)(number) OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM numbers(6);

-- Grouped aggregation with a `Nullable` key goes through the `Null` adapter; different `Variant` alternatives stay distinct.
SELECT k, sumDistinctSparkbar(4, 0, 99)(x, v)
FROM
(
    SELECT number % 3 AS k,
           if(number % 5 = 1, NULL, number) AS x,
           CAST(if(number % 7 = 0, NULL, toUInt64(number % 10)) AS Variant(UInt64)) AS v
    FROM numbers(100)
)
GROUP BY k ORDER BY k SETTINGS max_threads = 1;

SELECT k, sumDistinctSparkbar(4, 0, 99)(x, v)
FROM
(
    SELECT number % 3 AS k,
           if(number % 5 = 1, NULL, number) AS x,
           CAST(if(number % 7 = 0, NULL, toUInt64(number % 10)) AS Nullable(UInt64)) AS v
    FROM numbers(100)
)
GROUP BY k ORDER BY k SETTINGS max_threads = 1;

SELECT k, length(sumDistinctSparkbar(20, 0, 999999)(x, v))
FROM
(
    SELECT number % 10 AS k,
           if(number % 5 = 1, NULL, number) AS x,
           CAST(if(number % 3 = 0, NULL, number) AS Variant(UInt64)) AS v
    FROM numbers(1000000)
)
GROUP BY k ORDER BY k
SETTINGS max_threads = 1;

-- The `Null` adapter over an ordinary function in `GROUP BY`, with `NULL` in different arguments.
SELECT k, argMax(a, b), corr(a, b) FROM
(
    SELECT number % 3 AS k, if(number % 4 = 0, NULL, number) AS a, if(number % 5 = 0, NULL, number * 2) AS b FROM numbers(30)
)
GROUP BY k ORDER BY k;
