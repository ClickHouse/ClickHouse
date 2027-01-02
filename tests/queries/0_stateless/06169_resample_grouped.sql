-- A missing bucket and a sum of zero must give different results.
SELECT
    number % 3 AS g,
    sumOrNullResample(-1, 3, 1)(nullIf(toInt64(number) - 6, 2), toInt16(number % 5) - 2),
    countOrNullResample(1, 4, 1)(toUInt8(number % 5)),
    sumResample(0, 4, 1)(toDecimal128(number, 2), toInt16(number % 5)),
    uniqExactOrNullResample(0, 4, 1)(tuple(toString(number % 3)), toInt16(number % 5))
FROM numbers(12)
GROUP BY g
ORDER BY g
SETTINGS max_block_size = 5, max_threads = 1;

-- Merge partial states across blocks, including buckets that contain only null values.
SELECT g, sumOrNullMergeForEach(states)
FROM
(
    SELECT
        number % 2 AS g,
        sumOrNullStateResample(0, 4, 1)(nullIf(number % 4, 2), toInt16(number % 4)) AS states
    FROM numbers(32)
    GROUP BY g, intDiv(number, 8)
)
GROUP BY g
ORDER BY g;

-- Check the filter, both ends of a signed range, and a partial last interval.
SELECT
    sumOrNullResampleIf(-2, 2, 1)(toFloat64(number), toInt16(number) - 3, number != 3),
    sumResample(-2, 3, 2)(number, toInt32(number) - 3)
FROM numbers(8);

-- Merge arrays of sums. A zero sum and an empty bucket have different presence flags.
SELECT g, sumOrNullResampleMerge(0, 6, 1)(s), countOrNullResampleMerge(0, 6, 1)(c)
FROM
(
    SELECT
        number % 2 AS g,
        sumOrNullResampleState(0, 6, 1)(nullIf(toDecimal128(if(number % 5 = 0, 0, number % 3), 2), 1), toInt16(number % 5)) AS s,
        countOrNullResampleState(0, 6, 1)(toInt16(number % 5)) AS c
    FROM numbers(48)
    GROUP BY g, intDiv(number, 8)
)
GROUP BY g
ORDER BY g;

-- An empty string is a value. Only a bucket with no rows should give NULL.
SELECT
    number % 2 AS g,
    minOrNullResample(0, 5, 1)(if(number = 0, '', toString(number)), toInt16(number % 4)),
    avgOrNullResample(0, 5, 1)(number, toInt16(number % 4)),
    sumOrNullResample(0, 5, 1)(number, nullIf(toInt16(number % 4), 2))
FROM numbers(8)
GROUP BY g
ORDER BY g;

-- The first gap follows a dense prefix. The final block ends with a partial mask.
WITH toInt16(if(number % 65536 < 65 OR number % 7 = 0, number % 4, 5)) AS k
SELECT
    number % 2 AS g,
    maxOrNullResample(0, 5, 1)(number, k),
    uniqExactOrNullResample(0, 5, 1)(tuple(number), k),
    arrayMap(x -> arraySlice(x, 16, 3), groupArrayResample(0, 5, 1)(number, k))
FROM numbers(65794)
GROUP BY g
ORDER BY g
SETTINGS max_threads = 1, max_block_size = 65536;
