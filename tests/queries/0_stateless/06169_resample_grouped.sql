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
