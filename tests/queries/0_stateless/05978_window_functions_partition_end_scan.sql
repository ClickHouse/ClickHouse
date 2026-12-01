-- Partition ends found in `beginAt` (one-row partitions), by the row-by-row test of the next 16 rows and by
-- `std::find` after them, inside a block and across block boundaries.

SELECT k, count(), countIf(rn != number % k + 1), countIf(cnt != least(k, 1000 - intDiv(number, k) * k))
FROM
(
    SELECT k, number, row_number() OVER w AS rn, count() OVER (PARTITION BY k, intDiv(number, k)) AS cnt
    FROM numbers(1000) ARRAY JOIN [1, 2, 15, 16, 17, 18, 31, 32, 33, 64, 65, 100, 1000] AS k
    WINDOW w AS (PARTITION BY k, intDiv(number, k) ORDER BY number)
)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 1;

SELECT k, count(), countIf(rn != number % k + 1), countIf(cnt != least(k, 1000 - intDiv(number, k) * k))
FROM
(
    SELECT k, number, row_number() OVER w AS rn, count() OVER (PARTITION BY k, intDiv(number, k)) AS cnt
    FROM numbers(1000) ARRAY JOIN [1, 2, 15, 16, 17, 18, 31, 32, 33, 64, 65, 100, 1000] AS k
    WINDOW w AS (PARTITION BY k, intDiv(number, k) ORDER BY number)
)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 7;

SELECT k, count(), countIf(rn != number % k + 1), countIf(cnt != least(k, 1000 - intDiv(number, k) * k))
FROM
(
    SELECT k, number, row_number() OVER w AS rn, count() OVER (PARTITION BY k, intDiv(number, k)) AS cnt
    FROM numbers(1000) ARRAY JOIN [1, 2, 15, 16, 17, 18, 31, 32, 33, 64, 65, 100, 1000] AS k
    WINDOW w AS (PARTITION BY k, intDiv(number, k) ORDER BY number)
)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 16;

SELECT k, count(), countIf(rn != number % k + 1), countIf(cnt != least(k, 1000 - intDiv(number, k) * k))
FROM
(
    SELECT k, number, row_number() OVER w AS rn, count() OVER (PARTITION BY k, intDiv(number, k)) AS cnt
    FROM numbers(1000) ARRAY JOIN [1, 2, 15, 16, 17, 18, 31, 32, 33, 64, 65, 100, 1000] AS k
    WINDOW w AS (PARTITION BY k, intDiv(number, k) ORDER BY number)
)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 17;

SELECT k, count(), countIf(rn != number % k + 1), countIf(cnt != least(k, 1000 - intDiv(number, k) * k))
FROM
(
    SELECT k, number, row_number() OVER w AS rn, count() OVER (PARTITION BY k, intDiv(number, k)) AS cnt
    FROM numbers(1000) ARRAY JOIN [1, 2, 15, 16, 17, 18, 31, 32, 33, 64, 65, 100, 1000] AS k
    WINDOW w AS (PARTITION BY k, intDiv(number, k) ORDER BY number)
)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 33;

SELECT k, count(), countIf(rn != number % k + 1), countIf(cnt != least(k, 1000 - intDiv(number, k) * k))
FROM
(
    SELECT k, number, row_number() OVER w AS rn, count() OVER (PARTITION BY k, intDiv(number, k)) AS cnt
    FROM numbers(1000) ARRAY JOIN [1, 2, 15, 16, 17, 18, 31, 32, 33, 64, 65, 100, 1000] AS k
    WINDOW w AS (PARTITION BY k, intDiv(number, k) ORDER BY number)
)
GROUP BY k ORDER BY k
SETTINGS max_block_size = 65409;

SELECT count(), countIf(c != 100000), max(rn), sum(rn)
FROM (SELECT row_number() OVER () AS rn, count() OVER () AS c FROM numbers(100000))
SETTINGS max_block_size = 17;

SELECT count(), countIf(c != 100000), max(rn), sum(rn)
FROM (SELECT row_number() OVER () AS rn, count() OVER () AS c FROM numbers(100000))
SETTINGS max_block_size = 65409;
