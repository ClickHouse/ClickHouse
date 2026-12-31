-- The running total wraps in both directions as rows enter and leave the frame.
SELECT
    i,
    sum(x) OVER w,
    avg(x) OVER w,
    sum(toUInt64(x)) OVER w,
    avg(toUInt64(x)) OVER w
FROM values('i UInt8, x Int64', (1, 9223372036854775807), (2, 1), (3, 5), (4, -9223372036854775808), (5, -2), (6, 3))
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY i
SETTINGS max_block_size = 2;

-- Empty frames, disjoint frames and a partition boundary inside a block.
SELECT
    number,
    sum(toInt8(number) - 4) OVER w,
    avg(toInt8(number) - 4) OVER w,
    sum(number) OVER (PARTITION BY intDiv(number, 5) ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
FROM numbers(11)
WINDOW w AS (PARTITION BY intDiv(number, 5) ORDER BY number ROWS BETWEEN 2 FOLLOWING AND 2 FOLLOWING)
ORDER BY number
SETTINGS max_block_size = 3;

-- Both ends move by several rows at a time, across block boundaries.
SELECT
    number,
    sum(toUInt16(number)) OVER w,
    avg(toInt32(number)) OVER w
FROM numbers(13)
WINDOW w AS (ORDER BY intDiv(number, 3) RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
ORDER BY number
SETTINGS max_block_size = 2;
