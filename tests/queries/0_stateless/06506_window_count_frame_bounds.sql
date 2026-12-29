-- The last frame of each partition is empty. Only plain counts can use the frame length.
SELECT
    number,
    count() OVER w,
    count(number) OVER w,
    count(nullIf(number % 2, 0)) OVER w,
    countIf(number % 2 = 0) OVER w,
    finalizeAggregation(countState() OVER w)
FROM numbers(9)
WINDOW w AS (PARTITION BY intDiv(number, 5) ORDER BY number ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING)
ORDER BY number
SETTINGS max_block_size = 2;

-- Repeated bounds and peer groups spanning several blocks.
SELECT
    number,
    count() OVER (ORDER BY intDiv(number, 3) RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
    count() OVER (ORDER BY intDiv(number, 3) GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
FROM numbers(10)
ORDER BY number
SETTINGS max_block_size = 2;
