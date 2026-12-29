-- The first and last values of a moving frame can be in different input blocks.
SELECT
    number,
    first_value(number) OVER w,
    last_value(toInt32(number) - 3) OVER w,
    any(toDecimal64(number, 2)) OVER w,
    anyLast(toFloat64(number)) OVER w,
    any(nullIf(number % 3, 0)) OVER w,
    anyLastIf(number, number % 2 = 0) OVER w
FROM numbers(12)
WINDOW w AS (PARTITION BY intDiv(number, 7) ORDER BY number ROWS BETWEEN 1 FOLLOWING AND 4 FOLLOWING)
ORDER BY number
SETTINGS max_block_size = 2;

-- An empty frame, followed by frames that each repeat for a whole peer group.
SELECT
    number,
    first_value(intDiv(number, 3)) OVER w,
    last_value(intDiv(number, 3)) OVER w
FROM numbers(13)
WINDOW w AS (ORDER BY intDiv(number, 3) GROUPS BETWEEN 2 PRECEDING AND 1 PRECEDING)
ORDER BY number
SETTINGS max_block_size = 2;

-- An unbounded start: `last_value` reads the frame end directly, `first_value` keeps the first row.
SELECT
    number,
    first_value(number) OVER w,
    last_value(number) OVER w,
    anyLast(toFloat32(number)) OVER w
FROM numbers(10)
WINDOW w AS (PARTITION BY intDiv(number, 6) ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
ORDER BY number
SETTINGS max_block_size = 2;
