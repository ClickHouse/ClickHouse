-- The time differences of `DateTime64` arguments keep their sub-microsecond part: the decayed values over timestamps
-- 100 ns apart match the ones over the same differences given as numbers.

SELECT
    number,
    round(exponentialTimeDecayedSum(0.0000001)(1, toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100))
        OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS absolute_time,
    round(exponentialTimeDecayedSum(0.0000001)(1, number * 0.0000001)
        OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS relative_time
FROM numbers(3)
ORDER BY number;

SELECT
    number,
    round(exponentialTimeDecayedCount(0.0000001)(toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100))
        OVER (ORDER BY number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS count,
    round(exponentialTimeDecayedAvg(0.0000001)(number + 1, toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100))
        OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS avg,
    round(exponentialTimeDecayedMax(0.0000001)(number + 1, toDateTime64('2024-01-01 00:00:00', 9, 'UTC') - toIntervalNanosecond(number * 100))
        OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS max
FROM numbers(3)
ORDER BY number;

SELECT
    number,
    round(exponentialTimeDecayedCount(0.0000001)(number * 0.0000001)
        OVER (ORDER BY number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS count,
    round(exponentialTimeDecayedAvg(0.0000001)(number + 1, number * 0.0000001)
        OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS avg,
    round(exponentialTimeDecayedMax(0.0000001)(number + 1, -(number * 0.0000001))
        OVER (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS max
FROM numbers(3)
ORDER BY number;

-- The differences stay exact when the partition starts long before the frame.
SELECT
    id,
    round(exponentialTimeDecayedCount(0.000000001)(t)
        OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS count
FROM values('id UInt8, t DateTime64(9, \'UTC\')',
    (0, '1969-01-01 00:00:00'),
    (1, '1970-01-01 00:00:00.000000001'),
    (2, '1970-01-01 00:00:00.000000002'))
ORDER BY id;
