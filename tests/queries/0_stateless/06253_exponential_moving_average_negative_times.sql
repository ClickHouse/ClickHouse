-- The result depends only on the differences between the times: it must not change when every time is negative.
SELECT exponentialMovingAverage(1)(v, t) FROM VALUES('t Int32, v Float64', (-1, 10));
SELECT exponentialMovingAverage(1)(10, toFloat64(-0.5)), exponentialMovingAverage(1)(10, toDecimal32(-1, 2));
SELECT shift, exponentialMovingAverage(1)(10, toInt64(number) + shift) FROM numbers(3) ARRAY JOIN [-1000, -3, -1, 0, 1] AS shift GROUP BY shift ORDER BY shift;
SELECT exponentialMovingAverage(7)(10, dateDiff('day', toDate('2026-12-17'), d)) = exponentialMovingAverage(7)(10, dateDiff('day', toDate('2026-11-01'), d))
FROM (SELECT toDate('2026-12-17') - number - 1 AS d FROM numbers(30));
SELECT t, exponentialMovingAverage(1)(10, t) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM (SELECT -toInt64(number) - 1 AS t FROM numbers(3)) ORDER BY t;
SELECT exponentialMovingAverageMerge(1)(s) FROM (SELECT exponentialMovingAverageState(1)(10, -toInt64(number) - 1) AS s FROM numbers(3) GROUP BY number);
SELECT round(exponentialMovingAverage(1)(1, -toInt64(number) - 1), 6) FROM numbers_mt(100000) SETTINGS max_threads = 4, max_block_size = 1000;
SELECT exponentialMovingAverage(1)(10, -toInt64(number) - 1) FROM remote('127.0.0.{1,2}', numbers(3));
SELECT exponentialMovingAverage(1)(10, number) FROM numbers(0);
