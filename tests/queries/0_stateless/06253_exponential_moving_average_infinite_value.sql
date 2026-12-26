-- The scale of a value more than about 1074 half-decays older than the latest time rounds to 0.
SELECT 1000, exponentialMovingAverage(1)(v, t) FROM VALUES('t Float64, v Float64', (0, inf), (1000, 5));
SELECT 1100, exponentialMovingAverage(1)(v, t) FROM VALUES('t Float64, v Float64', (0, inf), (1100, 5));
SELECT exponentialMovingAverage(1)(v, t) FROM VALUES('t Float64, v Float64', (1100, 5), (0, inf));
SELECT exponentialMovingAverage(1)(v, t) FROM VALUES('t Float64, v Float64', (0, -inf), (1100, 5));
SELECT exponentialMovingAverage(10)(v, t) FROM VALUES('t UInt32, v Float32', (0, inf), (11000, 5));
SELECT exponentialMovingAverageMerge(1)(s) FROM
(
    SELECT exponentialMovingAverageState(1)(v, t) AS s FROM VALUES('t Float64, v Float64', (0, inf))
    UNION ALL
    SELECT exponentialMovingAverageState(1)(v, t) FROM VALUES('t Float64, v Float64', (1100, 5))
);
SELECT t, exponentialMovingAverage(1)(v, t) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM VALUES('t Float64, v Float64', (0, inf), (1100, 5)) ORDER BY t;
-- A thread state holding the infinite value is merged across a large time difference.
SELECT exponentialMovingAverage(1)(if(number = 0, inf, 1), number) FROM numbers_mt(100000) SETTINGS max_threads = 4, max_block_size = 1000;
-- A finite value whose scale rounds to 0 still contributes 0.
SELECT exponentialMovingAverage(1)(v, t) FROM VALUES('t Float64, v Float64', (0, 1e300), (1100, 5));
