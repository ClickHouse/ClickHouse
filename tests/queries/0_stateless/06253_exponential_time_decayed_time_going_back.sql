-- exponentialTimeDecayedAvg when a row of the frame is more than about 709 decay lengths later than its last row:
-- the weights relative to the last row overflow (issue #142393).

SELECT 'descending time';
SELECT t, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY t DESC), 6) AS a
FROM VALUES('t Float64, v Float64', (7200, 5), (0, 3))
ORDER BY t DESC;

SELECT count(), countIf(NOT isFinite(a))
FROM
(
    SELECT exponentialTimeDecayedAvg(3600)(v, t) OVER (ORDER BY t DESC) AS a
    FROM (SELECT number * 600 AS t, number % 7 AS v FROM numbers(30 * 144))
);

SELECT 'time going back and forth';
SELECT id, round(exponentialTimeDecayedAvg(60)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS a
FROM VALUES('id UInt32, t DateTime(\'UTC\'), v Float64', (1, 46800, 5), (2, 0, 1), (3, 46800, 3))
ORDER BY id;

SELECT 'negative decay length';
SELECT t, round(exponentialTimeDecayedAvg(-10)(v, t) OVER (ORDER BY t), 6) AS a
FROM VALUES('t Float64, v Float64', (0, 5), (7200, 3))
ORDER BY t;

SELECT 'only the sum overflows';
SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7095, 3), (2, 0, 0), (3, -10, 0))
ORDER BY id;

SELECT 'infinite values and times';
SELECT id, exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 10000, inf), (2, 0, 5))
ORDER BY id;

SELECT id, exponentialTimeDecayedAvg(10)(0, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS a
FROM VALUES('id UInt32, t Float64', (1, inf), (2, 0))
ORDER BY id;

SELECT 'sliding frames';
SELECT id,
    abs(round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 6)) AS a2,
    round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 6) AS a3,
    round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), 6) AS a_shrinking
FROM VALUES('id UInt32, t Float64, v Float64', (1, 0, 1), (2, 0, 1), (3, 7800, 0), (4, 700, 1), (5, 700, 1), (6, 10, 1))
ORDER BY id;

SELECT 'compared with the exact values';
-- The exact average of the whole frame, relative to its latest time m.
SELECT shape, countIf(NOT (isFinite(a) AND abs(a - exact) <= 1e-9 * greatest(abs(a), abs(exact), 1)))
FROM
(
    SELECT shape, a, arrayMax(ts) AS m, arraySum((x, y) -> x * exp((y - m) / 10), vs, ts) / arraySum(y -> exp((y - m) / 10), ts) AS exact
    FROM
    (
        SELECT 'growing' AS shape, exponentialTimeDecayedAvg(10)(v, t) OVER w AS a, groupArray(v) OVER w AS vs, groupArray(t) OVER w AS ts
        FROM (SELECT number, toFloat64((number * 7919) % 2000 * 50) AS t, toFloat64(number % 13) - 6 AS v FROM numbers(2000))
        WINDOW w AS (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        UNION ALL
        SELECT 'descending' AS shape, exponentialTimeDecayedAvg(10)(v, t) OVER w AS a, groupArray(v) OVER w AS vs, groupArray(t) OVER w AS ts
        FROM (SELECT number, toFloat64((number * 7919) % 2000 * 50) AS t, toFloat64(number % 13) - 6 AS v FROM numbers(2000))
        WINDOW w AS (ORDER BY t DESC)
    )
)
GROUP BY shape
ORDER BY shape;
