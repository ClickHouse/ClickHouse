-- exponentialTimeDecayedAvg and exponentialTimeDecayedCount when the time goes back in the window order by more than
-- about 709 decay lengths: the weights relative to the last row of the frame overflow (issue #142393).

SELECT 'descending time';
SELECT t, v, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a, exponentialTimeDecayedCount(10)(t) OVER w AS c
FROM VALUES('t Float64, v Float64', (7200, 5), (0, 3))
WINDOW w AS (ORDER BY t DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY t DESC;

SELECT t, v, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY t DESC), 6) AS a
FROM VALUES('t Float64, v Float64', (7200, 5), (0, 3))
ORDER BY t DESC;

SELECT count(), countIf(isNaN(a)), countIf(NOT isFinite(a))
FROM
(
    SELECT exponentialTimeDecayedAvg(3600)(v, t) OVER (ORDER BY t DESC) AS a
    FROM (SELECT number * 600 AS t, number % 7 AS v FROM numbers(30 * 144))
);

SELECT 'time going back and forth';
SELECT id, exponentialTimeDecayedCount(60)(t) OVER w AS c, round(exponentialTimeDecayedAvg(60)(v, t) OVER w, 6) AS a
FROM
(
    SELECT number + 1 AS id, toDateTime('2026-01-01 00:00:00', 'UTC') + [46800, 0, 46800][id] AS t, [5, 1, 3][id] AS v
    FROM numbers(3)
)
WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY id;

SELECT id, exponentialTimeDecayedCount(60)(t) OVER w AS c, round(exponentialTimeDecayedAvg(60)(v, t) OVER w, 6) AS a
FROM
(
    SELECT number + 1 AS id, toDateTime('2026-01-01 00:00:00', 'UTC') + [46800, 0, 46800][id] AS t, [5, 1, 3][id] AS v
    FROM numbers(3)
)
WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY id
SETTINGS max_block_size = 1;

SELECT 'infinite and large values';
SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 10000, inf), (2, 0, 5))
ORDER BY id;

SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7000, 1), (2, -500, inf), (3, 0, 1))
ORDER BY id;

SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7090, 3), (2, 0, 0), (3, -10, 0))
ORDER BY id;

SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7097, 0.1), (2, 7097, 0.1), (3, 0, 1))
ORDER BY id;

SELECT id, exponentialTimeDecayedAvg(10)(0, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS a
FROM VALUES('id UInt32, t Float64', (1, inf), (2, 0))
ORDER BY id;

SELECT 'first frame with a later row';
SELECT t, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a, exponentialTimeDecayedCount(10)(t) OVER w AS c
FROM VALUES('t Float64, v Float64', (7200, 5), (7100, 1), (0, 3))
WINDOW w AS (ORDER BY t DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
ORDER BY t DESC;

SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a, exponentialTimeDecayedCount(10)(t) OVER w AS c
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7200, 5), (2, 0, 3), (3, 7200, 1))
WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING)
ORDER BY id;

SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7095, 3), (2, 0, 0), (3, -10, 0))
ORDER BY id;

SELECT 'growing frame adding several rows';
SELECT k, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a, exponentialTimeDecayedCount(10)(t) OVER w AS c
FROM VALUES('k Int32, t Float64, v Float64', (0, 0, 3), (10, 7800, 5), (11, 0, 3), (13, 7800, 5))
WINDOW w AS (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING)
ORDER BY k;

SELECT 'negative decay length';
SELECT t, round(exponentialTimeDecayedAvg(-10)(v, t) OVER w, 6) AS a, exponentialTimeDecayedCount(-10)(t) OVER w AS c
FROM VALUES('t Float64, v Float64', (0, 5), (7200, 3))
WINDOW w AS (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY t;

SELECT 'sliding frame, growing step';
SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a, exponentialTimeDecayedCount(10)(t) OVER w AS c
FROM VALUES('id UInt32, t Float64, v Float64', (1, 7200, 5), (2, 100, 3))
WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY id;

SELECT 'sliding frame, first row leaving';
SELECT p, id, round(c, 6), a
FROM
(
    SELECT p, id, exponentialTimeDecayedCount(10)(t) OVER w AS c, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a
    FROM VALUES('p UInt8, id UInt32, t Float64, v Float64',
        (1, 1, 365, 0), (1, 2, 0, 1), (1, 3, 0, 3), (1, 4, 0, 3), (1, 5, 0, 3))
    WINDOW w AS (PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
)
WHERE id > 2
ORDER BY p, id;

SELECT id, abs(round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 6)) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 10, 1), (2, 360, 1), (3, 10, 1), (4, 7800, 0), (5, 100, 1))
ORDER BY id;

SELECT 'sliding frame, zero values';
SELECT id, a1, a2
FROM
(
    SELECT id,
        exponentialTimeDecayedAvg(10)(0, t) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS a1,
        exponentialTimeDecayedAvg(10)(0, t) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS a2
    FROM VALUES('id UInt32, t Float64', (1, 0), (2, 0), (3, 7800), (4, 7000), (5, 0), (6, 0))
)
WHERE id > 4
ORDER BY id;

SELECT 'rows leaving after an overflow';
SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 0, 1), (2, 0, 1), (3, 7800, 0), (4, 700, 1), (5, 700, 1), (6, 700, 1))
ORDER BY id;

SELECT id, round(exponentialTimeDecayedAvg(10)(v, t) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), 6) AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 0, 1), (2, 0, 1), (3, 7800, 0), (4, 700, 1), (5, 700, 1), (6, 700, 1))
ORDER BY id
LIMIT 3;

SELECT 'compared with the exact values';
-- Exact values from the whole frame, relative to its latest time m.
SELECT
    countIf(NOT (c = exact_c OR (isFinite(c) AND isFinite(exact_c) AND abs(c - exact_c) <= 1e-9 * greatest(abs(c), abs(exact_c))))),
    countIf(NOT (a = exact_a OR (isFinite(a) AND isFinite(exact_a) AND abs(a - exact_a) <= 1e-9 * greatest(abs(a), abs(exact_a)))))
FROM
(
    SELECT
        c, a,
        arrayMax(ts) AS m,
        arraySum(y -> exp((y - m) / 10), ts) AS c_m,
        arraySum((x, y) -> x * exp((y - m) / 10), vs, ts) / c_m AS exact_a,
        c_m * exp((m - t) / 10) AS exact_c
    FROM
    (
        SELECT
            t,
            exponentialTimeDecayedCount(10)(t) OVER w AS c,
            exponentialTimeDecayedAvg(10)(v, t) OVER w AS a,
            groupArray(v) OVER w AS vs,
            groupArray(t) OVER w AS ts
        FROM (SELECT number, toFloat64((number * 7919) % 2000 * 50) AS t, toFloat64(number % 13) - 6 AS v FROM numbers(2000))
        WINDOW w AS (ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
);

SELECT
    countIf(NOT (c = exact_c OR (isFinite(c) AND isFinite(exact_c) AND abs(c - exact_c) <= 1e-9 * greatest(abs(c), abs(exact_c))))),
    countIf(NOT (a = exact_a OR (isFinite(a) AND isFinite(exact_a) AND abs(a - exact_a) <= 1e-9 * greatest(abs(a), abs(exact_a)))))
FROM
(
    SELECT
        c, a,
        arrayMax(ts) AS m,
        arraySum(y -> exp((y - m) / 10), ts) AS c_m,
        arraySum((x, y) -> x * exp((y - m) / 10), vs, ts) / c_m AS exact_a,
        c_m * exp((m - t) / 10) AS exact_c
    FROM
    (
        SELECT
            t,
            exponentialTimeDecayedCount(10)(t) OVER w AS c,
            exponentialTimeDecayedAvg(10)(v, t) OVER w AS a,
            groupArray(v) OVER w AS vs,
            groupArray(t) OVER w AS ts
        FROM (SELECT number, toFloat64((number * 7919) % 2000 * 50) AS t, toFloat64(number % 13) - 6 AS v FROM numbers(2000))
        WINDOW w AS (ORDER BY t DESC)
    )
);
