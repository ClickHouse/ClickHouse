-- A decayed term of a zero or an infinite value is that value, also when the weight exp((t - t_last) / decay) rounds to 0 or to infinity.

-- An old infinite value: the weight exp(-700) is positive, exp(-750) rounds to 0. Both gaps must give the same results.
SELECT c, g, t, v,
    exponentialTimeDecayedSum(10)(v, t) OVER w AS s,
    exponentialTimeDecayedAvg(10)(v, t) OVER w AS a,
    exponentialTimeDecayedMax(10)(v, t) OVER w AS m,
    max(v) OVER w AS max_v
FROM VALUES('c UInt8, g Float64, t Float64, v Float64',
    (1, 7000, 0, inf), (1, 7000, 7000, 5), (1, 7500, 0, inf), (1, 7500, 7500, 5),
    (2, 7000, 0, -inf), (2, 7000, 7000, 5), (2, 7500, 0, -inf), (2, 7500, 7500, 5),
    (3, 7000, 0, -inf), (3, 7000, 7000, -inf), (3, 7500, 0, -inf), (3, 7500, 7500, -inf))
WINDOW w AS (PARTITION BY c, g ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY c, g, t;

-- A zero value whose weight overflows: the time is not monotonic in the window order (13 hours = 780 decay lengths).
SELECT id, ts, clicks,
    exponentialTimeDecayedSum(60)(clicks, ts) OVER (ORDER BY id) AS s,
    exponentialTimeDecayedAvg(60)(clicks, ts) OVER (ORDER BY id) AS a,
    exponentialTimeDecayedMax(60)(clicks, ts) OVER (ORDER BY id) AS m
FROM VALUES('id UInt32, ts DateTime, clicks UInt32', (1, '2026-01-01 13:00:00', 0), (2, '2026-01-01 00:00:00', 3))
ORDER BY id;

-- A previous total of 0 that is a rounded nonzero total, rescaled by an overflowing weight: the time goes forward, then back.
SELECT id, ts, clicks,
    exponentialTimeDecayedSum(60)(clicks, ts) OVER (ORDER BY id) AS s,
    exponentialTimeDecayedAvg(60)(clicks, ts) OVER (ORDER BY id) AS a,
    exponentialTimeDecayedMax(60)(clicks, ts) OVER (ORDER BY id) AS m
FROM VALUES('id UInt32, ts DateTime, clicks UInt32', (1, '2026-01-01 00:00:00', 5), (2, '2026-01-01 13:00:00', 0), (3, '2026-01-01 00:00:00', 3))
ORDER BY id;

-- The same, but the nonzero value enters the frame after its first row.
SELECT id, exponentialTimeDecayedSum(60)(clicks, ts) OVER (ORDER BY id) AS s
FROM VALUES('id UInt32, ts DateTime, clicks UInt32', (1, '2026-01-01 00:00:00', 0), (2, '2026-01-01 00:00:00', 5), (3, '2026-01-01 13:00:00', 0), (4, '2026-01-01 00:00:00', 3))
ORDER BY id;

-- Max on base: a nan from 0 * inf is replaced by a later term, dropping the earlier maximum.
SELECT id, round(exponentialTimeDecayedMax(10)(v, t) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS m
FROM VALUES('id UInt32, t Float64, v Float64', (1, 0, 5), (2, 10000, 0), (3, 1, 1), (4, 0, 0))
ORDER BY id;

-- The whole partition in every frame.
SELECT t, v,
    exponentialTimeDecayedSum(10)(v, t) OVER w AS s,
    exponentialTimeDecayedAvg(10)(v, t) OVER w AS a,
    exponentialTimeDecayedMax(10)(v, t) OVER w AS m
FROM VALUES('t Float64, v Float64', (0, inf), (7500, 5))
WINDOW w AS (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
ORDER BY t;

-- A sliding frame: row 3 subtracts row 1 with the weight exp(1000).
SELECT id, t, v, exponentialTimeDecayedSum(10)(v, t) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s
FROM VALUES('id UInt32, t Float64, v Float64', (1, 10000, 0), (2, 10000, 0), (3, 0, 2))
ORDER BY id;

-- A sliding frame with a nonzero total: row 3 subtracts the zero value of row 1 with the weight exp(999.9).
SELECT id, round(exponentialTimeDecayedSum(10)(v, t) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS s
FROM VALUES('id UInt32, t Float64, v Float64', (1, 10000, 0), (2, 0, 5), (3, 1, 2))
ORDER BY id;

-- Several rows enter the frame at once: row id 5 adds ids 5 and 6, and id 5 has the weight exp(1000).
SELECT id, exponentialTimeDecayedSum(10)(v, t) OVER w AS s, exponentialTimeDecayedAvg(10)(v, t) OVER w AS a
FROM VALUES('id UInt32, t Float64, v Float64', (1, 0, 1), (5, 10000, 0), (6, 0, 3))
WINDOW w AS (ORDER BY id RANGE BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING)
ORDER BY id;
