-- exponentialTimeDecayedSum, Avg and Count over a sliding frame must not stay non-finite after a NaN or an infinity left the frame.
-- https://github.com/ClickHouse/ClickHouse/issues/142393

SELECT t, v, round(exponentialTimeDecayedSum(10)(v, t) OVER w, 6) AS s, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a
FROM VALUES('t Float64, v Float64', (1, nan), (2, 10), (3, 20))
WINDOW w AS (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY t;

SELECT t, v, round(exponentialTimeDecayedSum(10)(v, t) OVER w, 6) AS s, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a
FROM VALUES('t Float64, v Float64', (1, inf), (2, 10), (3, 20))
WINDOW w AS (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY t;

SELECT t, v, round(exponentialTimeDecayedSum(10)(v, t) OVER w, 6) AS s, round(exponentialTimeDecayedAvg(10)(v, t) OVER w, 6) AS a
FROM VALUES('t Float64, v Float64', (1, inf), (2, -inf), (3, 10), (4, 20))
WINDOW w AS (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY t;

SELECT id, t, round(exponentialTimeDecayedCount(10)(t) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS c
FROM VALUES('id UInt8, t Float64', (1, nan), (2, 1), (3, 2))
ORDER BY id;

-- Consecutive non-finite last times.
SELECT k, id, t,
    round(exponentialTimeDecayedCount(10)(t) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS c_growing,
    round(exponentialTimeDecayedCount(10)(t) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS c_sliding,
    round(exponentialTimeDecayedSum(10)(1, t) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 6) AS s_sliding
FROM VALUES('k String, id UInt8, t Float64', ('-inf', 1, -inf), ('-inf', 2, -inf), ('-inf', 3, 1), ('-inf', 4, 2), ('nan', 1, nan), ('nan', 2, nan), ('nan', 3, 1), ('nan', 4, 2))
ORDER BY k, id;

-- Growing frames whose first time is not finite.
SELECT k, id, t, round(exponentialTimeDecayedCount(10)(t) OVER w, 6) AS c, round(exponentialTimeDecayedSum(10)(1, t) OVER w, 6) AS s
FROM VALUES('k String, id UInt8, t Float64', ('-inf', 1, -inf), ('-inf', 2, 1), ('-inf', 3, 2), ('inf', 1, inf), ('inf', 2, 1), ('inf', 3, 2), ('nan', 1, nan), ('nan', 2, 1), ('nan', 3, 2))
WINDOW w AS (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY k, id;

-- Compare every frame with the same frame recomputed from groupArray, which never subtracts.
-- v: values with NaN and infinities, t: finite times. f: finite values, t2: times with NaN and infinities.
-- Partition 3 has only -inf times, so its growing frames become finite again.
DROP VIEW IF EXISTS decayed_oracle;
DROP VIEW IF EXISTS decayed_input;

CREATE VIEW decayed_input AS
SELECT
    n, p, t, v, f, t2,
    (countIf(NOT isFinite(v)) OVER u) > 0 AS had_non_finite_v,
    (countIf(NOT isFinite(t2)) OVER u) > 0 AS had_non_finite_t2
FROM
(
    SELECT
        number AS n,
        if(number >= 2000, 3, number % 3) AS p,
        toFloat64(number) AS t,
        multiIf(number % 211 = 17, nan, number % 307 = 5, inf, number % 401 = 9, -inf, toFloat64(number % 50)) AS v,
        toFloat64(number % 50) AS f,
        multiIf(number < 2000 AND number % 223 = 11, nan, number < 2000 AND number % 331 = 7, inf, number % 449 = 13, -inf, toFloat64(number)) AS t2
    FROM numbers(2400)
)
WINDOW u AS (PARTITION BY p ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);

CREATE VIEW decayed_oracle AS
SELECT
    frame,
    function,
    countIf(NOT ((isNaN(got) AND isNaN(expected)) OR got = expected OR (isFinite(got) AND isFinite(expected) AND abs(got - expected) <= 1e-9 * greatest(1, abs(expected))))) AS mismatches,
    countIf(isFinite(expected) AND had_non_finite) AS recovered,
    countIf(NOT isFinite(expected)) AS non_finite
FROM
(
    -- apply_decay keeps the value when value * decay is 0 * inf or inf * 0, as the functions do.
    WITH
        arrayMap(y -> exp((y - rows.2[-1]) / 10), rows.2) AS weights_t,
        arrayMap(y -> exp((y - rows.4[-1]) / 10), rows.4) AS weights_t2,
        (x, y) -> if(isNaN(x * y) AND NOT isNaN(x) AND NOT isNaN(y), x, x * y) AS apply_decay,
        arraySum(arrayMap(apply_decay, rows.1, weights_t)) AS sum_v_t,
        arraySum(arrayMap(apply_decay, rows.3, weights_t2)) AS sum_f_t2
    SELECT frame, check.1 AS function, check.2 AS got, check.3 AS expected, check.4 AS had_non_finite
    FROM
    (
        SELECT 'ROWS 5 PRECEDING' AS frame, had_non_finite_v, had_non_finite_t2, groupArray((v, t, f, t2)) OVER w AS rows,
            exponentialTimeDecayedSum(10)(v, t) OVER w AS sum_v, exponentialTimeDecayedAvg(10)(v, t) OVER w AS avg_v,
            exponentialTimeDecayedSum(10)(f, t2) OVER w AS sum_f, exponentialTimeDecayedAvg(10)(f, t2) OVER w AS avg_f, exponentialTimeDecayedCount(10)(t2) OVER w AS count_t2
        FROM decayed_input WINDOW w AS (PARTITION BY p ORDER BY n ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)
        UNION ALL
        SELECT 'ROWS 3 PRECEDING AND 2 FOLLOWING' AS frame, had_non_finite_v, had_non_finite_t2, groupArray((v, t, f, t2)) OVER w AS rows,
            exponentialTimeDecayedSum(10)(v, t) OVER w AS sum_v, exponentialTimeDecayedAvg(10)(v, t) OVER w AS avg_v,
            exponentialTimeDecayedSum(10)(f, t2) OVER w AS sum_f, exponentialTimeDecayedAvg(10)(f, t2) OVER w AS avg_f, exponentialTimeDecayedCount(10)(t2) OVER w AS count_t2
        FROM decayed_input WINDOW w AS (PARTITION BY p ORDER BY n ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING)
        UNION ALL
        SELECT 'ROWS 4 PRECEDING AND 1 PRECEDING' AS frame, had_non_finite_v, had_non_finite_t2, groupArray((v, t, f, t2)) OVER w AS rows,
            exponentialTimeDecayedSum(10)(v, t) OVER w AS sum_v, exponentialTimeDecayedAvg(10)(v, t) OVER w AS avg_v,
            exponentialTimeDecayedSum(10)(f, t2) OVER w AS sum_f, exponentialTimeDecayedAvg(10)(f, t2) OVER w AS avg_f, exponentialTimeDecayedCount(10)(t2) OVER w AS count_t2
        FROM decayed_input WINDOW w AS (PARTITION BY p ORDER BY n ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING)
        UNION ALL
        SELECT 'RANGE 20 PRECEDING' AS frame, had_non_finite_v, had_non_finite_t2, groupArray((v, t, f, t2)) OVER w AS rows,
            exponentialTimeDecayedSum(10)(v, t) OVER w AS sum_v, exponentialTimeDecayedAvg(10)(v, t) OVER w AS avg_v,
            exponentialTimeDecayedSum(10)(f, t2) OVER w AS sum_f, exponentialTimeDecayedAvg(10)(f, t2) OVER w AS avg_f, exponentialTimeDecayedCount(10)(t2) OVER w AS count_t2
        FROM decayed_input WINDOW w AS (PARTITION BY p ORDER BY n RANGE BETWEEN 20 PRECEDING AND CURRENT ROW)
        UNION ALL
        SELECT 'ROWS UNBOUNDED PRECEDING' AS frame, had_non_finite_v, had_non_finite_t2, groupArray((v, t, f, t2)) OVER w AS rows,
            exponentialTimeDecayedSum(10)(v, t) OVER w AS sum_v, exponentialTimeDecayedAvg(10)(v, t) OVER w AS avg_v,
            exponentialTimeDecayedSum(10)(f, t2) OVER w AS sum_f, exponentialTimeDecayedAvg(10)(f, t2) OVER w AS avg_f, exponentialTimeDecayedCount(10)(t2) OVER w AS count_t2
        FROM decayed_input WINDOW w AS (PARTITION BY p ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    )
    ARRAY JOIN [
        ('Sum(v, t)', sum_v, sum_v_t, had_non_finite_v),
        ('Avg(v, t)', avg_v, sum_v_t / arraySum(weights_t), had_non_finite_v),
        ('Sum(f, t2)', sum_f, sum_f_t2, had_non_finite_t2),
        ('Avg(f, t2)', avg_f, sum_f_t2 / arraySum(weights_t2), had_non_finite_t2),
        ('Count(t2)', count_t2, arraySum(weights_t2), had_non_finite_t2)
    ] AS check
)
GROUP BY frame, function;

SELECT * FROM decayed_oracle ORDER BY frame, function;

-- Frames that cross block boundaries.
SELECT * FROM decayed_oracle ORDER BY frame, function SETTINGS max_block_size = 7;

DROP VIEW decayed_oracle;
DROP VIEW decayed_input;
