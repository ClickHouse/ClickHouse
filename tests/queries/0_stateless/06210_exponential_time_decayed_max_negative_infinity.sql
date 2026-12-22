-- exponentialTimeDecayedMax over a frame whose values are all -inf returns -inf, like max (issue #142393).

SELECT
    exponentialTimeDecayedMax(10)(v, t) OVER (ORDER BY t ROWS BETWEEN CURRENT ROW AND CURRENT ROW),
    max(v) OVER (ORDER BY t ROWS BETWEEN CURRENT ROW AND CURRENT ROW)
FROM VALUES('t Float64, v Float64', (1, -inf))
ORDER BY t;

SELECT t, v, if(isFinite(m), toString(round(m, 6)), toString(m)) AS decayed_max, max_v
FROM
(
    SELECT t, v, exponentialTimeDecayedMax(10)(v, t) OVER w AS m, max(v) OVER w AS max_v
    FROM VALUES('t Float64, v Float64', (1, 1), (2, -inf), (3, -inf), (4, 2), (5, -3), (6, -inf))
    WINDOW w AS (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
)
ORDER BY t;

SELECT t, v, exponentialTimeDecayedMax(10)(v, t) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM VALUES('t Float64, v Float64', (1, -inf), (2, -inf), (3, 5))
ORDER BY t;
