-- The specialized window evaluator of `any` and `anyLast` reads the endpoint of the frame directly,
-- so it must not be used for the functions that skip NaN values.

SET aggregate_functions_skip_nan = 1;

SELECT id,
    anyLast(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_seen,
    last_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_value_seen,
    any(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS first_seen,
    first_value(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS first_value_seen
FROM values('id UInt8, x Float64', (1, 1), (2, nan), (3, 3))
ORDER BY id;

SELECT 'all NaN in the frame';
SELECT id,
    anyLast(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW),
    any(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING),
    anyLast(y) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW),
    any(y) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING)
FROM values('id UInt8, x Float32, y Nullable(Float64)', (1, nan, nan), (2, nan, nan), (3, 3, 3))
ORDER BY id;

SELECT 'setting disabled';
SELECT id,
    anyLast(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
    any(x) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
FROM values('id UInt8, x Float64', (1, 1), (2, nan), (3, 3))
ORDER BY id
SETTINGS aggregate_functions_skip_nan = 0;
