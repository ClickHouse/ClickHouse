SELECT l.id, r.v
FROM values('id UInt8, k UInt8, t DateTime64(9)', (1, 1, '2026-01-01 00:00:10'), (2, 1, '2026-01-01 00:00:10.000000001')) AS l
ASOF LEFT JOIN values('k UInt8, t DateTime64(9), v UInt8', (1, '2026-01-01 00:00:00', 42)) AS r
USING (k, t) TOLERANCE INTERVAL 10 SECOND
ORDER BY l.id SETTINGS join_algorithm = 'hash', join_use_nulls = 1;

SELECT l.t
FROM values('k UInt8, t Decimal64(2)', (1, 0.49), (1, 0.50), (1, 1), (1, 2)) AS l
ASOF JOIN values('k UInt8, t Decimal64(2)', (1, 2)) AS r
ON l.k = r.k AND r.t > l.t TOLERANCE 1.50
ORDER BY l.t SETTINGS join_algorithm = 'hash', output_format_decimal_trailing_zeros = 1;

-- the same right row can still match the next left row
SELECT l.t, r.t
FROM values('t UInt8', 254, 255) AS l ASOF LEFT JOIN values('t UInt8', 255) AS r
ON l.t <= r.t TOLERANCE 0
ORDER BY l.t SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 0;

SELECT l.t, r.t
FROM values('t UInt8', 20, 21, 255) AS l ASOF LEFT JOIN values('t UInt8', 10, 250) AS r
ON l.t > r.t TOLERANCE 10
ORDER BY l.t SETTINGS join_algorithm = 'full_sorting_merge', join_use_nulls = 0;

SELECT count()
FROM values('k UInt8, t Float32', (1, 16777218)) AS l ASOF JOIN values('k UInt8, t Float32', (1, 16777216)) AS r
USING (k, t) TOLERANCE 1.5 SETTINGS join_algorithm = 'hash';

SELECT count()
FROM values('k UInt8, t DateTime', (1, 105)) AS l ASOF JOIN values('k UInt8, t DateTime', (1, 100)) AS r
USING (k, t) TOLERANCE INTERVAL 5 SECOND;

-- a scalar subquery gives a nullable constant
SELECT count()
FROM values('k UInt8, t UInt8', (1, 105)) AS l ASOF JOIN values('k UInt8, t UInt8', (1, 100)) AS r
USING (k, t) TOLERANCE (SELECT toDecimal64(5, 1));

-- a float bound for a decimal key is not scaled in floats
SELECT count()
FROM values('k UInt8, t Decimal64(2)', (1, '0.29'), (1, '0.30')) AS l ASOF JOIN values('k UInt8, t Decimal64(2)', (1, 0)) AS r
USING (k, t) TOLERANCE 0.29;

SELECT count()
FROM values('k UInt8, t Decimal128(2)', (1, '10000000000000002.50')) AS l ASOF JOIN values('k UInt8, t Decimal128(2)', (1, 0)) AS r
USING (k, t) TOLERANCE 10000000000000002.0;

SELECT count()
FROM values('k UInt8, t Decimal64(15)', (1, 1)) AS l ASOF JOIN values('k UInt8, t Decimal64(15)', (1, 0)) AS r
USING (k, t) TOLERANCE 1.0;

-- the float gap rounds to the tolerance but is larger
SELECT count()
FROM values('k UInt8, t Float64', (1, 9007199254740992)) AS l ASOF JOIN values('k UInt8, t Float64', (1, -1)) AS r
USING (k, t) TOLERANCE 9007199254740992;

SELECT * FROM values('k UInt8, t DateTime', (1, 105)) AS l ASOF JOIN values('k UInt8, t DateTime', (1, 100)) AS r
USING (k, t) TOLERANCE 4294967296; -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(2) AS l ASOF JOIN numbers(2) AS r
ON l.number % 2 = r.number % 2 AND l.number >= r.number TOLERANCE rand(5); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(2) AS l ASOF JOIN numbers(2) AS r
ON l.number % 2 = r.number % 2 AND l.number >= r.number TOLERANCE -1; -- { serverError BAD_ARGUMENTS }
