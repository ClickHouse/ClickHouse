SELECT l.id, r.v
FROM values('id UInt8, k UInt8, t DateTime64(9)', (1, 1, '2026-01-01 00:00:10'), (2, 1, '2026-01-01 00:00:10.000000001')) AS l
ASOF LEFT JOIN values('k UInt8, t DateTime64(9), v UInt8', (1, '2026-01-01 00:00:00', 42)) AS r
USING (k, t) TOLERANCE INTERVAL 10 SECOND
ORDER BY l.id SETTINGS join_algorithm = 'hash', join_use_nulls = 1;

SELECT l.t
FROM values('k UInt8, t Int32', (1, 49), (1, 50), (1, 100), (1, 200)) AS l
ASOF JOIN values('k UInt8, t Int32', (1, 200)) AS r
ON l.k = r.k AND r.t > l.t TOLERANCE 150
ORDER BY l.t SETTINGS join_algorithm = 'hash';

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
FROM values('k UInt8, t DateTime', (1, 105)) AS l ASOF JOIN values('k UInt8, t DateTime', (1, 100)) AS r
USING (k, t) TOLERANCE INTERVAL 5 SECOND;

-- a scalar subquery gives a nullable constant
SELECT count()
FROM values('k UInt8, t UInt8', (1, 105)) AS l ASOF JOIN values('k UInt8, t UInt8', (1, 100)) AS r
USING (k, t) TOLERANCE (SELECT 5);

SELECT * FROM values('k UInt8, t DateTime', (1, 105)) AS l ASOF JOIN values('k UInt8, t DateTime', (1, 100)) AS r
USING (k, t) TOLERANCE 4294967296; -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(2) AS l ASOF JOIN numbers(2) AS r
ON l.number % 2 = r.number % 2 AND l.number >= r.number TOLERANCE rand(5); -- { serverError BAD_ARGUMENTS }
SELECT * FROM numbers(2) AS l ASOF JOIN numbers(2) AS r
ON l.number % 2 = r.number % 2 AND l.number >= r.number TOLERANCE -1; -- { serverError BAD_ARGUMENTS }

-- float and decimal keys and bounds are not supported yet
SELECT * FROM numbers(2) AS l ASOF JOIN numbers(2) AS r
ON l.number % 2 = r.number % 2 AND l.number >= r.number TOLERANCE 1.5; -- { serverError BAD_ARGUMENTS }
SELECT * FROM values('k UInt8, t Float64', (1, 2)) AS l ASOF JOIN values('k UInt8, t Float64', (1, 1)) AS r
USING (k, t) TOLERANCE 1; -- { serverError BAD_ARGUMENTS }
SELECT * FROM values('k UInt8, t Decimal64(2)', (1, 2)) AS l ASOF JOIN values('k UInt8, t Decimal64(2)', (1, 1)) AS r
USING (k, t) TOLERANCE 1; -- { serverError BAD_ARGUMENTS }
