-- A comparison parses a constant `String` as the other side's type, so the bounds must not be ordered as strings.
SELECT count() FROM (SELECT '5' AS s) WHERE s <= 10 AND s <= 2 SETTINGS optimize_redundant_comparisons = 1;
SELECT count() FROM (SELECT '5' AS s) WHERE s <= 10 AND s <= 2 SETTINGS optimize_redundant_comparisons = 0;
SELECT count() FROM (SELECT '[5]' AS s) WHERE [10] >= s AND [2] >= s SETTINGS optimize_redundant_comparisons = 1;
SELECT count() FROM numbers(1) WHERE identity('5') <= 10 AND identity('5') <= 2 SETTINGS optimize_redundant_comparisons = 1;
SELECT count() FROM (SELECT '5' AS s) WHERE s <= 10 AND s <= 20 SETTINGS optimize_redundant_comparisons = 1;

SELECT count()
FROM (SELECT 1 AS k, 1 AS t) AS l
ASOF INNER JOIN (SELECT 1 AS k, 1 AS t) AS r
ON l.k = r.k AND l.t >= r.t AND (SELECT [10]) >= '[5]' AND (SELECT [2]) >= '[5]'
SETTINGS enable_scalar_subquery_optimization = 0, optimize_redundant_comparisons = 1;
