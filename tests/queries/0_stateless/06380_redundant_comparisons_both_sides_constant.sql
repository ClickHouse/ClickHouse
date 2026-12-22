SET enable_scalar_subquery_optimization = 0;

-- Both sides are constant: `[10] >= '[5]'` compares arrays, not the strings '[10]' and '[5]'.
SELECT count()
FROM (SELECT 1 AS k, 1 AS t) AS l
ASOF INNER JOIN (SELECT 1 AS k, 1 AS t) AS r
ON l.k = r.k AND l.t >= r.t AND (SELECT [10]) >= '[5]' AND (SELECT [2]) >= '[5]'
SETTINGS optimize_redundant_comparisons = 1;

SELECT count()
FROM (SELECT 1 AS k, 1 AS t) AS l
ASOF INNER JOIN (SELECT 1 AS k, 1 AS t) AS r
ON l.k = r.k AND l.t >= r.t AND (SELECT [10]) >= '[5]' AND (SELECT [2]) >= '[5]'
SETTINGS optimize_redundant_comparisons = 0;

SELECT count()
FROM (SELECT 1 AS k, 1 AS t) AS l
ASOF INNER JOIN (SELECT 1 AS k, 1 AS t) AS r
ON l.k = r.k AND l.t >= r.t AND (SELECT [10]) >= '[5]' AND (SELECT [20]) >= '[5]'
SETTINGS optimize_redundant_comparisons = 1;
