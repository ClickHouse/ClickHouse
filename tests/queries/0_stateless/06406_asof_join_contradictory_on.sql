-- https://github.com/ClickHouse/ClickHouse/issues/145163
-- Contradictory comparisons in ON of an ASOF join, also in a nested AND, are not folded to a constant: the join needs its keys and inequality.
SET enable_analyzer = 1;
SET optimize_redundant_comparisons = 1;

SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k > 5 AND l.k < 3;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k > 5 AND l.k < 3;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k = 1 AND l.k = 2;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k = 1 AND l.k = 2;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND (l.k > 5 AND l.k < 3);
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND (l.ts >= r.ts AND l.k > 5 AND l.k < 3);
