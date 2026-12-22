-- https://github.com/ClickHouse/ClickHouse/issues/145163
SET enable_analyzer = 1;

SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k > 5 AND l.k < 3;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k > 5 AND l.k < 3;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k = 1 AND l.k = 2;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k = 1 AND l.k = 2;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND (l.k > 5 AND l.k < 3);
