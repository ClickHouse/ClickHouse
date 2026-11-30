-- https://github.com/ClickHouse/ClickHouse/issues/135782
-- Two IN subqueries that project opposite sides of a self join must not share one set.

SELECT
    number IN (
        SELECT l.number AS n
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
    ) AS a,
    number IN (
        SELECT r.number AS n
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
    ) AS b,
    count()
FROM numbers(3)
GROUP BY a, b
ORDER BY a, b
SETTINGS rewrite_in_to_join = 0;

-- Same predicates without GROUP BY (per-row values).
SELECT
    number,
    number IN (
        SELECT l.number AS n
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
    ) AS a,
    number IN (
        SELECT r.number AS n
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
    ) AS b
FROM numbers(3)
ORDER BY number
SETTINGS rewrite_in_to_join = 0;

-- Control: a simple IN subquery (no self join) must still work.
SELECT number IN (SELECT number FROM numbers(2)) AS k, count()
FROM numbers(3)
GROUP BY k
ORDER BY k
SETTINGS rewrite_in_to_join = 0;
