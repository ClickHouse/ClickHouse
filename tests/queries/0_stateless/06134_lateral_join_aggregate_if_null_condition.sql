-- A `LATERAL` subquery aggregating without `GROUP BY` restores the empty-set row of an outer row with an empty input.
-- An `-If` aggregate with a `NULL` condition must work there as without `LATERAL`.

SET enable_lateral_join = 1;

SELECT '-- the query from the issue';
SELECT *
FROM (SELECT 1 AS k) AS o
JOIN LATERAL (
    SELECT countIf(NULL) AS c
    FROM (SELECT 1 AS a) AS i
    WHERE i.a = o.k
) AS s ON true;

SELECT '-- an outer row with an input row and an outer row without';
SELECT o.k, s.*
FROM (SELECT 1 AS k UNION ALL SELECT 2 AS k) AS o
LEFT JOIN LATERAL (
    SELECT
        countIf(NULL) AS cnt,
        count() FILTER (WHERE NULL) AS cnt_filter,
        sumIf(a, NULL) AS total,
        sumIf(toNullable(a), NULL) AS nullable_total,
        groupArrayIf(a, NULL) AS arr,
        countIf(a = 1) AS cnt_a,
        count() AS all_rows
    FROM (SELECT 1 AS a) AS i
    WHERE i.a = o.k
) AS s ON true
ORDER BY o.k;

SELECT '-- INNER JOIN LATERAL';
SELECT o.k, s.cnt, s.total
FROM (SELECT 1 AS k UNION ALL SELECT 2 AS k) AS o
INNER JOIN LATERAL (
    SELECT countIf(NULL) AS cnt, sumIf(a, NULL) AS total
    FROM (SELECT 1 AS a) AS i
    WHERE i.a = o.k
) AS s ON true
ORDER BY o.k;

SELECT '-- the same aggregates without LATERAL, over a non-empty and an empty input';
SELECT countIf(NULL), count() FILTER (WHERE NULL), sumIf(a, NULL), sumIf(toNullable(a), NULL), groupArrayIf(a, NULL), countIf(a = 1), count()
FROM (SELECT 1 AS a) WHERE a = 1;
SELECT countIf(NULL), count() FILTER (WHERE NULL), sumIf(a, NULL), sumIf(toNullable(a), NULL), groupArrayIf(a, NULL), countIf(a = 1), count()
FROM (SELECT 1 AS a) WHERE a = 2;
