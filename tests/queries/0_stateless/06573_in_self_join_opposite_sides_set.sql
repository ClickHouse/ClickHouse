-- https://github.com/ClickHouse/ClickHouse/issues/135782
-- Two IN subqueries that project or filter opposite sides of a self join must not share one set.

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

-- Opposite sides referenced in WHERE (visited before join_tree during tree hashing).
SELECT
    number,
    number IN (
        SELECT toUInt64(1)
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
        WHERE l.number = 1
    ) AS a,
    number IN (
        SELECT toUInt64(1)
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
        WHERE r.number = 1
    ) AS b
FROM numbers(3)
ORDER BY number
SETTINGS rewrite_in_to_join = 0;

-- Nested self join inside an IN subquery.
SELECT
    number,
    number IN (
        SELECT n FROM (
            SELECT l.number AS n
            FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
        )
    ) AS a,
    number IN (
        SELECT n FROM (
            SELECT r.number AS n
            FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
        )
    ) AS b
FROM numbers(3)
ORDER BY number
SETTINGS rewrite_in_to_join = 0;

-- Identical self-join IN subqueries with different aliases still produce identical results.
SELECT
    number,
    number IN (
        SELECT l1.number AS n
        FROM numbers(2) AS l1 LEFT JOIN numbers(2) AS r1 ON 0
    ) AS a,
    number IN (
        SELECT l2.number AS n
        FROM numbers(2) AS l2 LEFT JOIN numbers(2) AS r2 ON 0
    ) AS b
FROM numbers(3)
ORDER BY number
SETTINGS rewrite_in_to_join = 0;

-- Control: UNION ALL and single self-join IN predicates keep legacy set naming.
SELECT dummy IN (SELECT 0 UNION ALL SELECT 1) AS k, count()
FROM system.one
GROUP BY k
SETTINGS rewrite_in_to_join = 0;

SELECT
    dummy IN (
        SELECT l.number AS n
        FROM numbers(2) AS l LEFT JOIN numbers(2) AS r ON 0
    ) AS k,
    count()
FROM system.one
GROUP BY k
SETTINGS rewrite_in_to_join = 0;

-- Control: a simple IN subquery (no self join) must still work.
SELECT number IN (SELECT number FROM numbers(2)) AS k, count()
FROM numbers(3)
GROUP BY k
ORDER BY k
SETTINGS rewrite_in_to_join = 0;

-- Control: deeply nested IN subquery without duplicates must not trigger repeated subtree hashing.
WITH
    q0 AS (SELECT number AS c0 FROM numbers(1)),
    q1 AS (SELECT c0 + 1 AS c1 FROM q0 WHERE c0 != 100),
    q2 AS (SELECT c1 + 1 AS c2 FROM q1 WHERE c1 != 100),
    q3 AS (SELECT c2 + 1 AS c3 FROM q2 WHERE c2 != 100),
    q4 AS (SELECT c3 + 1 AS c4 FROM q3 WHERE c3 != 100),
    q5 AS (SELECT c4 + 1 AS c5 FROM q4 WHERE c4 != 100),
    q6 AS (SELECT c5 + 1 AS c6 FROM q5 WHERE c5 != 100),
    q7 AS (SELECT c6 + 1 AS c7 FROM q6 WHERE c6 != 100),
    q8 AS (SELECT c7 + 1 AS c8 FROM q7 WHERE c7 != 100),
    q9 AS (SELECT c8 + 1 AS c9 FROM q8 WHERE c8 != 100),
    q10 AS (SELECT c9 + 1 AS c10 FROM q9 WHERE c9 != 100),
    q11 AS (SELECT c10 + 1 AS c11 FROM q10 WHERE c10 != 100),
    q12 AS (SELECT c11 + 1 AS c12 FROM q11 WHERE c11 != 100),
    q13 AS (SELECT c12 + 1 AS c13 FROM q12 WHERE c12 != 100),
    q14 AS (SELECT c13 + 1 AS c14 FROM q13 WHERE c13 != 100),
    q15 AS (SELECT c14 + 1 AS c15 FROM q14 WHERE c14 != 100),
    q16 AS (SELECT c15 + 1 AS c16 FROM q15 WHERE c15 != 100)
SELECT number IN (SELECT c16 FROM q16)
FROM numbers(1)
SETTINGS rewrite_in_to_join = 0;
