-- Tags: no-random-detach
-- no-random-detach: the reattach hook attaches the view with the current database `default`, which writes a `ReferentialDeps`
--                   warning to stderr: https://github.com/ClickHouse/ClickHouse/issues/146900

-- Every query of a recursive CTE's UNION ALL that does not read the CTE is part of the non-recursive term,
-- so it is evaluated once, wherever it stands in the union.
-- https://github.com/ClickHouse/ClickHouse/issues/145734

-- The reported query.
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT 10 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT n FROM cte ORDER BY n;

WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT 10 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT count() FROM cte;

-- A query that does not read the CTE after the recursive query.
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3 UNION ALL SELECT 10)
SELECT n FROM cte ORDER BY n;

-- The second non-recursive query also feeds the recursion.
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT 5 UNION ALL SELECT n + 1 FROM cte WHERE n < 7)
SELECT n FROM cte ORDER BY n;

-- Two recursive queries with a non-recursive query between them.
WITH RECURSIVE cte AS
(
    SELECT 1 AS n
    UNION ALL
    SELECT n + 1 FROM cte WHERE n < 3
    UNION ALL
    SELECT 10
    UNION ALL
    SELECT n + 100 FROM cte WHERE n = 10
)
SELECT n FROM cte ORDER BY n;

-- A non-recursive query that is a union of another mode.
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL (SELECT 10 UNION DISTINCT SELECT 10) UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT n FROM cte ORDER BY n;

-- A recursive query that reads the CTE only in an IN subquery.
WITH RECURSIVE cte AS
(
    SELECT toUInt64(0) AS n
    UNION ALL
    SELECT toUInt64(10)
    UNION ALL
    SELECT number FROM numbers(5) WHERE number IN (SELECT n + 1 FROM cte) AND number < 3
)
SELECT n FROM cte ORDER BY n;

-- A recursive query that reads the CTE through another CTE.
WITH RECURSIVE
    r AS (SELECT 1 AS n UNION ALL SELECT 10 UNION ALL SELECT n + 1 FROM s WHERE n < 3),
    s AS (SELECT n FROM r)
SELECT n FROM r ORDER BY n;

-- A non-recursive query that reads another recursive CTE.
WITH RECURSIVE
    a AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM a WHERE n < 3),
    b AS (SELECT 100 AS n UNION ALL SELECT n FROM a UNION ALL SELECT n + 10 FROM b WHERE n < 20)
SELECT n FROM b ORDER BY n;

-- A non-recursive query with an inner recursive CTE of the same name.
WITH RECURSIVE cte AS
(
    SELECT 100 AS n
    UNION ALL
    SELECT n * 1000 FROM (WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 2) SELECT n FROM cte)
    UNION ALL
    SELECT n + 1 FROM cte WHERE n < 102
)
SELECT n FROM cte ORDER BY n;

-- The second non-recursive query has a wider type.
WITH RECURSIVE cte AS (SELECT toUInt8(1) AS n UNION ALL SELECT toUInt16(1000) UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT n FROM cte ORDER BY n;

-- USING KEY.
SET enable_keyed_recursive_cte = 1;
WITH RECURSIVE t USING KEY (k) AS (SELECT 1 AS k, 0 AS d UNION ALL SELECT 2, 0 UNION ALL SELECT k, d + 1 FROM t WHERE d < 3)
SELECT k, d FROM t ORDER BY k;

-- A parenthesized UNION ALL that reads the CTE is one recursive query, as in PostgreSQL: `SELECT 10` is part of it
-- and is evaluated at every step. Steps 0, 1, 2 return 1 | 10, 2 | 10, 3, so the LIMIT ends at a step boundary.
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL (SELECT 10 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3))
SELECT n FROM (SELECT n FROM cte LIMIT 5) ORDER BY n;

-- A parenthesized UNION ALL that does not read the CTE is evaluated once.
WITH RECURSIVE cte AS ((SELECT 1 AS n UNION ALL SELECT 10 AS n) UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT n FROM cte ORDER BY n;

-- Views, also after the stored query is loaded again.
DROP VIEW IF EXISTS v_flat;
DROP VIEW IF EXISTS v_nested;
CREATE VIEW v_flat AS
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL SELECT 10 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT n FROM cte;
CREATE VIEW v_nested AS
WITH RECURSIVE cte AS (SELECT 1 AS n UNION ALL (SELECT 10 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3))
SELECT n FROM cte LIMIT 5;
SELECT n FROM v_flat ORDER BY n;
SELECT n FROM v_nested ORDER BY n;
DETACH TABLE v_nested;
ATTACH TABLE v_nested;
SELECT n FROM v_flat ORDER BY n;
SELECT n FROM v_nested ORDER BY n;
DROP VIEW v_flat;
DROP VIEW v_nested;

-- A materialized CTE read only by a non-recursive query is inlined; one read by a recursive query stays materialized.
SET enable_materialized_cte = 1;
SELECT count() FROM
(
    EXPLAIN
    WITH RECURSIVE seq AS MATERIALIZED (SELECT number AS n FROM numbers(1, 5)),
    walk AS (SELECT 1 AS x UNION ALL SELECT n FROM seq WHERE n = 5 UNION ALL SELECT x + 1 FROM walk WHERE x < 3)
    SELECT x FROM walk
) WHERE explain LIKE '%MaterializingCTE (Materializing CTE: seq)%';

WITH RECURSIVE seq AS MATERIALIZED (SELECT number AS n FROM numbers(1, 5)),
walk AS (SELECT 1 AS x UNION ALL SELECT n FROM seq WHERE n = 5 UNION ALL SELECT x + 1 FROM walk WHERE x < 3)
SELECT x FROM walk ORDER BY x;

SELECT count() FROM
(
    EXPLAIN
    WITH RECURSIVE seq AS MATERIALIZED (SELECT number AS n FROM numbers(1, 5)),
    walk AS (SELECT 1 AS x UNION ALL SELECT 10 UNION ALL SELECT x + 1 FROM walk INNER JOIN seq ON seq.n = walk.x WHERE x < 3)
    SELECT x FROM walk
) WHERE explain LIKE '%MaterializingCTE (Materializing CTE: seq)%';

WITH RECURSIVE seq AS MATERIALIZED (SELECT number AS n FROM numbers(1, 5)),
walk AS (SELECT 1 AS x UNION ALL SELECT 10 UNION ALL SELECT x + 1 FROM walk INNER JOIN seq ON seq.n = walk.x WHERE x < 3)
SELECT x FROM walk ORDER BY x;

-- The working table takes the types of every non-recursive query, also without type widening steps.
WITH RECURSIVE cte AS (SELECT toUInt8(1) AS n UNION ALL SELECT toUInt32(100000) UNION ALL SELECT n + 1 FROM cte WHERE n < 3)
SELECT toTypeName(n), n FROM cte ORDER BY n SETTINGS recursive_cte_max_steps_in_type_inference = 0;

WITH RECURSIVE t USING KEY (k) AS (SELECT toUInt8(1) AS k, 0 AS d UNION ALL SELECT toUInt32(100000), 0 UNION ALL SELECT k, d + 1 FROM t WHERE d < 2)
SELECT k, d FROM t ORDER BY k SETTINGS recursive_cte_max_steps_in_type_inference = 0;

-- A parenthesized UNION ALL as the first query is lifted, so its recursive query is classified on its own.
WITH RECURSIVE cte AS ((SELECT 1 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 3) UNION ALL SELECT n + 10 FROM cte WHERE n = 1)
SELECT n FROM cte ORDER BY n;

-- A union in WITH RECURSIVE that does not read itself keeps the types of an ordinary union, also without type widening steps.
WITH RECURSIVE x AS (SELECT 1 AS a UNION ALL SELECT 'a') SELECT toTypeName(a), a FROM x ORDER BY toString(a) SETTINGS recursive_cte_max_steps_in_type_inference = 0;
