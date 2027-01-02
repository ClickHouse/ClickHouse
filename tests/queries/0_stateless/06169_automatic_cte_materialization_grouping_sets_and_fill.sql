-- An unused column of an automatically materialized CTE with `GROUPING SETS`, `ROLLUP`, `CUBE`, `WITH FILL` or
-- `INTERPOLATE` is pruned when the CTE is inlined, so it must make the CTE inlined rather than calculated.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;

SELECT 'grouping sets';
WITH t AS
(
    SELECT number, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY GROUPING SETS ((number))
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

SELECT 'rollup';
WITH t AS
(
    SELECT number, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY number WITH ROLLUP
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

SELECT 'cube';
WITH t AS
(
    SELECT number, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY number WITH CUBE
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

SELECT 'with fill';
WITH t AS
(
    SELECT number, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY number
    ORDER BY number WITH FILL
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

SELECT 'interpolate';
WITH t AS
(
    SELECT number AS n, sum(number) AS s, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY number
    ORDER BY n WITH FILL TO 3
    INTERPOLATE (s AS s + 1)
)
SELECT a.n, a.s FROM t AS a INNER JOIN t AS b USING (n) ORDER BY a.n;

SELECT 'bare interpolate';
WITH t AS
(
    SELECT number AS n, sum(number) AS s, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY number
    ORDER BY n WITH FILL TO 3
    INTERPOLATE
)
SELECT a.n, a.s FROM t AS a INNER JOIN t AS b USING (n) ORDER BY a.n;

-- A column used by the interpolation of a used column is calculated anyway.
SELECT 'interpolate from another column';
WITH t AS
(
    SELECT number AS n, sum(number) AS s, sum(number + 1) AS other
    FROM numbers(3)
    GROUP BY number
    ORDER BY n WITH FILL TO 5
    INTERPOLATE (s AS other)
)
SELECT a.n, a.s FROM t AS a INNER JOIN t AS b USING (n) ORDER BY a.n;

-- A key of one of the grouping sets is calculated anyway; the results are the same.
SELECT 'grouping sets keys';
WITH t AS
(
    SELECT number % 2 AS k1, number % 3 AS k2, count() AS c
    FROM numbers(6)
    GROUP BY GROUPING SETS ((k1), (k2))
)
SELECT a.c FROM t AS a INNER JOIN t AS b USING (k1, k2, c) ORDER BY a.c;
