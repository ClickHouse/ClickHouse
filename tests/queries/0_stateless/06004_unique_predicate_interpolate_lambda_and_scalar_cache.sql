-- The `INTERPOLATE` items of a query whose columns are renamed from outside are renamed when the query is sent to a shard.
-- A lambda parameter must neither be renamed with the column nor capture the renamed column.
-- See https://github.com/ClickHouse/ClickHouse/pull/99877

SELECT y
FROM
(
    SELECT number + 10 AS x
    FROM remote('127.0.0.2', numbers(2))
    ORDER BY number WITH FILL TO 4
    INTERPOLATE (x AS arraySum(arrayMap((x, y) -> x + y, [x], [1])))
) AS t(y);

SELECT '--';
SELECT y
FROM
(
    SELECT number + 10 AS x
    FROM remote('127.0.0.2', numbers(2))
    ORDER BY number WITH FILL TO 4
    INTERPOLATE (x AS arraySum(arrayMap(y -> x + y, [1])))
) AS t(y);

SELECT '--';
SELECT y
FROM
(
    SELECT number + 10 AS x
    FROM remote('127.0.0.2', numbers(2))
    ORDER BY number WITH FILL TO 4
    INTERPOLATE (x AS arraySum(arrayMap((y, y_1) -> x + y + y_1, [1], [0])))
) AS t(y);

-- Subqueries that differ only in which of their columns is interpolated must not share a result as scalars.
SELECT '--';
SELECT
    (SELECT sum(a) FROM (SELECT number + 10 AS x, number + 10 AS y FROM numbers(2) ORDER BY number WITH FILL TO 4 INTERPOLATE (x AS 99)) AS t(a, b)) AS first,
    (SELECT sum(a) FROM (SELECT number + 10 AS y, number + 10 AS x FROM numbers(2) ORDER BY number WITH FILL TO 4 INTERPOLATE (x AS 99)) AS t(a, b)) AS second;

SELECT
    (SELECT sum(a) FROM (SELECT number + 10 AS y, number + 10 AS x FROM numbers(2) ORDER BY number WITH FILL TO 4 INTERPOLATE (x AS 99)) AS t(a, b)) AS first,
    (SELECT sum(a) FROM (SELECT number + 10 AS x, number + 10 AS y FROM numbers(2) ORDER BY number WITH FILL TO 4 INTERPOLATE (x AS 99)) AS t(a, b)) AS second;
