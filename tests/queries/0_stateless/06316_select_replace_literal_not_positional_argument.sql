-- A column that `SELECT * REPLACE` turns into an integer literal is not a positional argument in ORDER BY, GROUP BY and LIMIT BY.
-- https://github.com/ClickHouse/ClickHouse/issues/144087

SET enable_positional_arguments = 1;

SELECT * REPLACE (0 AS a) FROM (SELECT 1 AS a, 2 AS b) ORDER BY a;
SELECT * REPLACE (0 AS a) FROM (SELECT 1 AS a, 2 AS b) GROUP BY a, b;
SELECT * REPLACE (2 AS a) FROM (SELECT 1 AS a, number AS b FROM numbers(3)) ORDER BY b LIMIT 1 BY a;
SELECT * REPLACE (-1 AS a) FROM (SELECT 1 AS a, number AS b FROM numbers(3)) ORDER BY a, b DESC;
SELECT * REPLACE (2 AS a) FROM (SELECT 1 AS a, number AS b, number AS c FROM numbers(2)) GROUP BY GROUPING SETS ((a), (b, c)) ORDER BY ALL;

-- Integer literals written in the query are still positions.
SELECT * REPLACE (0 AS a) FROM (SELECT 1 AS a, number AS b FROM numbers(3)) ORDER BY 2 DESC;
