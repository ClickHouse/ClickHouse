-- SELECT * REPLACE propagation: a REPLACE in a lambda, QUALIFY, and aliases of a replaced column.
-- https://github.com/ClickHouse/ClickHouse/issues/142083

SELECT '=== lambda REPLACE ===';
SELECT a, arrayMap(x -> tuple(* REPLACE (x AS a)), [10, 20]) FROM (SELECT 1 AS a) WHERE a = 1;
SELECT '=== QUALIFY ===';
SELECT * REPLACE (a + 10 AS a), row_number() OVER () AS rn FROM (SELECT 1 AS a) QUALIFY a > 5;
SELECT '=== aliases of a replaced column ===';
SELECT * REPLACE (a + 10 AS a), a AS b FROM (SELECT 1 AS a) WHERE b = 11;
SELECT * REPLACE (a + 10 AS a), a + 1 AS c FROM (SELECT 1 AS a) WHERE c = 12;
SELECT * REPLACE (a + 10 AS a), tuple(a) AS t FROM (SELECT 1 AS a) WHERE t = tuple(11);
SELECT * REPLACE (a + 10 AS a), a AS b FROM (SELECT 1 AS a, 2 AS b) WHERE b = 11;
SELECT a AS b, * REPLACE (a + 10 AS a) FROM (SELECT 1 AS a) WHERE b = 1;
SELECT a AS b, * REPLACE (a + 10 AS a), a AS b FROM (SELECT 1 AS a) WHERE b = 1;
SELECT b, * REPLACE (a + 10 AS a), a AS b FROM (SELECT 1 AS a) WHERE b = 11;
SELECT * REPLACE (a + 10 AS a), a AS a FROM (SELECT 1 AS a) WHERE a = 11;
SELECT * REPLACE (a + 10 AS a), tuple(a, arrayMap(b -> b, [1])) AS b FROM (SELECT 1 AS a) WHERE b = tuple(11, [1]);
SELECT * REPLACE (a + 10 AS a), tuple(a, (SELECT max(b) FROM (SELECT 1 AS b))) AS b FROM (SELECT 1 AS a) WHERE b = tuple(11, 1);
SELECT * REPLACE ((SELECT a) + 10 AS a), a AS a FROM (SELECT 1 AS a) WHERE a = 11;
SELECT * REPLACE (a + 10 AS a), groupConcat(g)(toString(a), '-') AS g FROM (SELECT 1 AS a) GROUP BY a HAVING g = '11';
SELECT * REPLACE (arrayMap(b -> b + 1, [1])[1] AS a), a AS b FROM (SELECT 1 AS a) WHERE b = 2;
SELECT * REPLACE (groupConcat(b)(toString(a), '-') AS a), a AS b FROM (SELECT 1 AS a) HAVING b = '1';
SELECT '=== parameters, window frames and WITH FILL ===';
SELECT * EXCEPT (x) REPLACE (0.5 AS a), quantile(a)(x) FROM (SELECT 0.1 AS a, number AS x FROM numbers(3));
SELECT * REPLACE (1 AS a), sum(x) OVER (ORDER BY x ROWS BETWEEN a PRECEDING AND CURRENT ROW) AS s FROM (SELECT 0 AS a, number AS x FROM numbers(3)) ORDER BY x;
SELECT * EXCEPT (x) REPLACE (3 AS a), x FROM (SELECT 0 AS a, number AS x FROM numbers(1)) ORDER BY x WITH FILL TO a;
SELECT '=== not entered: lambdas, matchers and subqueries ===';
SELECT * REPLACE (a + 10 AS a) FROM (SELECT 1 AS a) WHERE arrayExists(x -> x = a, [1]);
SELECT * REPLACE (a + 10 AS a) FROM (SELECT 1 AS a) WHERE a IN (SELECT a FROM (SELECT 11 AS a));
SELECT * REPLACE (a + 10 AS a), tuple(COLUMNS('b') REPLACE (a AS b)) FROM (SELECT 1 AS a, 2 AS b);
