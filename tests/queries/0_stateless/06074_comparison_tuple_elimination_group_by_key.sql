-- a comparison of a tuple group by key reads the key after aggregation, not the tuple elements

SELECT 'HAVING';
SELECT (number % 2, number % 3) AS t, count() FROM numbers(6) GROUP BY tuple(t) WITH ROLLUP HAVING t = (1, 2);

SELECT 'SELECT, ORDER BY';
SELECT (number % 2, number % 3) AS t, t = (1, 2), count() FROM numbers(6) GROUP BY tuple(t) WITH ROLLUP ORDER BY t != (1, 2), t;

SELECT 'the elements are keys too';
SELECT number % 2 AS a, number % 3 AS b, (a, b) AS t, count() FROM numbers(6) GROUP BY a, b, tuple(t) WITH ROLLUP HAVING t = (0, 0) ORDER BY ALL;

SELECT 'the key is inside another tuple';
SELECT number % 2 AS a, number % 3 AS b, (a, b) AS t, count() FROM numbers(6) GROUP BY a, b, tuple(t) WITH ROLLUP HAVING (t, count()) = ((0, 0), 1) ORDER BY ALL;

-- before aggregation the rewrite still applies
SELECT 'WHERE';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT (number % 2, number % 3) AS t, count() FROM numbers(6) WHERE t = (1, 2) GROUP BY tuple(t) WITH ROLLUP HAVING t = (1, 2)
FORMAT TSVRaw;
