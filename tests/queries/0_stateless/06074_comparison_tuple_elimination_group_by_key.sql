-- a comparison of a tuple group by key reads the key after aggregation, not the tuple elements

SELECT (number % 2, number % 3) AS t, t = (1, 2), count() FROM numbers(6) GROUP BY tuple(t) WITH ROLLUP HAVING t = (1, 2);
SELECT count() FROM (SELECT number % 2 AS a, number % 3 AS b, (a, b) AS t FROM numbers(6) GROUP BY a, b, tuple(t) WITH ROLLUP HAVING t = (0, 0));
SELECT count() FROM (SELECT number % 2 AS a, number % 3 AS b, (a, b) AS t FROM numbers(6) GROUP BY a, b, tuple(t) WITH ROLLUP HAVING (t, count()) = ((0, 0), 1));

-- before aggregation the rewrite still applies
SELECT countIf(explain LIKE '%WHERE and(equals(modulo(%'), countIf(explain LIKE '%HAVING equals(tuple(%')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT (number % 2, number % 3) AS t, count() FROM numbers(6) WHERE t = (1, 2) GROUP BY tuple(t) WITH ROLLUP HAVING t = (1, 2));
