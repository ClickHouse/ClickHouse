-- and/or of comparisons that are group by keys read the keys after aggregation, not the compared columns

SET optimize_and_compare_chain = 1;

SELECT number > 3.5 AS k, count() FROM numbers(10) GROUP BY k HAVING k AND count() > 0;
SELECT number > 3.5 AS k, count() FROM numbers(10) GROUP BY k HAVING (k = 1) AND count() > 0;
SELECT number != 1 AS k1, number != 2 AS k2, number != 3 AS k3, count() FROM numbers(5) GROUP BY k1, k2, k3 HAVING k1 AND k2 AND k3;
SELECT count() FROM (SELECT number = 1 AS k1, number = 2 AS k2, number = 3 AS k3 FROM numbers(5) GROUP BY k1, k2, k3 HAVING k1 OR k2 OR k3);
SELECT count() FROM (SELECT number % 4 AS a, a = 1 AS k FROM numbers(8) GROUP BY a, k WITH CUBE HAVING k OR a = 2 OR a = 3);
SELECT t1.number < t2.number AS k, t2.number AS b, count() FROM numbers(3) AS t1, numbers(3) AS t2 GROUP BY k, b HAVING (k AND count() > 0) AND b < 2;

-- before aggregation the rewrite still applies
SELECT countIf(explain LIKE '%WHERE in(%'), countIf(explain LIKE '%HAVING or(equals(%')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT number = 1 AS k1, number = 2 AS k2, number = 3 AS k3, count() FROM numbers(5) WHERE k1 OR k2 OR k3 GROUP BY k1, k2, k3 HAVING k1 OR k2 OR k3);
