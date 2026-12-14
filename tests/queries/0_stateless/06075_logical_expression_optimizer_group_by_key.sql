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

-- with group_by_use_nulls a key is read after aggregation through a Nullable copy, rewritten like the key
SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY ROLLUP((x < y) AND (y < 5)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY CUBE((x < y) AND (y < 5)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY GROUPING SETS (((x < y) AND (y < 5)), ()) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(e IS NULL), countIf(e), count() FROM (SELECT x, y, (x < y) AND (y < 5) AS e FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY ROLLUP(x, y, (x < y) AND (y < 5))) SETTINGS group_by_use_nulls = 1;
SELECT (x != 1) AND (x != 2) AND (x != 3) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x != 1) AND (x != 2) AND (x != 3)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(e IS NULL), countIf(e), count() FROM (SELECT x, (x != 1) AND (x != 2) AND (x != 3) AS e FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP(x, (x != 1) AND (x != 2) AND (x != 3))) SETTINGS group_by_use_nulls = 1;
SELECT (x > 1) AND (x > 2) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x > 1) AND (x > 2)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT countIf(e IS NULL), countIf(e), count() FROM (SELECT x, (x > 1) AND (x > 2) AS e FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP(x, (x > 1) AND (x > 2))) SETTINGS group_by_use_nulls = 1;
SELECT count(), count(e) + countIf(e IS NULL) FROM (SELECT (x = 1) AND (x = 2) AS e FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x = 1) AND (x = 2))) SETTINGS group_by_use_nulls = 1;
-- the copy is rewritten too, a Nullable and is not
SELECT countIf(explain ILIKE '%function_name: indexHint%') FROM (EXPLAIN QUERY TREE SELECT (x < y) AND (y < 5) AS e, count() FROM (SELECT number % 4 AS x, number % 6 AS y FROM numbers(12)) GROUP BY ROLLUP((x < y) AND (y < 5)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%function_name: notIn,%') FROM (EXPLAIN QUERY TREE SELECT (x != 1) AND (x != 2) AND (x != 3) AS e, count() FROM (SELECT number % 4 AS x FROM numbers(8)) GROUP BY ROLLUP((x != 1) AND (x != 2) AND (x != 3)) SETTINGS group_by_use_nulls = 1);
SELECT countIf(explain ILIKE '%function_name: indexHint%') FROM (EXPLAIN QUERY TREE SELECT (x < y) AND (y < 5) FROM (SELECT toNullable(number % 4) AS x, toNullable(number % 6) AS y FROM numbers(12)));
