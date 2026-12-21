-- A view() read plans its own MATERIALIZED CTE. Inside an IN set built at runtime, that CTE lost its only writer.

SET enable_materialized_cte = 1;

SELECT count() FROM numbers(15) WHERE number IN (SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r));
SELECT count() FROM numbers(15) WHERE number NOT IN (SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r));
SELECT count() FROM numbers(15) WHERE number IN (SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT x, r FROM a UNION ALL SELECT x, r FROM a) GROUP BY x HAVING uniqExact(r) = 1);
SELECT count() FROM numbers(15) WHERE number IN (SELECT x FROM remote('127.0.0.1', view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r)));
SELECT count() FROM numbers(15) WHERE number IN (SELECT x FROM remote('127.0.0.{1,2}', view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r)));

-- The set subquery's own CTE `c` (materialized by the enclosing plan) next to the view's CTE `a` (materialized inside the set).
SELECT count() FROM numbers(15) WHERE number IN (WITH c AS MATERIALIZED (SELECT number AS x FROM numbers(3)) SELECT x FROM c WHERE x IN (SELECT x FROM c) AND x IN (SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r)));

-- A set inside the view's own query reads the view's CTE.
SELECT count() FROM numbers(15) WHERE number IN (SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT x FROM a WHERE r IN (SELECT r FROM a)));

SELECT count() FROM system.one WHERE exists((SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r))) SETTINGS execute_exists_as_scalar_subquery = 0;

-- A join against the view becomes a set: alone, inside an IN set, and next to an outer CTE `c`.
SELECT count() FROM numbers(15) AS n INNER JOIN view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r) AS v ON n.number = v.x SETTINGS query_plan_convert_join_to_in = 1;
SELECT count() FROM numbers(15) WHERE number IN (SELECT n.number FROM numbers(15) AS n INNER JOIN view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r) AS v ON n.number = v.x) SETTINGS query_plan_convert_join_to_in = 1;
WITH c AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(4)) SELECT count() FROM numbers(15) AS n INNER JOIN view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT a.x AS x FROM a JOIN a AS b ON a.r = b.r) AS v ON n.number = v.x INNER JOIN (SELECT c.x AS x FROM c JOIN c AS c2 ON c.r = c2.r) AS w ON n.number = w.x SETTINGS query_plan_convert_join_to_in = 1;

-- The IN inside the view becomes a join, whose right side is planned with its own safety net.
SELECT count() FROM numbers(15) WHERE number GLOBAL IN (SELECT x FROM view(WITH a AS MATERIALIZED (SELECT number AS x, rand64() AS r FROM numbers(10)) SELECT x FROM a WHERE r IN (SELECT r FROM a))) SETTINGS rewrite_in_to_join = 1;
