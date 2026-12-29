-- https://github.com/ClickHouse/ClickHouse/issues/124403
-- https://github.com/ClickHouse/ClickHouse/issues/140995
-- A filter with a condition and its negation matches no rows, also when the CNF reduction derives the pair.

SET convert_query_to_cnf = 1, optimize_using_constraints = 1;

DROP TABLE IF EXISTS t_cnf_contradiction;
DROP TABLE IF EXISTS t_cnf_contradiction_nullable;

CREATE TABLE t_cnf_contradiction (id UInt32, f UInt8, x Int32, y Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cnf_contradiction VALUES (0, 0, 0, 0), (1, 1, 1, 1), (2, 0, 2, 5);

SELECT 'not', count() FROM t_cnf_contradiction WHERE f AND NOT f;
SELECT 'equals', count() FROM t_cnf_contradiction WHERE x = 1 AND x <> 1;
SELECT 'less', count() FROM t_cnf_contradiction WHERE x >= 1 AND x < 1;
SELECT 'columns', count() FROM t_cnf_contradiction WHERE x = y AND x <> y;
SELECT 'and_other', count() FROM t_cnf_contradiction WHERE x = 1 AND x <> 1 AND y = 1;
SELECT 'resolved', count() FROM t_cnf_contradiction WHERE (x = 1 OR y = 5) AND (x <> 1 OR y = 5) AND y <> 5;
SELECT 'not_or', count() FROM t_cnf_contradiction WHERE NOT (x = 1 OR x <> 1);
SELECT 'prewhere', count() FROM t_cnf_contradiction PREWHERE x = 1 AND x <> 1;
SELECT 'having', count() FROM (SELECT id FROM t_cnf_contradiction GROUP BY id HAVING any(x) = 1 AND any(x) <> 1);
SELECT 'join', count() FROM t_cnf_contradiction AS a INNER JOIN t_cnf_contradiction AS b ON a.id = b.id WHERE a.x = 1 AND a.x <> 1;
SELECT 'join_subquery', count() FROM t_cnf_contradiction AS a INNER JOIN (SELECT id FROM t_cnf_contradiction) AS b ON a.id = b.id WHERE a.x = 1 AND a.x <> 1;

-- A reduction that leaves a clause keeps it.
SELECT 'kept', count() FROM t_cnf_contradiction WHERE (x = 1 OR y = 5) AND (x <> 1 OR y = 5);
SELECT 'or', count() FROM t_cnf_contradiction WHERE (x = 1 AND x <> 1) OR y = 5;

CREATE TABLE t_cnf_contradiction_nullable (id UInt32, n Nullable(Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cnf_contradiction_nullable VALUES (0, 0), (1, 1), (2, NULL);
SELECT 'nullable', count() FROM t_cnf_contradiction_nullable WHERE n = 1 AND n <> 1;

DROP TABLE t_cnf_contradiction;
DROP TABLE t_cnf_contradiction_nullable;
