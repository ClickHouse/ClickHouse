-- https://github.com/ClickHouse/ClickHouse/issues/136952
SET convert_query_to_cnf = 1, optimize_using_constraints = 1;

DROP TABLE IF EXISTS t_cnf_null;
CREATE TABLE t_cnf_null (id UInt32, x Nullable(Int32), s LowCardinality(Nullable(String)), b Nullable(Bool), i Int32)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cnf_null VALUES (1, 1, 'a', true, 1), (2, NULL, NULL, NULL, 2), (3, 2, 'b', false, 3);

SELECT 'equals', id FROM t_cnf_null WHERE (x = 1) OR NOT (x = 1) ORDER BY id;
SELECT 'less', id FROM t_cnf_null WHERE (x < 1) OR (x >= 1) ORDER BY id;
SELECT 'low_cardinality', id FROM t_cnf_null WHERE (s = 'a') OR NOT (s = 'a') ORDER BY id;
SELECT 'column', id FROM t_cnf_null WHERE b OR NOT b ORDER BY id;
SELECT 'prewhere', id FROM t_cnf_null PREWHERE (x = 1) OR NOT (x = 1) ORDER BY id;
SELECT 'having', id FROM t_cnf_null GROUP BY id HAVING (any(x) = 1) OR NOT (any(x) = 1) ORDER BY id;
SELECT 'join_use_nulls', t1.id FROM t_cnf_null AS t1 LEFT JOIN (SELECT 1 AS id, 5 AS y) AS t2 ON t1.id = t2.id
WHERE (t2.y = 5) OR NOT (t2.y = 5) ORDER BY t1.id SETTINGS join_use_nulls = 1;
SELECT 'mixed', id FROM t_cnf_null WHERE ((x = 1) OR NOT (x = 1)) AND ((i = 1) OR NOT (i = 1)) ORDER BY id;

-- An atom that cannot be NULL keeps being removed as always true.
SELECT 'not_nullable', count() FROM (EXPLAIN QUERY TREE SELECT id FROM t_cnf_null WHERE (i = 1) OR NOT (i = 1)) WHERE explain ILIKE '%WHERE%';
SELECT 'is_null', count() FROM (EXPLAIN QUERY TREE SELECT id FROM t_cnf_null WHERE isNull(x) OR NOT isNull(x)) WHERE explain ILIKE '%WHERE%';

DROP TABLE t_cnf_null;
