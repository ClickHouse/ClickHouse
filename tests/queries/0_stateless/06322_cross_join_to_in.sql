-- The tables of a CROSS JOIN that only filter the result of `min`, `max` or `DISTINCT` through a single equality are replaced with `IN`.

SET enable_analyzer = 1;
SET optimize_cross_join_to_exists = 1;
SET optimize_cross_join_to_in = 1;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;
DROP TABLE IF EXISTS dim2;

CREATE TABLE fact (id UInt64, dim_id Nullable(UInt32), dim2_id UInt32, f Float64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO fact SELECT number, if(number % 7 = 0, NULL, number % 20), number % 5, number % 4, number FROM numbers(1000);

CREATE TABLE dim (id UInt32, name String, wide_id Int64, f Float64) ENGINE = MergeTree ORDER BY id;
INSERT INTO dim SELECT number, toString(number % 3), number, number FROM numbers(10);
INSERT INTO dim SELECT number, 'duplicate', number, number FROM numbers(5);

CREATE TABLE dim2 (id UInt32, kind String) ENGINE = MergeTree ORDER BY id;
INSERT INTO dim2 SELECT number, if(number < 2, 'a', 'b') FROM numbers(5);

SELECT '-- A dimension table that only filters the result';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT min(fact.v), max(fact.v) FROM fact, dim WHERE fact.dim_id = dim.id AND dim.name = '1';
SELECT min(fact.v), max(fact.v) FROM fact, dim WHERE fact.dim_id = dim.id AND dim.name = '1';
SELECT min(fact.v), max(fact.v) FROM fact, dim WHERE fact.dim_id = dim.id AND dim.name = '1' SETTINGS optimize_cross_join_to_in = 0;
SELECT DISTINCT fact.dim2_id FROM fact, dim WHERE dim.id = fact.dim_id AND dim.name = 'duplicate' ORDER BY 1;
SELECT DISTINCT fact.dim2_id FROM fact, dim WHERE dim.id = fact.dim_id AND dim.name = 'duplicate' ORDER BY 1 SETTINGS optimize_cross_join_to_in = 0;

SELECT '-- Several dimension tables';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(fact.v) FROM fact, dim, dim2 WHERE fact.dim_id = dim.id AND fact.dim2_id = dim2.id AND dim2.kind = 'a' AND dim.name = '2';
SELECT max(fact.v) FROM fact, dim, dim2 WHERE fact.dim_id = dim.id AND fact.dim2_id = dim2.id AND dim2.kind = 'a' AND dim.name = '2';
SELECT max(fact.v) FROM fact, dim, dim2 WHERE fact.dim_id = dim.id AND fact.dim2_id = dim2.id AND dim2.kind = 'a' AND dim.name = '2' SETTINGS optimize_cross_join_to_in = 0;

SELECT '-- A chain: only the last table is replaced';
SELECT max(fact.v) FROM fact, dim, dim2 WHERE fact.dim_id = dim.id AND dim.id = dim2.id AND dim2.kind = 'b';
SELECT max(fact.v) FROM fact, dim, dim2 WHERE fact.dim_id = dim.id AND dim.id = dim2.id AND dim2.kind = 'b' SETTINGS optimize_cross_join_to_in = 0;

SELECT '-- Not replaced: a different type, a float, two conditions, or a column of the table in the result';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(fact.v) FROM fact, dim WHERE fact.dim_id = dim.wide_id;
SELECT max(fact.v) FROM fact, dim WHERE fact.f = dim.f AND dim.id < 2;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(fact.v) FROM fact, dim WHERE fact.dim_id = dim.id AND fact.dim2_id = dim.id;
SELECT max(fact.v) FROM fact, dim WHERE fact.dim_id = dim.id AND fact.dim2_id = dim.id;
SELECT max(dim.name) FROM fact, dim WHERE fact.dim_id = dim.id;
SELECT count() FROM fact, dim WHERE fact.dim_id = dim.id;

SELECT '-- NULL keys do not match';
SELECT count() FROM (SELECT DISTINCT fact.id FROM fact, dim WHERE fact.dim_id = dim.id);
SELECT count() FROM (SELECT DISTINCT fact.id FROM fact, dim WHERE fact.dim_id = dim.id) SETTINGS optimize_cross_join_to_in = 0;
SELECT count() FROM (SELECT DISTINCT fact.id FROM fact, dim WHERE fact.dim_id = dim.id) SETTINGS transform_null_in = 1;

DROP TABLE fact;
DROP TABLE dim;
DROP TABLE dim2;
