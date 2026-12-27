-- Tags: distributed

-- `ORDER BY ... LIMIT` over a view is pushed into the query of the view by the name of the output column.
-- The name of an expression without an alias, such as `plus(a, 1)`, is not visible there,
-- or belongs to a source column.

-- The other pushdown for views over `Distributed` tables does not go through that rewrite.
SET optimize_trivial_view_pushdown_to_distributed = 0;

CREATE TABLE t_clash (a UInt64, `plus(a, 1)` UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_clash VALUES (1, 999), (2, 1);
CREATE VIEW v_clash AS SELECT a + 1, a FROM t_clash;
SELECT 'source column with the same name', * FROM v_clash ORDER BY `plus(a, 1)` DESC LIMIT 1;

CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t VALUES (1, 100), (2, 50), (3, 50);

CREATE VIEW v_function AS SELECT a + 1, b FROM t;
SELECT 'function', * FROM v_function ORDER BY `plus(a, 1)` DESC LIMIT 1;
SELECT 'two keys', * FROM v_function ORDER BY b, `plus(a, 1)` DESC LIMIT 1;

CREATE VIEW v_literal AS SELECT 1, a FROM t;
SELECT 'literal', * FROM v_literal ORDER BY `1`, a DESC LIMIT 1;

CREATE VIEW v_apply AS SELECT * APPLY (toString) FROM t;
SELECT 'APPLY', * FROM v_apply ORDER BY `toString(a)` DESC LIMIT 1;

-- The key is still pushed when its name means the output column in the query of the view.
CREATE TABLE t_local (id UInt64, tup Tuple(x UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_local SELECT number, tuple(100 - number) FROM numbers(10);
CREATE TABLE t_dist AS t_local ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_local);

CREATE VIEW v_alias AS SELECT id + 1 AS x FROM t_dist;
SELECT 'alias', count() > 0 FROM (EXPLAIN SELECT * FROM v_alias ORDER BY x LIMIT 3) WHERE explain LIKE '%Merge sorted streams%';
SELECT * FROM v_alias ORDER BY x LIMIT 3;

CREATE VIEW v_shadow AS SELECT toUInt64(10 - id) AS id FROM t_dist;
SELECT 'alias over a source column', count() > 0 FROM (EXPLAIN SELECT * FROM v_shadow ORDER BY id LIMIT 3) WHERE explain LIKE '%Merge sorted streams%';
SELECT * FROM v_shadow ORDER BY id LIMIT 3;

CREATE VIEW v_subcolumn AS SELECT tup.x FROM t_dist;
SELECT 'subcolumn', count() > 0 FROM (EXPLAIN SELECT * FROM v_subcolumn ORDER BY `tup.x` LIMIT 3) WHERE explain LIKE '%Merge sorted streams%';
SELECT * FROM v_subcolumn ORDER BY `tup.x` LIMIT 3;

-- The optimization below removes the second key, because it is a function of the first one.
CREATE VIEW v_redundant AS SELECT id, -id AS x FROM t_dist;
SELECT 'redundant key', count() > 0 FROM (EXPLAIN SELECT * FROM v_redundant ORDER BY id, x LIMIT 3 SETTINGS optimize_redundant_functions_in_order_by = 1) WHERE explain LIKE '%Merge sorted streams%';
SELECT * FROM v_redundant ORDER BY id, x LIMIT 3;

CREATE VIEW v_unaliased AS SELECT id + 1 FROM t_dist;
SELECT 'not pushed', count() = 0 FROM (EXPLAIN SELECT * FROM v_unaliased ORDER BY `plus(id, 1)` LIMIT 3) WHERE explain LIKE '%Merge sorted streams%';
SELECT * FROM v_unaliased ORDER BY `plus(id, 1)` LIMIT 3;

DROP VIEW v_unaliased;
DROP VIEW v_redundant;
DROP VIEW v_subcolumn;
DROP VIEW v_shadow;
DROP VIEW v_alias;
DROP VIEW v_apply;
DROP VIEW v_literal;
DROP VIEW v_function;
DROP VIEW v_clash;
DROP TABLE t_dist;
DROP TABLE t_local;
DROP TABLE t;
DROP TABLE t_clash;
