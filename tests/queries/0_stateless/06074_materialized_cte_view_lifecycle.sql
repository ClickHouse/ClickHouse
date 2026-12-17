SET enable_materialized_cte = 1;
SET enable_global_with_statement = 1;

-- Each invocation has its own snapshot, even when both view bodies are inlined.
CREATE VIEW v_once SQL SECURITY INVOKER AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u AS u, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b;
SELECT l.same, r.same, l.u = r.u FROM v_once AS l CROSS JOIN v_once AS r SETTINGS analyzer_inline_views = 0;
SELECT l.same, r.same, l.u = r.u FROM v_once AS l CROSS JOIN v_once AS r SETTINGS analyzer_inline_views = 1;
DROP VIEW v_once;

CREATE VIEW v_param AS
WITH m AS MATERIALIZED (SELECT {n:UInt64} AS x, generateUUIDv4() AS u)
SELECT a.x AS x, a.u AS u, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b;
SELECT l.x, r.x, l.same, r.same, l.u = r.u FROM v_param(n = 7) AS l CROSS JOIN v_param(n = 8) AS r;
DROP VIEW v_param;

CREATE VIEW v_nested_union AS
WITH a AS MATERIALIZED (SELECT generateUUIDv4() AS u), b AS MATERIALIZED (SELECT u, generateUUIDv4() AS v FROM a)
SELECT u, v FROM b UNION ALL SELECT u, v FROM b;
SELECT count(), uniqExact(u), uniqExact(v) FROM v_nested_union;
DROP VIEW v_nested_union;

CREATE VIEW v_remote AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u FROM cluster(test_cluster_two_shards, numbers(3)))
SELECT count() AS n FROM m AS a INNER JOIN m AS b ON a.u = b.u;
SELECT * FROM v_remote;
DROP VIEW v_remote;

-- Use an `Atomic` database for reloading definitions, `POPULATE` and refresh.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
USE {CLICKHOUSE_DATABASE_1:Identifier};

-- The view's column list replaces the expression alias before serialization.
CREATE VIEW v_renamed (b, hit) SQL SECURITY DEFINER AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT 42 AS m, a.u IN m FROM m AS a;
SELECT * FROM v_renamed FORMAT TSVWithNames;

-- Propagated and explicitly repeated declarations have the same stored representation.
CREATE VIEW v_union_auto AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u) SELECT u FROM m
UNION ALL
SELECT u FROM m;
CREATE VIEW v_union_explicit AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u) SELECT u FROM m
UNION ALL
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u) SELECT u FROM m;
SELECT count(), uniqExact(u) FROM v_union_auto;
SELECT count(), uniqExact(u) FROM v_union_explicit;

USE {CLICKHOUSE_DATABASE:Identifier};
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT * FROM v_renamed FORMAT TSVWithNames;
SELECT _table, count(), uniqExact(u) FROM merge(currentDatabase(), '^v_union_') GROUP BY _table ORDER BY _table;

CREATE TABLE src (x UInt64) ENGINE = Memory;
INSERT INTO src VALUES (1);
CREATE MATERIALIZED VIEW mv ENGINE = Memory POPULATE AS
WITH m AS MATERIALIZED (SELECT x, generateUUIDv4() AS u FROM src)
SELECT a.x AS k, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b;
ALTER TABLE mv MODIFY QUERY
WITH m AS MATERIALIZED (SELECT x + 10 AS x, generateUUIDv4() AS u FROM src)
SELECT a.x AS k, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b;
INSERT INTO src VALUES (2);
SELECT * FROM mv ORDER BY k;

CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY AS
WITH m AS MATERIALIZED (SELECT x, generateUUIDv4() AS u FROM src)
SELECT a.x AS k, a.u = b.u AS same FROM m AS a INNER JOIN m AS b ON a.x = b.x
SETTINGS enable_materialized_cte = 1;
SYSTEM REFRESH VIEW rmv;
SYSTEM WAIT VIEW rmv;
SELECT * FROM rmv ORDER BY k;

USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
