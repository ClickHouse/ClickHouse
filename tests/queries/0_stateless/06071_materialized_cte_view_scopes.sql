-- The expanded operand of `IN` also defines an expression alias.
SET enable_materialized_cte = 0;
CREATE VIEW v_alias AS
WITH m AS MATERIALIZED (SELECT 1 AS x)
SELECT 1 IN (m AS q) AS hit, q AS value;
SELECT * FROM v_alias;
SET enable_materialized_cte = 1;
SELECT * FROM v_alias;
DROP VIEW v_alias;

-- The declaration's setting wins over the settings at both reference sites.
CREATE VIEW v_setting AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u = b.u AS same
FROM (SELECT u FROM m SETTINGS enable_materialized_cte = 0) AS a
CROSS JOIN (SELECT u FROM m SETTINGS enable_materialized_cte = 0) AS b
SETTINGS enable_materialized_cte = 1;
SELECT * FROM v_setting;

CREATE OR REPLACE VIEW v_setting AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u = b.u AS same
FROM (SELECT u FROM m SETTINGS enable_materialized_cte = 1) AS a
CROSS JOIN (SELECT u FROM m SETTINGS enable_materialized_cte = 1) AS b
SETTINGS enable_materialized_cte = 0;
SELECT * FROM v_setting;
DROP VIEW v_setting;

-- Neither ordinary declaration belongs to the unused outer `m`, despite identical bodies.
CREATE VIEW v_shadow AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u = b.u AS same
FROM (WITH m AS (SELECT generateUUIDv4() AS u) SELECT u FROM m) AS a
CROSS JOIN (WITH m AS (SELECT generateUUIDv4() AS u) SELECT u FROM m) AS b;
SELECT * FROM v_shadow;
DROP VIEW v_shadow;

-- Both declarations are reused, but each has its own materialization.
CREATE VIEW v_independent AS
WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
SELECT a.u = b.u AS outer_same, q.u = q.v AS inner_same, a.u = q.u AS across_scopes
FROM m AS a CROSS JOIN m AS b
CROSS JOIN
(
    WITH m AS MATERIALIZED (SELECT generateUUIDv4() AS u)
    SELECT c.u AS u, d.u AS v FROM m AS c CROSS JOIN m AS d
) AS q;
SELECT * FROM v_independent;
DROP VIEW v_independent;

-- The ordinary CTE retains its binding even when the reader disables global `WITH`.
-- A physical table, a table alias and a column all compete for the name `m`.
CREATE TABLE m (x UInt8) ENGINE = Memory;
INSERT INTO m VALUES (99);
CREATE VIEW v_names AS
WITH m AS MATERIALIZED (SELECT 2 AS x), d AS (SELECT x FROM m)
SELECT m.m AS col, d.x AS cte, d.x IN m AS hit
FROM (SELECT 1 AS m) AS m CROSS JOIN d;
SELECT * FROM v_names;
USE default;
SELECT * FROM {CLICKHOUSE_DATABASE:Identifier}.v_names SETTINGS enable_global_with_statement = 0;
USE {CLICKHOUSE_DATABASE:Identifier};
DROP VIEW v_names;
DROP TABLE m;

SET analyzer_compatibility_join_using_top_level_identifier = 1;
CREATE VIEW v_using AS
WITH m AS MATERIALIZED (SELECT 2 AS x)
SELECT a.x = 2 AS hit, a.x AS value
FROM m AS a INNER JOIN (SELECT 1 AS hit) AS b USING (hit) WHERE a.x IN m;
SELECT * FROM v_using;
DROP VIEW v_using;

-- Each sibling's own `m` is reusable even though their bodies differ.
CREATE VIEW v_different AS
WITH m AS MATERIALIZED (SELECT 1 AS n, generateUUIDv4() AS u)
SELECT a.n AS n, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b
UNION ALL
WITH m AS MATERIALIZED (SELECT 2 AS n, generateUUIDv4() AS u)
SELECT a.n AS n, a.u = b.u AS same FROM m AS a CROSS JOIN m AS b;
SELECT * FROM v_different ORDER BY n;
DROP VIEW v_different;

-- Identical bodies of `b` must not share across different bindings of `a`.
CREATE VIEW v_dependencies AS
WITH a AS MATERIALIZED (SELECT generateUUIDv4() AS u), b AS MATERIALIZED (SELECT u FROM a)
SELECT b.u AS u, a.u = b.u AS same FROM a CROSS JOIN b
UNION ALL
WITH a AS (SELECT generateUUIDv4() AS u), b AS MATERIALIZED (SELECT u FROM a)
SELECT b.u AS u, a.u = b.u AS same FROM a CROSS JOIN b;
SELECT uniqExact(u), sum(same) FROM v_dependencies;
DROP VIEW v_dependencies;
