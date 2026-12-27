-- `CREATE OR REPLACE TEMPORARY VIEW` must reject a query that would refer to the new view itself once it takes the name.

CREATE TEMPORARY VIEW a AS SELECT 1 AS x;

-- A direct reference to the view being replaced.
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM a; -- { serverError INFINITE_LOOP }
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM (SELECT x FROM a) UNION ALL SELECT 2; -- { serverError INFINITE_LOOP }
SELECT * FROM a;

-- A reference through another temporary view.
CREATE TEMPORARY VIEW b AS SELECT x + 10 AS x FROM a;
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM b; -- { serverError INFINITE_LOOP }
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT 1 AS x WHERE x IN (SELECT x FROM b); -- { serverError INFINITE_LOOP }
SELECT * FROM a;
SELECT * FROM b;

-- A common table expression with the same name is not a reference to the view.
CREATE OR REPLACE TEMPORARY VIEW a AS WITH a AS (SELECT 3 AS x) SELECT * FROM a;
SELECT * FROM a;
SELECT * FROM b;

-- A common table expression hides the name only in the `SELECT` that declares it, not in its own body,
-- in an enclosing query, or in a sibling subquery.
CREATE OR REPLACE TEMPORARY VIEW a AS WITH a AS (SELECT * FROM a) SELECT * FROM a; -- { serverError INFINITE_LOOP }
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM a UNION ALL SELECT * FROM (WITH a AS (SELECT 2 AS x) SELECT * FROM a); -- { serverError INFINITE_LOOP }
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM (SELECT * FROM a) UNION ALL SELECT * FROM (WITH a AS (SELECT 2 AS x) SELECT * FROM a); -- { serverError INFINITE_LOOP }
SELECT * FROM a;
-- In a `WITH RECURSIVE`, only a common table expression with a union as its body is recursive; the body of
-- the others does not see the expression itself.
CREATE OR REPLACE TEMPORARY VIEW a AS WITH RECURSIVE a AS (SELECT * FROM a) SELECT * FROM a; -- { serverError INFINITE_LOOP }
CREATE OR REPLACE TEMPORARY VIEW a AS WITH RECURSIVE a AS (SELECT 6 AS x UNION ALL SELECT x + 1 FROM a WHERE x < 7) SELECT * FROM a ORDER BY x;
SELECT * FROM a;
-- A nested subquery and the other common table expressions of the same `WITH` see the expression.
CREATE OR REPLACE TEMPORARY VIEW a AS WITH a AS (SELECT 4 AS x), c AS (SELECT * FROM a) SELECT * FROM (SELECT * FROM c);
SELECT * FROM a;

-- A reference through a persistent view. The query of `v2_06070` stores the qualified name of `v_06070`.
CREATE VIEW v_06070 AS SELECT * FROM a;
CREATE VIEW v2_06070 AS SELECT * FROM v_06070;
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM v_06070; -- { serverError INFINITE_LOOP }
CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM v2_06070; -- { serverError INFINITE_LOOP }
SELECT * FROM a;
DROP VIEW v2_06070;
DROP VIEW v_06070;

-- A permanent table with the same name, when no temporary object has it yet, is not a reference to the view.
CREATE TABLE t_06070 (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_06070 VALUES (5);
CREATE OR REPLACE TEMPORARY VIEW t_06070 AS SELECT * FROM t_06070;
SELECT * FROM t_06070;
-- Now the name refers to the temporary view.
CREATE OR REPLACE TEMPORARY VIEW t_06070 AS SELECT * FROM t_06070; -- { serverError INFINITE_LOOP }
SELECT * FROM t_06070;

DROP TEMPORARY VIEW t_06070;
SELECT * FROM t_06070;
DROP TABLE t_06070;
DROP TEMPORARY VIEW b;
DROP TEMPORARY VIEW a;
