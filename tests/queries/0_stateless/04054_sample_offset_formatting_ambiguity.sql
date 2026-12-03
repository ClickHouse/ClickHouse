-- Verify that a query with both SAMPLE and a query-level OFFSET roundtrips
-- through formatting without the OFFSET being confused with SAMPLE OFFSET.

-- FROM-first: OFFSET is after SELECT, so it is a query-level OFFSET.
-- The AST must show Literal UInt64_10 as a child of SelectQuery (query-level offset),
-- NOT as a child of TableExpression (which would mean SAMPLE offset).
EXPLAIN AST FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10;

-- Verify `formatQuery` produces FROM-first syntax when SAMPLE + query-level OFFSET
-- coexist, so that re-parsing is unambiguous.
SELECT formatQuery('FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10');

-- When the OFFSET is a SAMPLE offset (SELECT-first), formatting should stay SELECT-first.
SELECT formatQuery('SELECT 1 FROM system.one SAMPLE 0.5 OFFSET 10');

-- The same inside INSERT and with SAMPLE on the last table of a join: the formatted query must format back to itself.
SELECT 'insert', formatQuery($$INSERT INTO t (a) (FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10)$$) AS f, formatQuery(f) = f;
SELECT 'insert from-first', formatQuery($$INSERT INTO t FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'union operand', formatQuery($$INSERT INTO t SELECT 1 UNION ALL (FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10)$$) AS f, formatQuery(f) = f;
SELECT 'except operand', formatQuery($$INSERT INTO t (FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10) EXCEPT SELECT 2$$) AS f, formatQuery(f) = f;
SELECT 'with', formatQuery($$WITH 1 AS y INSERT INTO t (FROM system.one SAMPLE 0.5 SELECT y OFFSET 10)$$) AS f, formatQuery(f) = f;
SELECT 'select settings', formatQuery($$INSERT INTO t (FROM system.one SAMPLE 0.5 SELECT 1 OFFSET 10 SETTINGS max_threads = 1)$$) AS f, formatQuery(f) = f;
SELECT 'comma join', formatQuery($$FROM system.one AS a, system.one AS b SAMPLE 0.5 SELECT 1 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'cross join', formatQuery($$FROM system.one AS a CROSS JOIN system.one AS b SAMPLE 0.5 SELECT 1 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'view comma join', formatQuery($$CREATE VIEW v AS FROM system.one AS a, system.one AS b SAMPLE 0.5 SELECT 1 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'infile table', formatQuery($$INSERT INTO t (FROM `infile` SAMPLE 0.5 SELECT 1 OFFSET 10)$$) AS f, formatQuery(f) = f;
SELECT formatQuery($$INSERT INTO t FROM infile SELECT 1$$);
SELECT 'insert where', formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 WHERE 1 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'insert sample offset', formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 OFFSET 0.5 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'where', formatQuery($$FROM system.one SAMPLE 0.5 SELECT 1 WHERE 1 OFFSET 10$$) AS f, formatQuery(f) = f;
