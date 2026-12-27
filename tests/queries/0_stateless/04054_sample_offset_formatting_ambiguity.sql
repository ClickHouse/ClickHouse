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
SELECT 'infile select', formatQuery($$INSERT INTO t FROM infile SELECT 1$$);
SELECT 'insert where', formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 WHERE 1 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'insert sample offset', formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 OFFSET 0.5 OFFSET 10$$) AS f, formatQuery(f) = f;
SELECT 'where', formatQuery($$FROM system.one SAMPLE 0.5 SELECT 1 WHERE 1 OFFSET 10$$) AS f, formatQuery(f) = f;

-- Anything between the sample ratio and the standalone OFFSET keeps INSERT ... SELECT in SELECT-first form.
SELECT 'sep on', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one AS a JOIN system.one AS b SAMPLE 0.5 ON a.dummy = b.dummy OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep using', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one AS a JOIN system.one AS b SAMPLE 0.5 USING (dummy) OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep first table', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one AS a SAMPLE 0.5, system.one AS b OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep array join', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 ARRAY JOIN [1] AS x OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep stream', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 STREAM OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep aliases', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 (x) OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep prewhere', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 PREWHERE 1 OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep group by', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 GROUP BY 1 OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep group by all', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 GROUP BY ALL OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep with totals', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 WITH TOTALS OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep with rollup', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 WITH ROLLUP OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep with cube', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 WITH CUBE OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep having', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 HAVING 1 OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep window', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 WINDOW w AS (ORDER BY 1) OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep qualify', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 QUALIFY 1 OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep order by', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 ORDER BY 1 OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep shuffle', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 SHUFFLE OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
SELECT 'sep limit', startsWith(formatQuery($$INSERT INTO t SELECT 1 FROM system.one SAMPLE 0.5 LIMIT 1 OFFSET 10$$) AS f, 'INSERT INTO t SELECT'), formatQuery(f) = f;
