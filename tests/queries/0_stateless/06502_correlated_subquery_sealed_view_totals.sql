-- A correlated subquery reading a sealed view (`SQL SECURITY NONE`) whose query has `WITH TOTALS`:
-- the view's plan is a nested plan of the read step, and its totals must not leak into the outer query.

SET enable_analyzer = 1;
SET allow_experimental_correlated_subqueries = 1;
SET enable_parallel_replicas = 0;

DROP VIEW IF EXISTS v_06502;
CREATE VIEW v_06502 SQL SECURITY NONE AS SELECT number AS n FROM numbers(3) GROUP BY n WITH TOTALS;

SELECT number FROM numbers(3) AS t
WHERE EXISTS (SELECT n FROM v_06502 WHERE n = t.number)
ORDER BY number FORMAT JSONCompact
SETTINGS output_format_write_statistics = 0;

SELECT number, (SELECT n FROM v_06502 WHERE n = t.number) AS s FROM numbers(3) AS t
ORDER BY number FORMAT JSONCompact
SETTINGS output_format_write_statistics = 0;

SELECT number FROM numbers(3) AS t
WHERE EXISTS (SELECT n FROM v_06502 WHERE n = t.number)
ORDER BY number FORMAT JSONCompact
SETTINGS output_format_write_statistics = 0, correlated_subqueries_use_in_memory_buffer = 0;

-- The outer query has its own totals: they are kept, and the subquery's totals do not add a second totals stream.
SELECT number FROM numbers(3) AS t GROUP BY number WITH TOTALS
HAVING EXISTS (SELECT n FROM v_06502 WHERE n = t.number)
ORDER BY number;

-- `Merge` plans its tables only after the filter push-down, so the totals of the view must be dropped
-- without knowing them at decorrelation.
DROP TABLE IF EXISTS m_06502;
CREATE TABLE m_06502 (n UInt64) ENGINE = Merge(currentDatabase(), '^v_06502$');

SELECT number FROM numbers(3) AS t
WHERE EXISTS (SELECT n FROM merge(currentDatabase(), '^v_06502$') WHERE n = t.number)
ORDER BY number FORMAT JSONCompact
SETTINGS output_format_write_statistics = 0;

SELECT number, (SELECT n FROM m_06502 WHERE n = t.number) AS s FROM numbers(3) AS t
ORDER BY number FORMAT JSONCompact
SETTINGS output_format_write_statistics = 0, correlated_subqueries_use_in_memory_buffer = 0;

SELECT number FROM numbers(3) AS t GROUP BY number WITH TOTALS
HAVING EXISTS (SELECT n FROM merge(currentDatabase(), '^v_06502$') WHERE n = t.number)
ORDER BY number;

-- Filters pass the step which drops the totals: the primary key of a table under `Merge` is still used.
DROP TABLE IF EXISTS t_06502;
CREATE TABLE t_06502 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_06502 SELECT number, number FROM numbers(1000);

SELECT countIf(explain LIKE '%DropTotalsAndExtremes%'), countIf(explain LIKE '%Condition: (k in (-Inf, 99])%')
FROM (EXPLAIN indexes = 1 SELECT number, (SELECT v FROM merge(currentDatabase(), '^t_06502$') WHERE k = t.number AND k < 100) AS s FROM numbers(3) AS t);

-- An aggregation drops the totals of its input itself, so the step is not needed above it.
SELECT countIf(explain LIKE '%DropTotalsAndExtremes%'), countIf(explain LIKE '%TotalsHaving%')
FROM (EXPLAIN SELECT number, (SELECT n FROM (SELECT n, count() FROM (SELECT number AS n FROM numbers(10) GROUP BY n WITH TOTALS) GROUP BY n) WHERE n = t.number) AS s FROM numbers(3) AS t);

-- A view inlined into the plan of a remote query sends the step to the shard.
DROP VIEW IF EXISTS r_06502;
CREATE VIEW r_06502 AS SELECT k FROM t_06502
WHERE EXISTS (SELECT 1 FROM (SELECT v FROM t_06502 WHERE v < 3 GROUP BY v WITH TOTALS) AS s WHERE s.v = t_06502.k);

SELECT countIf(explain LIKE '%DropTotalsAndExtremes%')
FROM (EXPLAIN distributed = 1 SELECT k FROM remote('127.0.0.2', currentDatabase(), r_06502)
      SETTINGS serialize_query_plan = 1, analyzer_inline_views = 1);
SELECT k FROM remote('127.0.0.2', currentDatabase(), r_06502) ORDER BY k
SETTINGS serialize_query_plan = 1, analyzer_inline_views = 1;

DROP VIEW r_06502;
DROP TABLE t_06502;
DROP TABLE m_06502;
DROP VIEW v_06502;
