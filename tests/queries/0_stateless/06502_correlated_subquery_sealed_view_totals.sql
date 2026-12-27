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

DROP VIEW v_06502;
