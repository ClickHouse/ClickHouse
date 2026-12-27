-- `rows_before_limit_at_least` counts the rows that reach the result, not the rows of the pipelines that only build
-- a join's build side or a materialized CTE.

SET exact_rows_before_limit = 1, output_format_write_statistics = 0, enable_materialized_cte = 1;
SET query_plan_join_swap_table = 'false';
SET format_template_row_format = '${0:Raw}';
SET format_template_resultset_format = '${data}{"rows_before_limit_at_least":${rows_before_limit:Raw}}\n';

-- A LIMIT BY on the build side of a hash join: 70 joined rows.
SELECT '' FROM (SELECT number % 7 AS k FROM numbers(35)) AS l
INNER JOIN (SELECT number % 7 AS k FROM numbers(30) LIMIT 2 BY k) AS r ON l.k = r.k
LIMIT 1 SETTINGS join_algorithm = 'hash' FORMAT Template;
-- The same for a block nested loop join: 70 joined rows.
SELECT '' FROM numbers(5) AS l
LEFT JOIN (SELECT number FROM numbers(30) LIMIT 2 BY number % 7) AS r ON l.number < r.number + 100
LIMIT 1 SETTINGS join_algorithm = 'direct,parallel_hash,hash' FORMAT Template;
-- LIMIT BY and LIMIT in a materialized CTE: 5 rows read from it.
WITH t AS MATERIALIZED (SELECT number FROM numbers(20) LIMIT 2 BY number % 5 LIMIT 8)
SELECT '' FROM (SELECT number FROM t WHERE number < 3 UNION ALL SELECT number FROM t WHERE number < 2)
LIMIT 1 FORMAT Template;

-- No LIMIT in the query: no `rows_before_limit_at_least`. The CTE is read twice, so it is materialized, not inlined.
SELECT count() FROM (SELECT number % 7 AS k FROM numbers(35)) AS l
INNER JOIN (SELECT number % 7 AS k FROM numbers(10) LIMIT 3) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash' FORMAT JSONCompact;
SELECT count() FROM numbers(5) AS l
LEFT JOIN (SELECT number FROM numbers(30) LIMIT 3) AS r ON l.number < r.number + 100
SETTINGS join_algorithm = 'direct,parallel_hash,hash' FORMAT JSONCompact;
WITH t AS MATERIALIZED (SELECT number FROM numbers(20) LIMIT 3)
SELECT sum(number) FROM (SELECT number FROM t UNION ALL SELECT number FROM t) FORMAT JSONCompact;

-- The cases above go through these processors.
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT '' FROM (SELECT number % 7 AS k FROM numbers(35)) AS l
    INNER JOIN (SELECT number % 7 AS k FROM numbers(30) LIMIT 2 BY k) AS r ON l.k = r.k
    LIMIT 1 SETTINGS join_algorithm = 'hash')
WHERE explain ILIKE '%FillingRightJoinSide%';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT '' FROM numbers(5) AS l
    LEFT JOIN (SELECT number FROM numbers(30) LIMIT 2 BY number % 7) AS r ON l.number < r.number + 100
    LIMIT 1 SETTINGS join_algorithm = 'direct,parallel_hash,hash')
WHERE explain ILIKE '%BlockNestedLoopBuild%';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE WITH t AS MATERIALIZED (SELECT number FROM numbers(20) LIMIT 2 BY number % 5 LIMIT 8)
    SELECT '' FROM (SELECT number FROM t WHERE number < 3 UNION ALL SELECT number FROM t WHERE number < 2)
    LIMIT 1)
WHERE explain ILIKE '%MaterializingCTETransform%';
