-- Automatic CTE materialization must not change the result of the query, nor make it do more work.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;
SET serialize_query_plan = 0;

SELECT '-- a CTE read only by another CTE whose every read is cut off is not calculated';
WITH
    a AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1)),
    b AS (SELECT max(s) AS v FROM a)
SELECT v FROM b LIMIT 0
UNION ALL
SELECT v FROM b LIMIT 0
UNION ALL
SELECT toUInt64(7)
SETTINGS exact_rows_before_limit = 0;

SELECT '-- the same CTE is calculated when another reference reads it';
WITH
    a AS (SELECT sum(number) AS s FROM numbers(3)),
    b AS (SELECT max(s) AS v FROM a)
SELECT v FROM b LIMIT 0
UNION ALL
SELECT v FROM b LIMIT 0
UNION ALL
SELECT s FROM a
SETTINGS exact_rows_before_limit = 0;

SELECT '-- DISTINCT streams its result: a reference reading a prefix does not calculate the rest';
WITH t AS (SELECT DISTINCT intDiv(1, 1 - toInt64(number)) AS s FROM numbers(2))
SELECT s FROM t LIMIT 1
UNION ALL
SELECT s FROM t LIMIT 1
SETTINGS max_block_size = 1, exact_rows_before_limit = 0;

SELECT '-- the same for a window function';
WITH t AS (SELECT intDiv(1, 1 - toInt64(number)) AS s, row_number() OVER () AS rn FROM numbers(2))
SELECT s, rn FROM t LIMIT 1
UNION ALL
SELECT s, rn FROM t LIMIT 1
SETTINGS max_block_size = 1, max_threads = 1, exact_rows_before_limit = 0;

SELECT '-- and for an unbounded source';
WITH t AS (SELECT DISTINCT number FROM system.numbers)
SELECT number FROM t LIMIT 1
UNION ALL
SELECT number FROM t LIMIT 1
SETTINGS max_threads = 1;

SELECT '-- QUALIFY alone does not make a CTE materialized';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM (EXPLAIN
WITH t AS (SELECT number, row_number() OVER (ORDER BY number) AS r FROM numbers(10) QUALIFY r <= 2)
SELECT count() FROM t UNION ALL SELECT count() FROM t);

SELECT '-- an aggregation is materialized when the references use only its keys: they are calculated anyway';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM (EXPLAIN
WITH c AS (SELECT number % 100 AS k FROM numbers(1000) GROUP BY k)
SELECT count() FROM c UNION ALL SELECT count() FROM c);

SELECT '-- but it is inlined when an aggregate that is not used can be skipped';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM (EXPLAIN
WITH c AS (SELECT number % 100 AS k, count() AS n FROM numbers(1000) GROUP BY k)
SELECT count() FROM c UNION ALL SELECT count() FROM c);

SELECT '-- the same CTE over a remote table in two definitions is not merged: the shards can compute it differently';
DROP TABLE IF EXISTS t_auto_cte_remote_twin;
CREATE TABLE t_auto_cte_remote_twin (r UInt64) ENGINE = MergeTree ORDER BY r;
INSERT INTO t_auto_cte_remote_twin VALUES (1), (2);
SELECT countIf(explain LIKE '%Materializing CTE%') FROM (EXPLAIN
WITH x AS (SELECT max(r) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_remote_twin))
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT max(r) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_remote_twin))
    SELECT * FROM x
) AS b);

SELECT '-- a single definition over a remote table is still materialized';
SELECT countIf(explain LIKE '%Materializing CTE%') > 0 FROM (EXPLAIN
WITH x AS (SELECT max(r) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_remote_twin))
SELECT a.r = b.r FROM x AS a CROSS JOIN x AS b);
DROP TABLE t_auto_cte_remote_twin;
