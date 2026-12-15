-- Automatic CTE materialization must not change the result of a query, also when the CTE or the query reads
-- a view through an `Alias` table or a SQL user-defined function, and when only some branches of the query read rows.

SET enable_analyzer = 1;
-- A `GROUP BY` over a `MergeTree` table that may be done in order is not materialized automatically.
SET optimize_aggregation_in_order = 0;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;

SELECT '-- the totals of a view read through an Alias table are kept';
DROP TABLE IF EXISTS a_auto_cte_totals;
DROP VIEW IF EXISTS v_auto_cte_totals;
CREATE VIEW v_auto_cte_totals AS SELECT number % 2 AS n, count() AS c FROM numbers(4) GROUP BY n WITH TOTALS;
CREATE TABLE a_auto_cte_totals ENGINE = Alias(currentDatabase(), v_auto_cte_totals);

WITH t AS (SELECT DISTINCT * FROM a_auto_cte_totals)
SELECT a.n, a.c, b.n, b.c
FROM t AS a LEFT JOIN t AS b ON a.n = b.n
ORDER BY a.n
FORMAT TSVWithNames;

DROP TABLE a_auto_cte_totals;
DROP VIEW v_auto_cte_totals;

SELECT '-- a subquery of IN inside a query to an Alias of a view reading a remote table is calculated on the shards';
-- See `06065_automatic_cte_materialization_views_and_empty_scopes`: `0` if the subquery is calculated at each place.
DROP TABLE IF EXISTS a_auto_cte_remote;
DROP VIEW IF EXISTS v_auto_cte_remote;
DROP TABLE IF EXISTS t_auto_cte_alias_local;
CREATE TABLE t_auto_cte_alias_local (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_auto_cte_alias_local VALUES (0), (1);
CREATE VIEW v_auto_cte_remote AS SELECT * FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_alias_local);
CREATE TABLE a_auto_cte_remote ENGINE = Alias(currentDatabase(), v_auto_cte_remote);

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM a_auto_cte_remote
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0;

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM a_auto_cte_remote
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0,
    enable_automatic_cte_materialization = 0;

-- The CTE is eligible for automatic materialization: it is materialized when the query reads the local table,
-- and the remote table read through the `Alias` of a view is what prevents it above.
SELECT countIf(explain LIKE '%MaterializingCTEs%')
FROM (EXPLAIN
    WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
    SELECT count()
    FROM t_auto_cte_alias_local
    WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t));

SELECT countIf(explain LIKE '%MaterializingCTEs%')
FROM (EXPLAIN
    WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
    SELECT count()
    FROM a_auto_cte_remote
    WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
    SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0);

DROP TABLE a_auto_cte_remote;
DROP VIEW v_auto_cte_remote;
DROP TABLE t_auto_cte_alias_local;

SELECT '-- two independent CTEs reading random values through a SQL UDF or an Alias table are calculated separately';
DROP FUNCTION IF EXISTS udf_06070_auto_cte_rand;
CREATE FUNCTION udf_06070_auto_cte_rand AS () -> rand64();

WITH x AS (SELECT max(r) AS r FROM view(SELECT udf_06070_auto_cte_rand() AS r FROM numbers(10)))
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT max(r) AS r FROM view(SELECT udf_06070_auto_cte_rand() AS r FROM numbers(10)))
    SELECT * FROM x
) AS b;

DROP FUNCTION udf_06070_auto_cte_rand;

DROP TABLE IF EXISTS a_auto_cte_random;
DROP VIEW IF EXISTS v_auto_cte_random;
CREATE VIEW v_auto_cte_random AS SELECT rand64() AS r FROM numbers(10);
CREATE TABLE a_auto_cte_random ENGINE = Alias(currentDatabase(), v_auto_cte_random);

WITH x AS (SELECT max(r) AS r FROM a_auto_cte_random)
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT max(r) AS r FROM a_auto_cte_random)
    SELECT * FROM x
) AS b;

DROP TABLE a_auto_cte_random;
DROP VIEW v_auto_cte_random;

SELECT '-- the CTE is not calculated when all of its references read no rows, while another branch does';
WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT s FROM t LIMIT 0
UNION ALL
SELECT s FROM t LIMIT 0
UNION ALL
SELECT toUInt64(7)
SETTINGS exact_rows_before_limit = 0;

SELECT '-- a set used above an aggregation of no rows is built';
WITH t AS (SELECT sum(number) AS s FROM numbers(2))
SELECT count() IN (SELECT s FROM t)
FROM (SELECT s FROM t LIMIT 0)
SETTINGS exact_rows_before_limit = 0;

WITH t AS MATERIALIZED (SELECT sum(number) AS s FROM numbers(2))
SELECT count() IN (SELECT s FROM t)
FROM (SELECT s FROM t LIMIT 0)
SETTINGS exact_rows_before_limit = 0, enable_materialized_cte = 1, enable_automatic_cte_materialization = 0;
