-- Automatic CTE materialization of a CTE reading a remote table follows the local table with the name of the remote table:
-- a CTE reading a plain table is materialized, but not one reading a view with `WITH TOTALS` or a table function on the shards.

SET enable_analyzer = 1;
-- A `GROUP BY` over a `MergeTree` table that may be done in order is not materialized automatically.
SET optimize_aggregation_in_order = 0;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;
SET serialize_query_plan = 0;
-- With `prefer_localhost_replica = 0` the totals of a view read through `remote` are not returned even when the CTE is inlined.
SET prefer_localhost_replica = 1;

DROP TABLE IF EXISTS t_auto_cte_remote_local;
DROP VIEW IF EXISTS v_auto_cte_remote_totals;
CREATE TABLE t_auto_cte_remote_local (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_auto_cte_remote_local VALUES (0), (1), (1);
CREATE VIEW v_auto_cte_remote_totals AS SELECT number % 2 AS n, count() AS c FROM numbers(4) GROUP BY n WITH TOTALS;

SELECT '-- a CTE reading a plain table on the shards is materialized';
SELECT countIf(explain LIKE '%Materializ%') > 0 FROM (EXPLAIN
WITH t AS (SELECT k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_remote_local) GROUP BY k)
SELECT a.k, a.c, b.c FROM t AS a INNER JOIN t AS b ON a.k = b.k);

WITH t AS (SELECT k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_remote_local) GROUP BY k)
SELECT a.k, a.c, b.c FROM t AS a INNER JOIN t AS b ON a.k = b.k
ORDER BY a.k;

SELECT '-- the totals of a view read on the shards are kept';
WITH t AS (SELECT DISTINCT * FROM remote('127.0.0.1', currentDatabase(), v_auto_cte_remote_totals))
SELECT a.n, a.c, b.n, b.c
FROM t AS a LEFT JOIN t AS b ON a.n = b.n
ORDER BY a.n
FORMAT TSVWithNames;

SELECT '-- the totals of a table function read on the shards are kept';
WITH t AS (SELECT DISTINCT * FROM remote('127.0.0.1', view(SELECT number % 2 AS n, count() AS c FROM numbers(4) GROUP BY n WITH TOTALS)))
SELECT a.n, a.c, b.n, b.c
FROM t AS a LEFT JOIN t AS b ON a.n = b.n
ORDER BY a.n
FORMAT TSVWithNames;

DROP VIEW v_auto_cte_remote_totals;
DROP TABLE t_auto_cte_remote_local;
