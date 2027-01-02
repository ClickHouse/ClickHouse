-- Automatic CTE materialization must not change the result of a query, also when the CTE or the query reads
-- a view or a `Merge` table, whose queries are not a part of the query tree.

SET enable_analyzer = 1;
-- A `GROUP BY` over a `MergeTree` table that may be done in order is not materialized automatically.
SET optimize_aggregation_in_order = 0;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;

SELECT '-- the totals of a view read through a Merge table are kept';
DROP VIEW IF EXISTS v_auto_cte_merge_totals;
CREATE VIEW v_auto_cte_merge_totals AS SELECT number % 2 AS n, count() AS c FROM numbers(4) GROUP BY n WITH TOTALS;

WITH t AS (SELECT DISTINCT * FROM merge(currentDatabase(), '^v_auto_cte_merge_totals$'))
SELECT a.n, a.c, b.n, b.c
FROM t AS a LEFT JOIN t AS b ON a.n = b.n
ORDER BY a.n
FORMAT TSVWithNames;

DROP VIEW v_auto_cte_merge_totals;

SELECT '-- a subquery of IN inside a query to a view reading a remote table is calculated on the shards';
-- The filter is applied both on the initiator and, pushed down, on the shard. Calculated at each place, the subquery
-- of `IN` returns `0` on the initiator and `1` on the shard, so no row passes both; calculated once on the initiator
-- and sent to the shard (as a materialized CTE would be), it returns `0` at both places.
DROP VIEW IF EXISTS v_auto_cte_remote;
DROP TABLE IF EXISTS t_auto_cte_views_local;
CREATE TABLE t_auto_cte_views_local (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_auto_cte_views_local VALUES (0), (1);
CREATE VIEW v_auto_cte_remote AS SELECT * FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_views_local);

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM view(SELECT * FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_views_local))
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0;

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM v_auto_cte_remote
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0;

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM v_auto_cte_remote
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0,
    enable_automatic_cte_materialization = 0;

DROP VIEW v_auto_cte_remote;
DROP TABLE t_auto_cte_views_local;

SELECT '-- two independent CTEs reading random values from a view are calculated separately';
WITH x AS (SELECT max(r) AS r FROM view(SELECT rand64() AS r FROM numbers(10)))
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT max(r) AS r FROM view(SELECT rand64() AS r FROM numbers(10)))
    SELECT * FROM x
) AS b;

DROP VIEW IF EXISTS v_auto_cte_random;
CREATE VIEW v_auto_cte_random AS SELECT rand64() AS r FROM numbers(10);

WITH x AS (SELECT max(r) AS r FROM v_auto_cte_random)
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT max(r) AS r FROM v_auto_cte_random)
    SELECT * FROM x
) AS b;

DROP VIEW v_auto_cte_random;

SELECT '-- the CTE is not calculated when all of its references read no rows';
WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT a.s
FROM (SELECT s FROM t LIMIT 0) AS a
INNER JOIN (SELECT s FROM t LIMIT 0) AS b ON a.s = b.s
SETTINGS exact_rows_before_limit = 0;

WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT count() FROM (SELECT s FROM t LIMIT 0)
UNION ALL
SELECT count() FROM (SELECT s FROM t LIMIT 0)
SETTINGS exact_rows_before_limit = 0;

WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT a.s
FROM (SELECT s FROM t WHERE 0) AS a
INNER JOIN (SELECT s FROM t WHERE 0) AS b ON a.s = b.s;

SELECT '-- the CTE is calculated when one of its references reads rows';
WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT * FROM (SELECT s FROM t LIMIT 0)
UNION ALL
SELECT s FROM t
SETTINGS exact_rows_before_limit = 0; -- { serverError ILLEGAL_DIVISION }
