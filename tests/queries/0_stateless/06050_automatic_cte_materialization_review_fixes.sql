-- Automatic CTE materialization must not change the result of a query.

SET enable_analyzer = 1;
-- A `GROUP BY` over a `MergeTree` table that may be done in order is not materialized automatically.
SET optimize_aggregation_in_order = 0;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;

SELECT '-- the query discards all rows: the CTE is not calculated';
WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT * FROM (SELECT s FROM t UNION ALL SELECT s FROM t)
LIMIT 0
SETTINGS exact_rows_before_limit = 0;

WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT * FROM (SELECT s FROM t UNION ALL SELECT s FROM t)
WHERE 0;

WITH t AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1))
SELECT * FROM (SELECT s FROM t UNION ALL SELECT s FROM t)
LIMIT 0
SETTINGS exact_rows_before_limit = 1; -- { serverError ILLEGAL_DIVISION }

SELECT '-- two independent CTEs with the same name and body are calculated separately';
WITH x AS (SELECT rand64() AS r FROM numbers(1) GROUP BY number)
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT rand64() AS r FROM numbers(1) GROUP BY number)
    SELECT * FROM x
) AS b;

SELECT '-- the references to the same CTE from different subqueries share its result';
WITH t AS (SELECT rand64() AS r FROM numbers(10) GROUP BY number)
SELECT count() FROM t WHERE r IN (SELECT r FROM t);

SELECT '-- the totals of a view read by the CTE are kept';
WITH t AS
(
    SELECT DISTINCT *
    FROM view(SELECT number % 2 AS n, count() AS c FROM numbers(4) GROUP BY n WITH TOTALS)
)
SELECT a.n, a.c, b.n, b.c
FROM t AS a LEFT JOIN t AS b ON a.n = b.n
ORDER BY a.n
FORMAT TSVWithNames;

DROP VIEW IF EXISTS v_auto_cte_totals_nested;
DROP VIEW IF EXISTS v_auto_cte_totals;
CREATE VIEW v_auto_cte_totals AS SELECT number % 2 AS n, count() AS c FROM numbers(4) GROUP BY n WITH TOTALS;
CREATE VIEW v_auto_cte_totals_nested AS SELECT * FROM v_auto_cte_totals;

WITH t AS (SELECT DISTINCT * FROM v_auto_cte_totals_nested)
SELECT a.n, a.c, b.n, b.c
FROM t AS a LEFT JOIN t AS b ON a.n = b.n
ORDER BY a.n
FORMAT TSVWithNames;

DROP VIEW v_auto_cte_totals_nested;
DROP VIEW v_auto_cte_totals;

SELECT '-- a subquery of IN inside a query to a subquery reading a remote table is calculated on the shards';
-- The filter is applied both on the initiator and, pushed down, on the shard. Calculated at each place, the subquery
-- of `IN` returns `0` on the initiator and `1` on the shard, so no row passes both; calculated once on the initiator
-- and sent to the shard (as a materialized CTE would be), it returns `0` at both places.
DROP TABLE IF EXISTS t_auto_cte_review_local;
CREATE TABLE t_auto_cte_review_local (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_auto_cte_review_local VALUES (0), (1);

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM (SELECT * FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_review_local))
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0;

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT count()
FROM (SELECT * FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_review_local))
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
SETTINGS prefer_global_in_and_join = 0, prefer_localhost_replica = 0, make_distributed_plan = 0, serialize_query_plan = 0, enable_parallel_replicas = 0, enable_automatic_cte_materialization = 0;

DROP TABLE t_auto_cte_review_local;
