-- Tags: shard

-- Automatic materialization of a CTE must not change the result of the query.

SET enable_analyzer = 1;
-- A `GROUP BY` over a `MergeTree` table that may be done in order is not materialized automatically.
SET optimize_aggregation_in_order = 0;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;

DROP TABLE IF EXISTS t_auto_cte_source;
CREATE TABLE t_auto_cte_source (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_auto_cte_source VALUES (1), (2);

SELECT '-- equal CTEs in contexts with different settings do not share the result';
SELECT s FROM
(
    SELECT * FROM
    (
        WITH c AS (SELECT sum(x) AS s FROM t_auto_cte_source)
        SELECT s FROM c
        SETTINGS additional_table_filters = {'t_auto_cte_source': 'x = 1'}
    )
    UNION ALL
    SELECT * FROM
    (
        WITH c AS (SELECT sum(x) AS s FROM t_auto_cte_source)
        SELECT s FROM c
        SETTINGS additional_table_filters = {'t_auto_cte_source': 'x = 2'}
    )
)
ORDER BY s;

SELECT s FROM
(
    SELECT * FROM
    (
        WITH c AS (SELECT sum(x) AS s FROM t_auto_cte_source)
        SELECT s FROM c
        SETTINGS additional_table_filters = {'t_auto_cte_source': 'x = 1'}
    )
    UNION ALL
    SELECT * FROM
    (
        WITH c AS (SELECT sum(x) AS s FROM t_auto_cte_source)
        SELECT s FROM c
        SETTINGS additional_table_filters = {'t_auto_cte_source': 'x = 2'}
    )
)
ORDER BY s
SETTINGS enable_automatic_cte_materialization = 0;

SELECT '-- the same for a CTE declared as MATERIALIZED';
SELECT s FROM
(
    SELECT * FROM
    (
        WITH c AS MATERIALIZED (SELECT sum(x) AS s FROM t_auto_cte_source)
        SELECT s FROM c
        SETTINGS additional_table_filters = {'t_auto_cte_source': 'x = 1'}
    )
    UNION ALL
    SELECT * FROM
    (
        WITH c AS MATERIALIZED (SELECT sum(x) AS s FROM t_auto_cte_source)
        SELECT s FROM c
        SETTINGS additional_table_filters = {'t_auto_cte_source': 'x = 2'}
    )
)
ORDER BY s
SETTINGS enable_materialized_cte = 1;

SELECT '-- equal CTEs in contexts with the same settings share the result';
SELECT countIf(explain LIKE '%Materializ%') > 0 FROM (EXPLAIN
SELECT * FROM (WITH c AS (SELECT sum(x) AS s FROM t_auto_cte_source) SELECT s FROM c)
UNION ALL
SELECT * FROM (WITH c AS (SELECT sum(x) AS s FROM t_auto_cte_source) SELECT s FROM c));

DROP TABLE t_auto_cte_source;

-- The CTE returns 1 when it is calculated on a shard, and 0 when it is calculated on the initiator.
DROP TABLE IF EXISTS t_auto_cte_local;
CREATE TABLE t_auto_cte_local (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_auto_cte_local VALUES (0), (1);

SELECT '-- a subquery of IN inside a query to a remote table is calculated on the shards';
WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT k FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_local)
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
ORDER BY k
SETTINGS prefer_global_in_and_join = 0;

WITH t AS (SELECT toUInt64(queryID() != initialQueryID()) AS k FROM numbers(1) GROUP BY k)
SELECT k FROM remote('127.0.0.2', currentDatabase(), t_auto_cte_local)
WHERE k IN (SELECT k FROM t) OR k + 10 IN (SELECT k FROM t)
ORDER BY k
SETTINGS prefer_global_in_and_join = 0, enable_automatic_cte_materialization = 0;

SELECT '-- a CTE that reads a remote table is still materialized';
SELECT countIf(explain LIKE '%Materializ%') > 0 FROM (EXPLAIN
WITH t AS (SELECT k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_local) GROUP BY k)
SELECT a.k, a.c, b.c FROM t AS a INNER JOIN t AS b ON a.k = b.k);

WITH t AS (SELECT k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_auto_cte_local) GROUP BY k)
SELECT a.k, a.c, b.c FROM t AS a INNER JOIN t AS b ON a.k = b.k
ORDER BY a.k;

DROP TABLE t_auto_cte_local;
