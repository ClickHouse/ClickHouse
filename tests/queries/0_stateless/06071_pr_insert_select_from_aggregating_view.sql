-- Tags: no-fasttest

-- `INSERT SELECT` with `parallel_distributed_insert_select = 2` is executed by every replica on its share of the data.
-- A view that aggregates is read with parallel replicas below the merge of the aggregation, so distributing the insert
-- would make every replica insert its own partial result. Such an insert is executed on the initiator.

DROP TABLE IF EXISTS t_06071_source;
DROP TABLE IF EXISTS t_06071_target SYNC;
DROP VIEW IF EXISTS v_06071;
DROP VIEW IF EXISTS v_06071_parameterized;

CREATE TABLE t_06071_source (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_06071_source SELECT number FROM numbers(1000);
CREATE VIEW v_06071 AS SELECT count() AS c, sum(n) AS s FROM t_06071_source;
CREATE VIEW v_06071_parameterized AS SELECT count() AS c, sum(n) AS s FROM t_06071_source WHERE n < {limit:UInt64};
CREATE TABLE t_06071_target (c UInt64, s UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06071_target', '1') ORDER BY c;

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0,
    parallel_distributed_insert_select = 2;

INSERT INTO t_06071_target SELECT * FROM v_06071 SETTINGS parallel_replicas_local_plan = 0;
INSERT INTO t_06071_target SELECT * FROM v_06071 SETTINGS parallel_replicas_local_plan = 1;
INSERT INTO t_06071_target SELECT * FROM v_06071_parameterized(limit = 100) SETTINGS parallel_replicas_local_plan = 0;
INSERT INTO t_06071_target SELECT * FROM v_06071_parameterized(limit = 100) SETTINGS parallel_replicas_local_plan = 1;

SELECT c, s, count() FROM t_06071_target GROUP BY c, s ORDER BY c;

-- An aggregation in one branch of a `UNION ALL` is not distributed either.
DROP VIEW IF EXISTS v_06071_union;
DROP TABLE IF EXISTS t_06071_union_target SYNC;
CREATE VIEW v_06071_union AS
    SELECT n AS x FROM t_06071_source WHERE n < {limit:UInt64}
    UNION ALL
    SELECT count() AS x FROM t_06071_source WHERE n < {limit:UInt64};
CREATE TABLE t_06071_union_target (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06071_union_target', '1') ORDER BY x;

INSERT INTO t_06071_union_target SELECT * FROM v_06071_union(limit = 1000) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_union(limit = 1000) SETTINGS parallel_replicas_local_plan = 1;
SELECT count() FROM t_06071_union_target;

-- Two reads are not distributed either: only one read is coordinated, so every replica would insert all rows of both.
DROP VIEW IF EXISTS v_06071_union_plain;
CREATE VIEW v_06071_union_plain AS
    SELECT n AS x FROM t_06071_source WHERE n < 500
    UNION ALL
    SELECT n AS x FROM t_06071_source WHERE n >= 500;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_union_plain SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_union_plain SETTINGS parallel_replicas_local_plan = 1;
SELECT count() FROM t_06071_union_target;

-- A replica does not read a view in coordination with the others, so an insert from any view is not distributed either.
DROP VIEW IF EXISTS v_06071_rows;
CREATE VIEW v_06071_rows AS SELECT n AS x FROM t_06071_source;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_rows SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM v_06071_rows SETTINGS parallel_replicas_local_plan = 1;
SELECT count() FROM t_06071_union_target;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM view(SELECT n AS x FROM t_06071_source) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;

-- The same for a view read through a wrapper table.
DROP TABLE IF EXISTS t_06071_alias;
CREATE TABLE t_06071_alias ENGINE = Alias(v_06071_rows);
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM t_06071_alias SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;
-- A new `CREATE TABLE ... AS view(...)` creates a view: the wrapper over `view(...)` is defined by a full `ATTACH`,
-- which needs no `UUID` in a `Memory` database.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_06071_as_view (x UInt64) AS view(SELECT n AS x FROM {CLICKHOUSE_DATABASE:Identifier}.t_06071_source);
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_06071_as_view SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;

-- The `WITH` clause is not in the query sent to the replicas, so an insert from a CTE is not distributed either.
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target WITH c_06071 AS (SELECT n AS x FROM t_06071_source) SELECT x FROM c_06071
SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_06071_union_target;

-- A materialized view is read from its target `MergeTree` table, so an insert from it is still distributed.
DROP TABLE IF EXISTS t_06071_mv_target;
DROP VIEW IF EXISTS mv_06071;
CREATE TABLE t_06071_mv_target (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW mv_06071 TO t_06071_mv_target AS SELECT n AS x FROM t_06071_source;
INSERT INTO t_06071_mv_target SELECT n FROM t_06071_source;
TRUNCATE TABLE t_06071_union_target;
INSERT INTO t_06071_union_target SELECT x FROM mv_06071 SETTINGS parallel_replicas_local_plan = 0, log_comment = '06071_insert_from_mv';
SELECT count() FROM t_06071_union_target;
SYSTEM FLUSH LOGS query_log;
SELECT count() > 0 FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND NOT is_initial_query AND query_kind = 'Insert'
    AND initial_query_id IN (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
            AND current_database = currentDatabase() AND log_comment = '06071_insert_from_mv');

DROP VIEW mv_06071;
DROP TABLE t_06071_mv_target;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE t_06071_alias;
DROP VIEW v_06071_rows;
DROP VIEW v_06071_union_plain;
DROP TABLE t_06071_union_target SYNC;
DROP VIEW v_06071_union;
DROP TABLE t_06071_target SYNC;
DROP VIEW v_06071_parameterized;
DROP VIEW v_06071;
DROP TABLE t_06071_source;
