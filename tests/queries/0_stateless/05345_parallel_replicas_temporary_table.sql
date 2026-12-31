-- Only `Memory` temporary tables are sent to the replicas, so a query that would make a replica read another temporary
-- table or a temporary view runs without parallel replicas.

DROP TABLE IF EXISTS t_regular;
CREATE TABLE t_regular (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_regular SELECT number FROM numbers(20);

CREATE TEMPORARY TABLE t_temporary (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_temporary SELECT number FROM numbers(10);
CREATE TEMPORARY TABLE t_memory (a UInt64) ENGINE = Memory;
INSERT INTO t_memory SELECT number FROM numbers(10);

CREATE TEMPORARY VIEW v_temporary AS SELECT a FROM t_regular;

-- A `Replicated` database would qualify `t_temporary` in the view. The full `ATTACH` below needs no `UUID` in a `Memory` database.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.v_stored AS SELECT a FROM t_temporary;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_alias ENGINE = Alias({CLICKHOUSE_DATABASE_1:Identifier}, 'v_stored');
-- A new `CREATE TABLE ... AS view(...)` creates a view, so the table over `view(...)` is defined by a full `ATTACH`,
-- which logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_as_view (a UInt64) AS view(SELECT a FROM t_temporary);

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0;

SELECT sum(a) FROM t_temporary SETTINGS parallel_replicas_local_plan = 1;
SELECT sum(a) FROM t_temporary SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular AS r INNER JOIN t_temporary AS t ON r.a = t.a SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM t_temporary) SETTINGS parallel_replicas_local_plan = 0;
SELECT sum(a) FROM t_temporary SETTINGS parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'a';
SELECT count() FROM t_regular WHERE a GLOBAL IN (SELECT a FROM t_temporary) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM v_temporary) SETTINGS parallel_replicas_local_plan = 0;
SELECT * FROM (SELECT sum(a) FROM t_temporary SETTINGS enable_parallel_replicas = 1, parallel_replicas_local_plan = 0) SETTINGS enable_parallel_replicas = 0;
SELECT sum(a) FROM {CLICKHOUSE_DATABASE_1:Identifier}.v_stored SETTINGS parallel_replicas_allow_view_over_mergetree = 1, parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM {CLICKHOUSE_DATABASE_1:Identifier}.v_stored) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM view(SELECT a FROM t_temporary)) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE toString(a) NOT IN (SELECT explain FROM (EXPLAIN SELECT a FROM t_temporary)) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM merge({CLICKHOUSE_DATABASE_1:String}, '^v_stored$')) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_alias) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_as_view) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() FROM t_regular WHERE a IN (SELECT a FROM loop({CLICKHOUSE_DATABASE_1:String}, 'v_stored') LIMIT 10) SETTINGS parallel_replicas_local_plan = 0;
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t_regular WHERE a IN t_memory SETTINGS parallel_replicas_local_plan = 1) WHERE explain ILIKE '%ReadFromRemoteParallelReplicas%';

DROP TEMPORARY VIEW v_temporary;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE t_regular;
