-- Tags: zookeeper
-- Tag zookeeper: the queries are `ON CLUSTER`

-- An `ON CLUSTER` query is sent to the hosts of the cluster with `currentDatabase()` replaced by the database
-- of the session that runs it. The condition of a row policy is stored, and is evaluated in the context
-- of the query that reads the table, so `currentDatabase()` has to stay in it as it is.

SET distributed_ddl_output_mode = 'none';

CREATE TABLE t (db String) ENGINE = MergeTree ORDER BY db;
INSERT INTO t SELECT arrayJoin(['other', currentDatabase()]);

CREATE ROW POLICY p_06017 ON t ON CLUSTER test_shard_localhost USING db = currentDatabase() TO ALL;
SELECT select_filter FROM system.row_policies WHERE database = currentDatabase() AND table = 't' AND short_name = 'p_06017';
-- A parallel replica reads the table through its own connection, with its own current database.
SELECT db = currentDatabase() FROM t SETTINGS enable_parallel_replicas = 0;

ALTER ROW POLICY p_06017 ON t ON CLUSTER test_shard_localhost USING db != currentDatabase();
SELECT select_filter FROM system.row_policies WHERE database = currentDatabase() AND table = 't' AND short_name = 'p_06017';
SELECT db FROM t SETTINGS enable_parallel_replicas = 0;

DROP ROW POLICY p_06017 ON t ON CLUSTER test_shard_localhost;
DROP TABLE t;
