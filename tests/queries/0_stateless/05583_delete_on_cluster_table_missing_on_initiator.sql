-- Tags: distributed, zookeeper, no-replicated-database
-- Tag no-replicated-database: ON CLUSTER is not allowed, and the test creates its own Replicated database

-- A lightweight `DELETE ... ON CLUSTER` is shipped to the hosts as itself rather than as a rewritten
-- `ALTER`, so the initiator does not have to have the table: `TRUNCATE TABLE ... ON CLUSTER` and
-- `ALTER TABLE ... ON CLUSTER` are enqueued without a local table as well, and the hosts that do have
-- the table run the storage validations against their own settings and metadata.
--
-- The cluster of a table need not contain the host the statement is issued from, so the initiator can
-- see only the database and not the table. Before the fix the initiator resolved the table itself and
-- failed with `UNKNOWN_TABLE`, so nothing reached the distributed DDL queue at all and the hosts that
-- had the table never ran the delete.

-- The initiator does not have the table, so the hosts report `UNKNOWN_TABLE` for the missing table and
-- the initiator rethrows it. That is the point: the statement reached them at all instead of being
-- rejected on the initiator. `none` waits for the hosts like `throw` but prints no status rows, whose
-- error messages would otherwise land in the output.
SET distributed_ddl_output_mode = 'none';

-- The database itself is missing on the initiator too, as on a host outside the cluster of the table.
-- The statement is enqueued anyway, and the host reports `UNKNOWN_DATABASE` for the missing database.
DELETE FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_no_database_05583 ON CLUSTER test_shard_localhost WHERE 1 = 1; -- { serverError UNKNOWN_DATABASE }

CREATE DATABASE IF NOT EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

-- The statement is enqueued like the `TRUNCATE` below it, instead of failing on the initiator.
DELETE FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_missing_05583 ON CLUSTER test_shard_localhost WHERE 1 = 1; -- { serverError UNKNOWN_TABLE }

TRUNCATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_missing_05583 ON CLUSTER test_shard_localhost; -- { serverError UNKNOWN_TABLE }

-- The initiator has a Replicated database of that name but not the table. The initiator does not ask the
-- database whether to replicate the statement, which needs the table, and enqueues it as above.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier}
ENGINE = Replicated('/clickhouse/05583_delete_on_cluster_table_missing_on_initiator/{database}', 'shard1', 'replica1') FORMAT Null;
DELETE FROM {CLICKHOUSE_DATABASE_2:Identifier}.t_replicated_05583 ON CLUSTER test_shard_localhost WHERE 1 = 1; -- { serverError UNKNOWN_TABLE }
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;

-- All the statements reach the queue, so no `DELETE` is rejected on the initiator any more. The scan is
-- restricted to the entries of this test: the suite runs in parallel and shares the queue.
SELECT
    countIf(query LIKE 'DELETE FROM%t_missing_05583%') > 0 AS delete_enqueued,
    countIf(query LIKE 'TRUNCATE%t_missing_05583%') > 0 AS truncate_enqueued,
    countIf(query LIKE 'DELETE FROM%t_no_database_05583%') > 0 AS delete_without_database_enqueued,
    countIf(query LIKE 'DELETE FROM%t_replicated_05583%') > 0 AS delete_in_replicated_database_enqueued
FROM system.distributed_ddl_queue
WHERE query LIKE '%05583%';

-- The clustered path with a table the initiator does have is unchanged, so it is not asserted here: a
-- clustered delete is enqueued and runs asynchronously, which the suite cannot observe deterministically.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_local_05583 (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t_local_05583 VALUES (1), (2), (3);

-- A delete without ON CLUSTER is unchanged: it resolves the table on this host and runs synchronously.
DELETE FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_local_05583 WHERE id = 2;
SELECT id FROM {CLICKHOUSE_DATABASE_1:Identifier}.t_local_05583 ORDER BY id;

DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_local_05583 SYNC;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
