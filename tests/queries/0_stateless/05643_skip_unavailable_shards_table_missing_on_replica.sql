-- Tags: no-parallel, no-flaky-check, shard, no-darwin
-- no-parallel, no-flaky-check: the databases of the replicas have fixed names.
-- no-darwin: as in `04319_skip_unavailable_shards_mode_table_missing`, `DROP DATABASE` follows a failed `INSERT`.

-- A shard is not skipped if the table is missing only on one of its replicas.

SET skip_unavailable_shards = 1, parallel_distributed_insert_select = 2, enable_parallel_replicas = 0;
SET load_balancing = 'in_order', distributed_replica_max_ignored_errors = 1000;

DROP DATABASE IF EXISTS shard_0;
DROP DATABASE IF EXISTS shard_1;
CREATE DATABASE shard_0;
CREATE DATABASE shard_1;

CREATE TABLE shard_0.src_05643 (x UInt8) ENGINE = Memory AS SELECT 1;
CREATE TABLE shard_1.src_05643 (x UInt8) ENGINE = Memory AS SELECT 1;
CREATE TABLE shard_1.dst_05643 (x UInt8) ENGINE = Memory;

CREATE TABLE src (x UInt8) ENGINE = Distributed(test_cluster_two_replicas_different_databases_internal_replication, '', src_05643);
CREATE TABLE dst (x UInt8) ENGINE = Distributed(test_cluster_two_replicas_different_databases_internal_replication, '', dst_05643);
CREATE TABLE absent (x UInt8) ENGINE = Distributed(test_cluster_two_replicas_different_databases_internal_replication, '', absent_05643);

INSERT INTO dst SELECT x FROM src;
SELECT count() FROM shard_1.dst_05643;

INSERT INTO dst SELECT x FROM src SETTINGS skip_unavailable_shards_mode = 'unavailable'; -- { serverError UNKNOWN_TABLE }
INSERT INTO absent SELECT x FROM src; -- { serverError ALL_CONNECTION_TRIES_FAILED }
INSERT INTO dst SELECT x FROM absent; -- { serverError ALL_CONNECTION_TRIES_FAILED }

-- Both replicas are used.
CREATE TABLE shard_0.dst_05643 (x UInt8) ENGINE = Memory;
INSERT INTO dst SELECT x FROM src SETTINGS load_balancing = 'round_robin';
INSERT INTO dst SELECT x FROM src SETTINGS load_balancing = 'round_robin';
SELECT count() FROM shard_0.dst_05643;

-- The first replica has the destination, but only the second one has the source.
DROP TABLE shard_0.src_05643;
INSERT INTO dst SELECT x FROM src; -- { serverError UNKNOWN_TABLE }

DROP DATABASE shard_0;
DROP DATABASE shard_1;
