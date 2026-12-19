-- Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
-- Tag no-fasttest: Depends on Parquet
-- Tag no-replicated-database: the replication queue of only one replica is stopped
-- Tag no-shared-merge-tree: the test relies on the replication queue of `ReplicatedMergeTree`

-- The format of the result of a merge is chosen when the merge is assigned. For a replicated table it is recorded
-- in the entry of the replication log, which can be executed much later. If an encryption codec appears in between,
-- a part in Parquet format cannot be written anymore, and the merge chooses the format again instead of failing
-- on every attempt.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_queued_merge SYNC;

CREATE TABLE t_parquet_queued_merge (id UInt64, n UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_parquet_queued_merge', 'r1') ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, default_compression_codec = 'LZ4';

-- The merges are put into the log, but they are not executed. The names of the parts are not shown: the numbers
-- of the blocks are not known in advance.
SYSTEM STOP REPLICATION QUEUES t_parquet_queued_merge;

INSERT INTO t_parquet_queued_merge SELECT number, number FROM numbers(1000);
INSERT INTO t_parquet_queued_merge SELECT number + 1000, number FROM numbers(1000);

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_queued_merge' AND active ORDER BY name;

-- The merge is put into the log with the Parquet format (or it is already there, if it was assigned in background).
OPTIMIZE TABLE t_parquet_queued_merge FINAL SETTINGS alter_sync = 0;

ALTER TABLE t_parquet_queued_merge MODIFY SETTING default_compression_codec = 'AES_128_GCM_SIV';

SYSTEM START REPLICATION QUEUES t_parquet_queued_merge;
SYSTEM SYNC REPLICA t_parquet_queued_merge;

SELECT count(), countIf(part_type = 'Parquet') FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_queued_merge' AND active;
SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_parquet_queued_merge';
SELECT count(), sum(n) FROM t_parquet_queued_merge;

DROP TABLE t_parquet_queued_merge SYNC;
