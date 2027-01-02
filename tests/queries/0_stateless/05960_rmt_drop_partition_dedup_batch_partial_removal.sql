-- Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: the test writes to the nodes of the deduplication hashes of `ReplicatedMergeTree` in Keeper
-- Tag no-shared-merge-tree: depends on the ZooKeeper layout of ReplicatedMergeTree deduplication hashes

-- DROP PARTITION removes the deduplication hashes of the partition in `Multi` batches.
-- When one removal of a batch fails, the other hashes of the batch must still be removed,
-- otherwise inserting the same blocks again is silently deduplicated.

-- Part names are non-deterministic when an insert is retried, and the test finds the first insert's hash by its part name.
SET insert_deduplicate = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_dedup_drop_partition SYNC;

CREATE TABLE t_dedup_drop_partition (p UInt8, x UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/test_05960/t_dedup_drop_partition', 'r1')
PARTITION BY p ORDER BY x
SETTINGS replicated_deduplication_window = 100, replicated_deduplication_window_seconds = 3600;

INSERT INTO t_dedup_drop_partition VALUES (1, 1);
INSERT INTO t_dedup_drop_partition VALUES (1, 2);
INSERT INTO t_dedup_drop_partition VALUES (1, 3);
INSERT INTO t_dedup_drop_partition VALUES (1, 4);
INSERT INTO t_dedup_drop_partition VALUES (1, 5);

SELECT 'rows before drop', count() FROM t_dedup_drop_partition;

-- A child node makes the removal of the first insert's hash fail with ZNOTEMPTY.
INSERT INTO system.zookeeper (name, path, value)
SELECT 'obstruction', path || '/' || name, ''
FROM system.zookeeper
WHERE path IN (
        SELECT zookeeper_path || '/' || arrayJoin(['blocks', 'async_blocks', 'deduplication_hashes'])
        FROM system.replicas
        WHERE database = currentDatabase() AND table = 't_dedup_drop_partition')
    AND value = '1_0_0_0'
ORDER BY path, name
LIMIT 1;

SELECT 'obstructed hashes', count()
FROM system.zookeeper
WHERE path IN (
        SELECT path || '/' || name
        FROM system.zookeeper
        WHERE path IN (
                SELECT zookeeper_path || '/' || arrayJoin(['blocks', 'async_blocks', 'deduplication_hashes'])
                FROM system.replicas
                WHERE database = currentDatabase() AND table = 't_dedup_drop_partition'))
    AND name = 'obstruction';

ALTER TABLE t_dedup_drop_partition DROP PARTITION 1;

SELECT 'hashes left after drop', count()
FROM system.zookeeper
WHERE path IN (
        SELECT zookeeper_path || '/' || arrayJoin(['blocks', 'async_blocks', 'deduplication_hashes'])
        FROM system.replicas
        WHERE database = currentDatabase() AND table = 't_dedup_drop_partition')
    AND startsWith(name, '1_');

INSERT INTO t_dedup_drop_partition VALUES (1, 1);
INSERT INTO t_dedup_drop_partition VALUES (1, 2);
INSERT INTO t_dedup_drop_partition VALUES (1, 3);
INSERT INTO t_dedup_drop_partition VALUES (1, 4);
INSERT INTO t_dedup_drop_partition VALUES (1, 5);

SELECT 'rows after re-insert', count() FROM t_dedup_drop_partition;

DROP TABLE t_dedup_drop_partition SYNC;
