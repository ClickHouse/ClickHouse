-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test creates four replicas of a table in one server.

-- Mutations, ALTER of the structure and removal of a partition in a table whose replicas have only some of the parts.
-- A query that waits for a mutation waits until it is applied to the parts of all replicas:
-- the next query of the replica reads these parts as well.
-- A replica finds out about what the other replicas have done asynchronously, as in the other replicated tables,
-- so the test synchronizes a replica before it reads from it, unless the previous query has waited for all replicas.

SET enable_distributed_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;
DROP TABLE IF EXISTS r4 SYNC;

CREATE TABLE r1 (k UInt64, p UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY k
    SETTINGS distributed_replicas_per_part = 2;
CREATE TABLE r2 (k UInt64, p UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY k
    SETTINGS distributed_replicas_per_part = 2;
CREATE TABLE r3 (k UInt64, p UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r3') PARTITION BY p ORDER BY k
    SETTINGS distributed_replicas_per_part = 2;
CREATE TABLE r4 (k UInt64, p UInt8, v String) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r4') PARTITION BY p ORDER BY k
    SETTINGS distributed_replicas_per_part = 2;

INSERT INTO r1 SELECT number, number % 3, toString(number) FROM numbers(3000);
INSERT INTO r2 SELECT 3000 + number, number % 3, toString(number) FROM numbers(3000);
INSERT INTO r3 SELECT 6000 + number, number % 3, toString(number) FROM numbers(3000);
INSERT INTO r4 SELECT 9000 + number, number % 3, toString(number) FROM numbers(3000);

SYSTEM SYNC REPLICA r1;
SELECT 'The rows', count(), sum(k) FROM r1;

ALTER TABLE r1 UPDATE v = 'x' WHERE k % 2 = 0 SETTINGS mutations_sync = 1;
SELECT 'After UPDATE, on the replica of the query', countIf(v = 'x'), count() FROM r1;
SYSTEM SYNC REPLICA r3;
SELECT 'After UPDATE, on another replica', countIf(v = 'x'), count() FROM r3;
SELECT 'After UPDATE, the parts are read by the replica itself', countIf(v = 'x'), count() FROM r3 SETTINGS distributed_merge_tree_read_with_remote_io = 1;

ALTER TABLE r2 ADD COLUMN w UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
SELECT 'A new column', sum(w), count() FROM r4;

ALTER TABLE r3 DROP PARTITION 1 SETTINGS alter_sync = 2;
SELECT 'After DROP PARTITION', count(), sum(k) FROM r1;
SELECT 'After DROP PARTITION', count(), sum(k) FROM r4;

ALTER TABLE r4 DELETE WHERE k < 100 SETTINGS mutations_sync = 2;
SELECT 'After DELETE', count(), sum(k) FROM r2;

OPTIMIZE TABLE r2 FINAL;
SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r3;
SELECT 'After OPTIMIZE', count(), sum(k), sum(w) FROM r1;
SELECT 'After OPTIMIZE', count(), sum(k), sum(w) FROM r3 SETTINGS distributed_merge_tree_read_with_remote_io = 1;

SELECT 'The partitions and the number of their parts';
SELECT partition_id, count()
FROM
(
    SELECT substring(path, length('/clickhouse/tables/' || currentDatabase() || '/t/parts/') + 1) AS partition_id
    FROM system.zookeeper
    WHERE path IN
    (
        SELECT '/clickhouse/tables/' || currentDatabase() || '/t/parts/' || name
        FROM system.zookeeper
        WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts'
    )
    -- The marker of the removed range of the partition stays until all replicas have processed it.
    AND name NOT LIKE '%\_999999999\_%'
)
GROUP BY partition_id
ORDER BY partition_id;

SELECT 'The mutations that are not done', count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
DROP TABLE r4 SYNC;
