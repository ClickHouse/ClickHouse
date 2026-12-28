-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test creates four replicas of a table in one server and reads the nodes of the table by its path.

-- A part of a `DistributedMergeTree` table is stored on `distributed_replicas_per_part` replicas, so an INSERT with a quorum
-- is confirmed by these replicas: `insert_quorum = 'auto'` is a majority of them and not of all replicas of the table,
-- and a quorum that is greater than their number cannot be reached.

SET enable_distributed_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;
DROP TABLE IF EXISTS r4 SYNC;

CREATE TABLE r1 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r2 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r3 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;
CREATE TABLE r4 (k UInt64) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/t', 'r4') ORDER BY k
    SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0;

-- All replicas know each other.
SYSTEM SYNC REPLICA r1 PULL;

INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1);

-- A majority of the four replicas of the table is three replicas, and a part is never on three replicas.
-- It is a majority of the two replicas of a part: both of them.
INSERT INTO r1 SETTINGS insert_quorum = 'auto' VALUES (2);

INSERT INTO r1 SETTINGS insert_quorum = 3 VALUES (3); -- { serverError BAD_ARGUMENTS }

-- When the query returns, the part is on two replicas.
SELECT splitByChar('/', path)[-1] AS part, count() >= 2
FROM system.zookeeper
WHERE path IN (
        '/clickhouse/tables/' || currentDatabase() || '/t/parts/all/all_0_0_0',
        '/clickhouse/tables/' || currentDatabase() || '/t/parts/all/all_1_1_0')
    AND name LIKE 'replica:%'
GROUP BY part
ORDER BY part;

SELECT 'r1', count(), sum(k) FROM r1;
SELECT 'r4', count(), sum(k) FROM r4;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
DROP TABLE r4 SYNC;
