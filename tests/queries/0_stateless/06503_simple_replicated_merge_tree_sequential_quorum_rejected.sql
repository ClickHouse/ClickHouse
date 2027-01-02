-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the replicas are created with explicit replica names.

-- The quorum inserts of `SimpleReplicatedMergeTree` are always parallel: an `INSERT` with a quorum
-- and `insert_quorum_parallel = 0` is rejected before anything is written.

SET enable_simple_replicated_merge_tree = 1;
SET async_insert = 0, insert_quorum_timeout = 60000;

CREATE TABLE sq_r1 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/sq', 'r1') ORDER BY k;
CREATE TABLE sq_r2 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/sq', 'r2') ORDER BY k;

INSERT INTO sq_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (1); -- { serverError NOT_IMPLEMENTED }
INSERT INTO sq_r1 SETTINGS insert_quorum = 'auto', insert_quorum_parallel = 0 VALUES (2); -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM sq_r1;

-- A quorum of one replica is not a quorum, so the setting does not matter.
INSERT INTO sq_r1 SETTINGS insert_quorum = 1, insert_quorum_parallel = 0 VALUES (3);
-- A parallel quorum insert is accepted.
INSERT INTO sq_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 1 VALUES (4);

SYSTEM SYNC REPLICA sq_r2;
SELECT groupArray(k) FROM (SELECT k FROM sq_r2 ORDER BY k);

DROP TABLE sq_r1 SYNC;
DROP TABLE sq_r2 SYNC;
