-- Tags: replica, no-shared-merge-tree, no-replicated-database, no-async-insert
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: two explicit replicas share one ZooKeeper path.
-- Tag no-async-insert: a sequential quorum insert cannot be asynchronous.

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY part_key ORDER BY id;
CREATE TABLE r2 (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY part_key ORDER BY id;

SET insert_keeper_fault_injection_probability = 0;

SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (1, 1);
INSERT INTO r1 SETTINGS insert_quorum = 0 VALUES (1, 2);
SYSTEM SYNC REPLICA r2;

-- A part newer than the last quorum part is not read.
SELECT 'unmerged', id FROM r2 ORDER BY id SETTINGS select_sequential_consistency = 1;

SYSTEM START MERGES r1;
SYSTEM START MERGES r2;
OPTIMIZE TABLE r1 PARTITION 1 FINAL;
SYSTEM SYNC REPLICA r2;
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;
-- One part now spans the last quorum part (block 0) and the newer part (block 1).
SELECT count(), min(min_block_number), max(max_block_number) FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active;

-- The merged part contains the last quorum part, so it is read whole.
SELECT 'merged r1', id FROM r1 ORDER BY id SETTINGS select_sequential_consistency = 1;
SELECT 'merged r2', id FROM r2 ORDER BY id SETTINGS select_sequential_consistency = 1;
SELECT 'merged count', count() FROM r2 SETTINGS select_sequential_consistency = 1, optimize_trivial_count_query = 1;

-- A part newer than the merged part is still not read.
INSERT INTO r1 SETTINGS insert_quorum = 0 VALUES (1, 3);
SYSTEM SYNC REPLICA r2;
SELECT 'newer', id FROM r2 ORDER BY id SETTINGS select_sequential_consistency = 1;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
