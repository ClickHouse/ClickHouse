-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- A synchronous `OPTIMIZE` on a replica that does not merge the parts by itself waits until another replica merges them:
-- that the replica has nothing to do for the part right now is not a failed attempt to obtain it.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

-- The replicas do not assign merges in background.
CREATE TABLE r1 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
    SETTINGS max_replicated_merges_in_queue = 0, always_fetch_merged_part = 1;
CREATE TABLE r2 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
    SETTINGS max_replicated_merges_in_queue = 0;

INSERT INTO r1 VALUES (1);
INSERT INTO r1 VALUES (2);
SYSTEM SYNC REPLICA r2;

OPTIMIZE TABLE r1 FINAL;

SELECT 'r1', name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;
SELECT 'r2', name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active;
SELECT 'rows', count() FROM r1;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
