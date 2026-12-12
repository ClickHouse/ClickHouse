-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

-- A replica that was not active while the parts were being removed does what every query has requested, in the order of the queries:
-- a part that was dropped is not copied to the `detached` directory when its partition is detached after that,
-- and the parts of a detached partition are copied even if the partition is dropped after that.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

-- The test relies on the names of the parts.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

INSERT INTO r1 VALUES (1);
INSERT INTO r1 VALUES (2);
INSERT INTO r1 VALUES (3);
SYSTEM SYNC REPLICA r2;
SELECT 'parts', name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active ORDER BY name;

DETACH TABLE r2 SYNC;

ALTER TABLE r1 DROP PART 'all_1_1_0';
ALTER TABLE r1 DETACH PARTITION tuple();
INSERT INTO r1 VALUES (4);
ALTER TABLE r1 DROP PARTITION tuple();

ATTACH TABLE r2;
SYSTEM SYNC REPLICA r2;

SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;
SELECT 'detached on r1', name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'r1' ORDER BY name;
SELECT 'detached on r2', name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'r2' ORDER BY name;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
