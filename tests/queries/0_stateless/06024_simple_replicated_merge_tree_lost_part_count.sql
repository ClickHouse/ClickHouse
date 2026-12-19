-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

-- The parts that are removed from the common set of parts because no replica has them
-- are counted in the `lost_part_count` column of the `system.replicas` table.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;

CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY key ORDER BY key;
CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY key ORDER BY key;

-- Every part is in its own partition, so the parts are not merged.
-- A part that is fetched is not lost when the replica that has inserted it is removed.
INSERT INTO r1 VALUES (0);
SYSTEM SYNC REPLICA r2;
SELECT 'lost parts before', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';

-- The only replica that has two parts is removed before another replica has fetched them.
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (1);
INSERT INTO r1 VALUES (2);
DROP TABLE r1 SYNC;

SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2;

SELECT 'rows', count() FROM r2;
SELECT 'lost parts', lost_part_count FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';

-- The data of a lost part can be inserted again, and the counter is common for the replicas of the table.
INSERT INTO r2 VALUES (1);
CREATE TABLE r3 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') PARTITION BY key ORDER BY key;
SYSTEM SYNC REPLICA r3;

SELECT 'rows', count() FROM r3;
SELECT table, lost_part_count FROM system.replicas WHERE database = currentDatabase() ORDER BY table;

DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
