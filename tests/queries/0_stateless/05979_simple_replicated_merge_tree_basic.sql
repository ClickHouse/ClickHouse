-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: the test prints the names of the table engines, and `SimpleReplicated` is replaced with `Replicated` in the output of the tests
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test looks at the nodes of the table in Keeper.

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

-- The engine is experimental. The settings can be enabled in the profile if the tests of `ReplicatedMergeTree` are run with this engine.
SET enable_simple_replicated_merge_tree = 0, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 0;

CREATE TABLE r1 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY key; -- { serverError SUPPORT_IS_DISABLED }

SET enable_simple_replicated_merge_tree = 1;

CREATE TABLE r1 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY key;
CREATE TABLE r2 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY key;

-- The same replica cannot be created twice.
CREATE TABLE r3 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY key; -- { serverError REPLICA_ALREADY_EXISTS }
-- A replica with another structure cannot be created.
CREATE TABLE r3 (key UInt64, value UInt64, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') PARTITION BY p ORDER BY key; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name;

-- The names of the parts must not depend on background merges.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

SELECT 'Inserts into both replicas';
INSERT INTO r1 VALUES (1, 'a', 0);
INSERT INTO r2 VALUES (2, 'b', 0);
-- An insert into several partitions is one transaction.
INSERT INTO r1 VALUES (3, 'c', 0), (4, 'd', 1), (5, 'e', 2);

SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;

SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'r1', name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name;
SELECT 'r2', name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active ORDER BY name;

SELECT 'Deduplication of blocks';
INSERT INTO r1 VALUES (1, 'a', 0);
INSERT INTO r2 VALUES (1, 'a', 0);
INSERT INTO r2 VALUES (3, 'c', 0), (4, 'd', 1), (5, 'e', 2);
INSERT INTO r2 SETTINGS deduplicate_insert = 'disable' VALUES (2, 'b', 0);

SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;

SELECT 'r1', count(), sum(key) FROM r1;
SELECT 'r2', count(), sum(key) FROM r2;

SELECT 'The structure in Keeper';
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t' ORDER BY name;
SELECT 'block_number', value FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t' AND name = 'block_number';
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts' ORDER BY name;
-- There is one node for a part in the common set of parts, regardless of the number of replicas.
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts/0' ORDER BY name;
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/replicas' ORDER BY name;
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/replicas/r1' ORDER BY name;

-- The node of a part tells how the part appeared.
SELECT
    extract(value, 'type: (\\w+)') AS type,
    extract(value, 'creator: (\\w+)') AS creator
FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts/0' AND name = '0_1_1_0';
-- The replicas that have the part are registered by their own nodes, so they do not rewrite the node of the part.
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/part_replicas/0/0_1_1_0' ORDER BY name;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;

-- The table is removed from Keeper along with its last replica.
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() AND name = 't';
