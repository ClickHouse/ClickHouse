-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY key;
CREATE TABLE r2 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY key;

INSERT INTO r1 SELECT number, 'a', number % 2 FROM numbers(10);
INSERT INTO r2 SELECT number + 10, 'a', number % 2 FROM numbers(10);

SELECT 'UPDATE from one replica, the mutation is done on all replicas';
ALTER TABLE r1 UPDATE value = 'b' WHERE key % 3 = 0 SETTINGS mutations_sync = 2;
SELECT 'r1', countIf(value = 'b'), count() FROM r1;
SELECT 'r2', countIf(value = 'b'), count() FROM r2;

SELECT 'DELETE from another replica';
ALTER TABLE r2 DELETE WHERE key >= 15 SETTINGS mutations_sync = 2;
SELECT 'r1', count(), sum(key) FROM r1;
SELECT 'r2', count(), sum(key) FROM r2;

SELECT 'The data inserted after a mutation is not mutated';
INSERT INTO r1 VALUES (100, 'a', 0), (300, 'a', 1);
SYSTEM SYNC REPLICA r2;
SELECT 'r2', key, value FROM r2 WHERE key >= 100 ORDER BY key;

SELECT 'Lightweight DELETE';
DELETE FROM r2 WHERE key = 300;
SYSTEM SYNC REPLICA r1;
SELECT 'r1', count(), sum(key) FROM r1;
SELECT 'r2', count(), sum(key) FROM r2;

SELECT 'A mutation with IN PARTITION';
ALTER TABLE r1 UPDATE value = 'c' IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'r1', p, countIf(value = 'c'), count() FROM r1 GROUP BY p ORDER BY p;
SELECT 'r2', p, countIf(value = 'c'), count() FROM r2 GROUP BY p ORDER BY p;

SELECT 'The mutations in system.mutations';
SELECT table, command, is_done, parts_to_do FROM system.mutations WHERE database = currentDatabase() ORDER BY table, mutation_id;

-- The parts are the same on the replicas. Merge the parts first, so that a background merge cannot change them between the two reads.
OPTIMIZE TABLE r1 FINAL SETTINGS alter_sync = 2;
SYSTEM SYNC REPLICA r2;
SELECT (SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name))
    = (SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active ORDER BY name));

SELECT 'A mutation that cannot be executed is killed';
ALTER TABLE r1 UPDATE value = toString(throwIf(key = 0)) WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE r1 UPDATE value = 'd' WHERE 1 SETTINGS mutations_sync = 2; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'r1' AND command LIKE '%throwIf%' FORMAT Null;
ALTER TABLE r2 UPDATE value = 'e' WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'r1', countIf(value = 'e'), count() FROM r1;
SELECT 'r2', countIf(value = 'e'), count() FROM r2;

SELECT 'Mutations that give different results on different replicas are not allowed';
ALTER TABLE r1 UPDATE value = toString(rand()) WHERE 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
