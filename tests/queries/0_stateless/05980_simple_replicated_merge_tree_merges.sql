-- Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: the test prints the names of the table engines, and `SimpleReplicated` is replaced with `Replicated` in the output of the tests
-- no-shared-merge-tree: the test is about another table engine.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value UInt64, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY key;
CREATE TABLE r2 (key UInt64, value UInt64, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY key;

INSERT INTO r1 SELECT number, number, 0 FROM numbers(10);
INSERT INTO r2 SELECT number + 10, number, 0 FROM numbers(10);
INSERT INTO r1 SELECT number + 20, number, 1 FROM numbers(10);
INSERT INTO r2 SELECT number + 30, number, 1 FROM numbers(10);
INSERT INTO r1 SELECT number + 40, number, 1 FROM numbers(10);

SELECT 'OPTIMIZE FINAL: a merge is assigned by one replica and is done by all replicas';
OPTIMIZE TABLE r1 FINAL;
SYSTEM SYNC REPLICA r2;

SELECT 'r1', partition, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active GROUP BY partition ORDER BY partition;
SELECT 'r2', partition, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active GROUP BY partition ORDER BY partition;
SELECT 'r1', count(), sum(key) FROM r1;
SELECT 'r2', count(), sum(key) FROM r2;

-- The parts are the same on the replicas.
SELECT (SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name))
    = (SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active ORDER BY name));

SELECT 'OPTIMIZE of a partition from another replica';
INSERT INTO r1 SELECT number + 50, number, 1 FROM numbers(10);
INSERT INTO r1 SELECT number + 60, number, 1 FROM numbers(10);
SYSTEM SYNC REPLICA r2;
OPTIMIZE TABLE r2 PARTITION 1 FINAL;
SYSTEM SYNC REPLICA r1;
SELECT 'r1', partition, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active GROUP BY partition ORDER BY partition;
SELECT 'r2', partition, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active GROUP BY partition ORDER BY partition;

SELECT 'OPTIMIZE DEDUPLICATE';
INSERT INTO r1 SETTINGS deduplicate_insert = 'disable' SELECT number + 50, number, 1 FROM numbers(10);
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;
OPTIMIZE TABLE r2 PARTITION 1 FINAL DEDUPLICATE;
SYSTEM SYNC REPLICA r1;
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'Nothing to merge';
OPTIMIZE TABLE r1 PARTITION 100 SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;

SELECT 'Other engines of the family';
CREATE TABLE r1 (key UInt64, value UInt64) ENGINE = SimpleReplicatedSummingMergeTree('/clickhouse/tables/{database}/summing', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value UInt64) ENGINE = SimpleReplicatedSummingMergeTree('/clickhouse/tables/{database}/summing', 'r2') ORDER BY key;

INSERT INTO r1 VALUES (1, 1), (2, 2);
INSERT INTO r2 VALUES (1, 10), (3, 30);
INSERT INTO r1 VALUES (1, 100), (2, 200);
SYSTEM SYNC REPLICA r1;
OPTIMIZE TABLE r1 FINAL;
SYSTEM SYNC REPLICA r2;
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;
SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 'r1';

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;

CREATE TABLE r1 (key UInt64, value String, version UInt64) ENGINE = SimpleReplicatedReplacingMergeTree('/clickhouse/tables/{database}/replacing', 'r1', version) ORDER BY key;
CREATE TABLE r2 (key UInt64, value String, version UInt64) ENGINE = SimpleReplicatedReplacingMergeTree('/clickhouse/tables/{database}/replacing', 'r2', version) ORDER BY key;

INSERT INTO r1 VALUES (1, 'old', 1), (2, 'old', 1);
INSERT INTO r2 VALUES (1, 'new', 2);
SYSTEM SYNC REPLICA r2;
OPTIMIZE TABLE r2 FINAL;
SYSTEM SYNC REPLICA r1;
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
