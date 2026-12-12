-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY key;
CREATE TABLE r2 (key UInt64, value String, p UInt8) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY key;

-- The names of the parts must not depend on background merges.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

INSERT INTO r1 VALUES (1, 'a', 0), (2, 'b', 1), (3, 'c', 2);
INSERT INTO r2 VALUES (4, 'd', 0), (5, 'e', 1), (6, 'f', 2);
SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;

SELECT 'DROP PARTITION';
ALTER TABLE r1 DROP PARTITION 1 SETTINGS alter_sync = 2;
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'The same data can be inserted again after it was removed';
INSERT INTO r2 VALUES (5, 'e', 1);
SYSTEM SYNC REPLICA r1;
SELECT 'r1', * FROM r1 WHERE p = 1 ORDER BY key;

SELECT 'DROP PART';
SELECT 'r2', name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition = '0' ORDER BY name;
ALTER TABLE r2 DROP PART '0_0_0_0' SETTINGS alter_sync = 2;
ALTER TABLE r2 DROP PART '0_0_0_0'; -- { serverError NO_SUCH_DATA_PART }
SELECT 'r1', * FROM r1 WHERE p = 0 ORDER BY key;
SELECT 'r2', * FROM r2 WHERE p = 0 ORDER BY key;

SELECT 'DETACH PARTITION: the parts are detached on all replicas';
ALTER TABLE r1 DETACH PARTITION 2 SETTINGS alter_sync = 2;
SELECT 'r1', count() FROM r1 WHERE p = 2;
SELECT 'r2', count() FROM r2 WHERE p = 2;
SELECT table, name FROM system.detached_parts WHERE database = currentDatabase() ORDER BY table, name;

SELECT 'ATTACH PARTITION: the same parts are attached only once';
ALTER TABLE r1 ATTACH PARTITION 2;
ALTER TABLE r2 ATTACH PARTITION 2;
SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;
SELECT 'r1', * FROM r1 WHERE p = 2 ORDER BY key;
SELECT 'r2', * FROM r2 WHERE p = 2 ORDER BY key;

SELECT 'DETACH PART and ATTACH PART';
SELECT 'r1', name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition = '1' ORDER BY name;
ALTER TABLE r1 DETACH PART '1_7_7_0' SETTINGS alter_sync = 2;
SELECT 'r2', count() FROM r2 WHERE p = 1;
ALTER TABLE r1 ATTACH PART '1_7_7_0';
SYSTEM SYNC REPLICA r2;
SELECT 'r2', * FROM r2 WHERE p = 1 ORDER BY key;

SELECT 'TRUNCATE';
TRUNCATE TABLE r2;
SYSTEM SYNC REPLICA r1;
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'The table works after it was truncated';
INSERT INTO r1 VALUES (1, 'a', 0), (2, 'b', 1), (3, 'c', 2);
SYSTEM SYNC REPLICA r2;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'Not supported yet';
ALTER TABLE r1 REPLACE PARTITION 0 FROM r2; -- { serverError NOT_IMPLEMENTED }

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
