-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

INSERT INTO r1 VALUES (1, '10'), (2, '20');
INSERT INTO r2 VALUES (3, '30');

SELECT 'ADD COLUMN';
ALTER TABLE r1 ADD COLUMN extra UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
INSERT INTO r2 VALUES (4, '40', 100);
SYSTEM SYNC REPLICA r1;
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'MODIFY COLUMN with a mutation';
ALTER TABLE r2 MODIFY COLUMN value UInt64 SETTINGS alter_sync = 2;
SELECT 'r1', toTypeName(value), sum(value) FROM r1 GROUP BY ALL;
SELECT 'r2', toTypeName(value), sum(value) FROM r2 GROUP BY ALL;

SELECT 'RENAME COLUMN';
ALTER TABLE r1 RENAME COLUMN value TO renamed SETTINGS alter_sync = 2;
INSERT INTO r2 VALUES (5, 50, 200);
SYSTEM SYNC REPLICA r1;
SELECT 'r1', sum(renamed), sum(extra) FROM r1;
SELECT 'r2', sum(renamed), sum(extra) FROM r2;

SELECT 'A merge of the parts with the old and the new names of the column';
OPTIMIZE TABLE r1 FINAL;
SYSTEM SYNC REPLICA r2;
SELECT 'r1', sum(renamed), sum(extra) FROM r1;
SELECT 'r2', sum(renamed), sum(extra) FROM r2;

SELECT 'DROP COLUMN';
ALTER TABLE r2 DROP COLUMN extra SETTINGS alter_sync = 2;
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'ADD INDEX, MATERIALIZE INDEX, MODIFY ORDER BY';
ALTER TABLE r1 ADD INDEX idx renamed TYPE minmax GRANULARITY 1 SETTINGS alter_sync = 2;
ALTER TABLE r1 MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;
ALTER TABLE r2 ADD COLUMN k2 UInt64, MODIFY ORDER BY (key, k2) SETTINGS alter_sync = 2;
SELECT 'r1', sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'r1';
SELECT 'r2', sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'r2';
SELECT table, name, type_full FROM system.data_skipping_indices WHERE database = currentDatabase() ORDER BY table, name;

SELECT 'The structure is the same on the replicas';
SELECT table, name, type FROM system.columns WHERE database = currentDatabase() ORDER BY table, position;

SELECT 'The settings of a table are not replicated';
ALTER TABLE r1 MODIFY SETTING parts_to_throw_insert = 12345;
SELECT name, extract(create_table_query, 'parts_to_throw_insert = \\d+') FROM system.tables WHERE database = currentDatabase() ORDER BY name;

SELECT 'A new replica is created with the current structure';
CREATE TABLE r3 (key UInt64, renamed UInt64, k2 UInt64, INDEX idx renamed TYPE minmax GRANULARITY 1) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') PRIMARY KEY key ORDER BY (key, k2);
SYSTEM SYNC REPLICA r3;
SELECT 'r3', * FROM r3 ORDER BY key;

SELECT 'The structure of a replica is restored after it is attached';
DETACH TABLE r2;
ALTER TABLE r1 ADD COLUMN after_detach String DEFAULT 'x' SETTINGS alter_sync = 1;
INSERT INTO r1 VALUES (6, 60, 0, 'y');
ATTACH TABLE r2;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', key, after_detach FROM r2 ORDER BY key;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
DROP TABLE r3 SYNC;
