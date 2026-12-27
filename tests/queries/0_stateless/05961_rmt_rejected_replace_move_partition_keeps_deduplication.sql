-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: `REPLACE PARTITION` and `MOVE PARTITION TO TABLE` are not supported
-- no-replicated-database: `SYSTEM STOP MERGES` stops merges on the local replica only, and the MOVE case needs three parts
-- no-shared-merge-tree: tests the Keeper deduplication blocks of ReplicatedMergeTree

SET insert_deduplicate = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS dst SYNC;
DROP TABLE IF EXISTS src SYNC;
DROP TABLE IF EXISTS src2 SYNC;
DROP TABLE IF EXISTS msrc SYNC;
DROP TABLE IF EXISTS mdst SYNC;

CREATE TABLE dst (p Int64, id Int64) ENGINE = ReplicatedMergeTree('/zookeeper/{database}/dst', 'r1') PARTITION BY p ORDER BY id SETTINGS max_table_size_rows = 3;
CREATE TABLE src (p Int64, id Int64) ENGINE = ReplicatedMergeTree('/zookeeper/{database}/src', 'r1') PARTITION BY p ORDER BY id;
CREATE TABLE src2 (p Int64, id Int64) ENGINE = ReplicatedMergeTree('/zookeeper/{database}/src2', 'r1') PARTITION BY p ORDER BY id;

-- A rejected REPLACE PARTITION keeps the deduplication blocks, so the retried insert is deduplicated.
INSERT INTO dst VALUES (1, 1);
INSERT INTO src SELECT 1, number FROM numbers(10);
ALTER TABLE dst REPLACE PARTITION 1 FROM src; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
INSERT INTO dst VALUES (1, 1);
SELECT count() FROM dst;

-- A REPLACE PARTITION that succeeds removes them, so the same insert is accepted again.
INSERT INTO src2 VALUES (1, 2);
ALTER TABLE dst REPLACE PARTITION 1 FROM src2;
INSERT INTO dst VALUES (1, 1);
SELECT id FROM dst ORDER BY id;

CREATE TABLE msrc (p Int64, id Int64) ENGINE = ReplicatedMergeTree('/zookeeper/{database}/msrc', 'r1') PARTITION BY p ORDER BY id;
CREATE TABLE mdst (p Int64, id Int64) ENGINE = ReplicatedMergeTree('/zookeeper/{database}/mdst', 'r1') PARTITION BY p ORDER BY id SETTINGS max_table_size_rows = 1;

-- A MOVE PARTITION rejected at its third part keeps the deduplication blocks of the source.
SYSTEM STOP MERGES msrc;
INSERT INTO msrc VALUES (1, 1);
INSERT INTO msrc VALUES (1, 2);
INSERT INTO msrc VALUES (1, 3);
ALTER TABLE msrc MOVE PARTITION 1 TO TABLE mdst; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
INSERT INTO msrc VALUES (1, 1);
SELECT count() FROM msrc;
SELECT count() FROM mdst;

-- A MOVE PARTITION that succeeds removes them.
ALTER TABLE mdst MODIFY SETTING max_table_size_rows = 0;
ALTER TABLE msrc MOVE PARTITION 1 TO TABLE mdst;
INSERT INTO msrc VALUES (1, 1);
SELECT count() FROM msrc;
SELECT count() FROM mdst;

DROP TABLE dst SYNC;
DROP TABLE src SYNC;
DROP TABLE src2 SYNC;
DROP TABLE msrc SYNC;
DROP TABLE mdst SYNC;
