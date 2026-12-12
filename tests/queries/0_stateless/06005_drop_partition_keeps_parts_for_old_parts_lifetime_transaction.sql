-- Tags: no-ordinary-database, no-fasttest, no-replicated-database, no-shared-merge-tree
-- Tag no-replicated-database, no-shared-merge-tree: replicated and shared tables remove the dropped parts at once

-- A long old_parts_lifetime, so that a kept part cannot age out while the test runs.
CREATE TABLE t_txn_drop (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_txn_drop_part (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_txn_replace (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_txn_immediate (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS old_parts_lifetime = 3600;
CREATE TABLE t_txn_src (k UInt32) ENGINE = MergeTree ORDER BY k;

SYSTEM STOP MERGES t_txn_drop;
SYSTEM STOP MERGES t_txn_drop_part;
SYSTEM STOP MERGES t_txn_replace;
SYSTEM STOP MERGES t_txn_immediate;

INSERT INTO t_txn_drop VALUES (1), (2), (3);
INSERT INTO t_txn_drop_part VALUES (1);
INSERT INTO t_txn_drop_part VALUES (2);
INSERT INTO t_txn_replace VALUES (1), (2), (3);
INSERT INTO t_txn_immediate VALUES (1), (2), (3);
INSERT INTO t_txn_src VALUES (4), (5);

BEGIN TRANSACTION;
ALTER TABLE t_txn_drop DROP PARTITION tuple();
COMMIT;

BEGIN TRANSACTION;
ALTER TABLE t_txn_drop_part DROP PART 'all_1_1_0';
COMMIT;

BEGIN TRANSACTION;
ALTER TABLE t_txn_replace REPLACE PARTITION tuple() FROM t_txn_src;
COMMIT;

BEGIN TRANSACTION;
ALTER TABLE t_txn_immediate DROP PARTITION tuple() SETTINGS drop_partition_removes_parts_immediately = 1;
COMMIT;

SELECT count() FROM t_txn_drop;
SELECT k FROM t_txn_drop_part ORDER BY k;
SELECT k FROM t_txn_replace ORDER BY k;
SELECT count() FROM t_txn_immediate;

-- The removed parts stay on disk as inactive parts, unless asked to remove them at once.
SELECT table, name FROM system.parts
WHERE database = currentDatabase() AND NOT active AND rows > 0 AND remove_time > toDateTime(0)
ORDER BY table, name;
