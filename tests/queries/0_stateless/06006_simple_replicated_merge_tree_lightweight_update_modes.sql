-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- Lightweight updates (patch parts) are not supported yet. The queries that can choose between a lightweight update
-- and a mutation are executed as mutations, and the queries that require a lightweight update throw an exception.

SET enable_simple_replicated_merge_tree = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t SYNC;

-- A table with these settings supports lightweight updates with the other engines of the `MergeTree` family.
CREATE TABLE t (k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t VALUES (1, 1), (2, 2), (3, 3);

ALTER TABLE t UPDATE v = 20 WHERE k = 2 SETTINGS alter_update_mode = 'lightweight';
SELECT 'ALTER UPDATE', * FROM t ORDER BY k;

DELETE FROM t WHERE k = 1 SETTINGS lightweight_delete_mode = 'lightweight_update';
SELECT 'DELETE', * FROM t ORDER BY k;

ALTER TABLE t UPDATE v = 30 WHERE k = 3 SETTINGS alter_update_mode = 'lightweight_force'; -- { serverError SUPPORT_IS_DISABLED }
DELETE FROM t WHERE k = 2 SETTINGS lightweight_delete_mode = 'lightweight_update_force'; -- { serverError SUPPORT_IS_DISABLED }
UPDATE t SET v = 300 WHERE k = 3; -- { serverError NOT_IMPLEMENTED }

SELECT 'unchanged', * FROM t ORDER BY k;
SELECT 'patch parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND startsWith(name, 'patch');

DROP TABLE t SYNC;
