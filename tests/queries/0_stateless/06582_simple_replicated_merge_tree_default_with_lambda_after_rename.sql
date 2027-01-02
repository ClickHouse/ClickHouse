-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`, and the current default of a column is renamed back to the previous names of the columns.
-- A lambda parameter with the previous name of a renamed column must not capture the column.

SET enable_simple_replicated_merge_tree = 1, alter_sync = 0, async_insert = 0;

CREATE TABLE lambda_default (k UInt64, a UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/lambda_default', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0,
    -- `OPTIMIZE FINAL` waits this long for the mutations before it gives up merging the parts.
    lock_acquire_timeout_for_background_operations = 1;

INSERT INTO lambda_default VALUES (1, 10);
INSERT INTO lambda_default VALUES (2, 20);
ALTER TABLE lambda_default ADD COLUMN v Array(UInt64) DEFAULT [1];
ALTER TABLE lambda_default RENAME COLUMN a TO b;
ALTER TABLE lambda_default MODIFY COLUMN v Array(UInt64) DEFAULT arrayMap(a -> a + b, [1]);

SELECT 'before merge', k, v FROM lambda_default ORDER BY k;
OPTIMIZE TABLE lambda_default FINAL SETTINGS alter_sync = 1;
SELECT 'after merge', k, v FROM lambda_default ORDER BY k;

ALTER TABLE lambda_default MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE lambda_default DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'after mutations', k, v FROM lambda_default ORDER BY k;
OPTIMIZE TABLE lambda_default FINAL SETTINGS alter_sync = 1;
SELECT 'merged after mutations', k, v FROM lambda_default ORDER BY k;

DROP TABLE lambda_default SYNC;
