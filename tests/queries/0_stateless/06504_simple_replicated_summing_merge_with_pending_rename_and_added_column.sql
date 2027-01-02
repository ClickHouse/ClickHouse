-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`, which does not have the columns that were added later. A summing merge must not combine the rows
-- without such a column: the queries would calculate its default once for the combined row instead of the sum of the defaults.

SET enable_simple_replicated_merge_tree = 1, alter_sync = 0, async_insert = 0;

CREATE TABLE sum_later (k UInt64, u UInt64)
ENGINE = SimpleReplicatedSummingMergeTree('/clickhouse/tables/{database}/sum_later', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0,
    -- `OPTIMIZE FINAL` waits this long for the mutations before it gives up merging the parts.
    lock_acquire_timeout_for_background_operations = 1;

INSERT INTO sum_later VALUES (1, 10);
INSERT INTO sum_later VALUES (1, 20);
ALTER TABLE sum_later RENAME COLUMN u TO u2;
ALTER TABLE sum_later ADD COLUMN v UInt64 DEFAULT 1;

SELECT 'before merge', k, u2, v FROM sum_later FINAL;
OPTIMIZE TABLE sum_later FINAL SETTINGS alter_sync = 1;
SELECT 'after merge', k, u2, v FROM sum_later FINAL;

ALTER TABLE sum_later MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE sum_later DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'after mutations', k, u2, v FROM sum_later FINAL;
OPTIMIZE TABLE sum_later FINAL SETTINGS alter_sync = 1;
SELECT 'merged after mutations', k, u2, v FROM sum_later FINAL;

DROP TABLE sum_later SYNC;
