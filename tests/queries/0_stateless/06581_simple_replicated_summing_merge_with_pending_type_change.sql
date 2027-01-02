-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`. A summing merge must not combine the values of a column with its previous type if the type was changed:
-- the sum of `UInt8` values overflows, while the queries sum them as `UInt16`.

SET enable_simple_replicated_merge_tree = 1, alter_sync = 0, async_insert = 0;

CREATE TABLE sum_widen (k UInt64, v UInt8)
ENGINE = SimpleReplicatedSummingMergeTree('/clickhouse/tables/{database}/sum_widen', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0,
    -- `OPTIMIZE FINAL` waits this long for the mutations before it gives up merging the parts.
    lock_acquire_timeout_for_background_operations = 1;

INSERT INTO sum_widen VALUES (1, 200);
INSERT INTO sum_widen VALUES (1, 201);
ALTER TABLE sum_widen MODIFY COLUMN v UInt16;

SELECT 'before merge', k, v FROM sum_widen FINAL;
OPTIMIZE TABLE sum_widen FINAL SETTINGS alter_sync = 1;
SELECT 'after merge', k, v FROM sum_widen FINAL;

ALTER TABLE sum_widen MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE sum_widen DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'after mutations', k, v FROM sum_widen FINAL;
OPTIMIZE TABLE sum_widen FINAL SETTINGS alter_sync = 1;
SELECT 'merged after mutations', k, v FROM sum_widen;

DROP TABLE sum_widen SYNC;
