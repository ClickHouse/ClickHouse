-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`. A later `ALTER` that changes the default of a column creates no mutation, so the merge must write
-- the current default into the columns that the source parts do not have, not the previous one.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_default_changed SYNC;

CREATE TABLE t_default_changed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_changed', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_changed VALUES (1, 10);
INSERT INTO t_default_changed VALUES (2, 20);

ALTER TABLE t_default_changed ADD COLUMN v UInt64 DEFAULT 1 SETTINGS alter_sync = 0;
ALTER TABLE t_default_changed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_changed MODIFY COLUMN v UInt64 DEFAULT 2 SETTINGS alter_sync = 0;

SELECT 'constant', k, v FROM t_default_changed ORDER BY k;
OPTIMIZE TABLE t_default_changed FINAL;
SELECT 'constant', k, v FROM t_default_changed ORDER BY k;

ALTER TABLE t_default_changed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_changed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'constant', k, v FROM t_default_changed ORDER BY k;

DROP TABLE t_default_changed SYNC;

-- The current default refers to a renamed column by its new name.
CREATE TABLE t_default_changed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_changed_renamed', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_changed VALUES (1, 10);
INSERT INTO t_default_changed VALUES (2, 20);

ALTER TABLE t_default_changed ADD COLUMN v UInt64 DEFAULT u SETTINGS alter_sync = 0;
ALTER TABLE t_default_changed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_changed MODIFY COLUMN v UInt64 DEFAULT u2 * 2 SETTINGS alter_sync = 0;

SELECT 'renamed', k, v FROM t_default_changed ORDER BY k;
OPTIMIZE TABLE t_default_changed FINAL;
SELECT 'renamed', k, v FROM t_default_changed ORDER BY k;

ALTER TABLE t_default_changed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_changed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'renamed', k, v FROM t_default_changed ORDER BY k;

DROP TABLE t_default_changed SYNC;
