-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- A replica applies the metadata of an `ALTER` at once, without waiting for the mutations of the previous `ALTER` queries.
-- The parts that these mutations are not applied to yet are merged with the metadata that the table had before the `ALTER` queries.
-- Here the values cannot be converted to the new type of the column before the `UPDATE`,
-- and when a merge is assigned, its source parts cannot be mutated anymore, so a merge with the new type would never finish.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t SYNC;

-- The replica does not assign merges and mutations in background.
CREATE TABLE t (k UInt64, u UInt64, v String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
    SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t VALUES (1, 1, 'oops');
INSERT INTO t VALUES (2, 1, 'oops');

ALTER TABLE t RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t UPDATE v = '1' WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t MODIFY COLUMN v UInt8 SETTINGS alter_sync = 0;

-- It waits for the merge, and it throws if the merge fails.
OPTIMIZE TABLE t FINAL;
SELECT 'parts after the merge', name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;

ALTER TABLE t MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;

-- It waits for all mutations, and it throws if one of them fails.
ALTER TABLE t DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT * FROM t ORDER BY k;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't' AND NOT is_done;

DROP TABLE t SYNC;

-- A merge that deduplicates the rows is not assigned while the mutation of an `ALTER` is not applied to the parts:
-- it would compare the rows by the previous structure of the table.

CREATE TABLE t (k UInt64, c UInt64, v String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_deduplicate', 'r1') ORDER BY k
    SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t VALUES (1, 1, 'a');
INSERT INTO t VALUES (1, 2, 'a');

ALTER TABLE t DROP COLUMN c SETTINGS alter_sync = 0;

-- Without `FINAL`, the query does not wait until the parts can be merged.
OPTIMIZE TABLE t PARTITION tuple() DEDUPLICATE SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
SELECT 'rows before the mutation', count() FROM t;

ALTER TABLE t MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t DELETE WHERE 0 SETTINGS mutations_sync = 2;

-- With `FINAL`, because the parts can be already merged in background.
OPTIMIZE TABLE t FINAL DEDUPLICATE SETTINGS optimize_throw_if_noop = 1;
SELECT 'rows after the mutation and the merge', count() FROM t;

DROP TABLE t SYNC;
