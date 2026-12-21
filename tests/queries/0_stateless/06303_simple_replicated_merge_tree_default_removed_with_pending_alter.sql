-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The parts that a pending mutation of an `ALTER` is not applied to yet are merged with the metadata that the table had
-- before that `ALTER`. A later `ALTER` that removes the default of a column, adds a default to a column that did not have it,
-- or changes `DEFAULT` to `MATERIALIZED` creates no mutation, so the merge must write into the columns that the source parts
-- do not have what the queries read from these parts now, not what the previous metadata tells.
-- If it is not possible (the type of the column was changed as well, the new default refers to a column that was added later,
-- or a column that the default refers to has another type or another expression now), the merge leaves the column out
-- when no source part has it, so the queries keep calculating its values. And when some source parts have the column,
-- the parts are not merged until the mutations are applied to them (`OPTIMIZE FINAL` waits for that, so it is not used for the check).

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_default_removed SYNC;

-- The default is removed: the queries read the default value of the type.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_removed', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
INSERT INTO t_default_removed VALUES (2, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt64 DEFAULT 1 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v REMOVE DEFAULT SETTINGS alter_sync = 0;

SELECT 'removed', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'removed', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'removed', k, v FROM t_default_removed ORDER BY k;

DROP TABLE t_default_removed SYNC;

-- The default is removed, and one of the parts has the column.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_removed_mixed', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
ALTER TABLE t_default_removed ADD COLUMN v UInt64 DEFAULT 1 SETTINGS alter_sync = 0;
INSERT INTO t_default_removed VALUES (2, 20, 50);

ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v REMOVE DEFAULT SETTINGS alter_sync = 0;

SELECT 'removed, one part has the column', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'removed, one part has the column', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'removed, one part has the column', k, v FROM t_default_removed ORDER BY k;

DROP TABLE t_default_removed SYNC;

-- A default is added to a column that did not have it.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_added', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
INSERT INTO t_default_removed VALUES (2, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt64 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v UInt64 DEFAULT u2 + 5 SETTINGS alter_sync = 0;

SELECT 'added', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'added', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'added', k, v FROM t_default_removed ORDER BY k;

DROP TABLE t_default_removed SYNC;

-- `DEFAULT` is changed to `MATERIALIZED` with another expression.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_materialized', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
INSERT INTO t_default_removed VALUES (2, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt64 DEFAULT 1 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v UInt64 MATERIALIZED k + 7 SETTINGS alter_sync = 0;

SELECT 'materialized', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'materialized', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'materialized', k, v FROM t_default_removed ORDER BY k;

DROP TABLE t_default_removed SYNC;

-- The type of the column is widened, and the new default does not fit into the previous type: the merge cannot write it
-- with the previous metadata. No part has the column, so the merge leaves it out.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_widened', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
INSERT INTO t_default_removed VALUES (2, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt8 DEFAULT 1 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v UInt16 DEFAULT 300 SETTINGS alter_sync = 0;

SELECT 'widened', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'widened', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'widened', k, v FROM t_default_removed ORDER BY k;
SELECT 'widened, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_removed' AND active;

DROP TABLE t_default_removed SYNC;

-- The new default refers to a column that was added later: the previous metadata does not have it.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_of_later_column', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
INSERT INTO t_default_removed VALUES (2, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt64 DEFAULT 1 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed ADD COLUMN w UInt64 DEFAULT k + 7 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v UInt64 DEFAULT w * 2 SETTINGS alter_sync = 0;

SELECT 'later column', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'later column', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'later column', k, v FROM t_default_removed ORDER BY k;
SELECT 'later column, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_removed' AND active;

DROP TABLE t_default_removed SYNC;

-- The default is the same, but the type of the column that it refers to is changed: the same expression gives another value.
CREATE TABLE t_default_removed (k UInt64, u UInt8, a UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_of_changed_type', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 1, 10);
INSERT INTO t_default_removed VALUES (2, 1, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt64 DEFAULT bitNot(u) SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN a TO b SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN u UInt16 SETTINGS alter_sync = 0;

SELECT 'argument of another type', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'argument of another type', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'argument of another type', k, v FROM t_default_removed ORDER BY k;
SELECT 'argument of another type, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_removed' AND active;

DROP TABLE t_default_removed SYNC;

-- The default is the same, but it refers to an `ALIAS` column whose expression is changed.
CREATE TABLE t_default_removed (k UInt64, u UInt64, a UInt64 ALIAS 1)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_of_changed_alias', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
INSERT INTO t_default_removed VALUES (2, 20);

ALTER TABLE t_default_removed ADD COLUMN v UInt64 DEFAULT a + k SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN a UInt64 ALIAS 2 SETTINGS alter_sync = 0;

SELECT 'argument with another expression', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'argument with another expression', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'argument with another expression', k, v FROM t_default_removed ORDER BY k;
SELECT 'argument with another expression, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_removed' AND active;

DROP TABLE t_default_removed SYNC;

-- The type of the column is widened, and one of the parts has the column: the merge has to write the column, and it cannot write
-- the new default with the previous type, so the parts are merged only after the mutations are applied to them.
CREATE TABLE t_default_removed (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_widened_mixed', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1, 10);
ALTER TABLE t_default_removed ADD COLUMN v UInt8 DEFAULT 1 SETTINGS alter_sync = 0;
INSERT INTO t_default_removed VALUES (2, 20, 50);

ALTER TABLE t_default_removed RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v UInt16 DEFAULT 300 SETTINGS alter_sync = 0;

SELECT 'widened, one part has the column', k, v FROM t_default_removed ORDER BY k;
OPTIMIZE TABLE t_default_removed PARTITION tuple() SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
SELECT 'widened, one part has the column', k, v FROM t_default_removed ORDER BY k;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
OPTIMIZE TABLE t_default_removed FINAL;
SELECT 'widened, one part has the column', k, v FROM t_default_removed ORDER BY k;
SELECT 'widened, one part has the column, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_removed' AND active;

DROP TABLE t_default_removed SYNC;

-- The merge is assigned before the `ALTER` that widens the type and changes the default, and it is done after it.
-- Its source parts cannot be mutated anymore, and it is not done with the current metadata: it leaves the column out.
CREATE TABLE t_default_removed (k UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_widened_after_merge', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_removed VALUES (1);
INSERT INTO t_default_removed VALUES (2);

ALTER TABLE t_default_removed ADD COLUMN v UInt8 DEFAULT 1 SETTINGS alter_sync = 0;

SYSTEM STOP REPLICATION QUEUES t_default_removed;
OPTIMIZE TABLE t_default_removed FINAL SETTINGS alter_sync = 0;
ALTER TABLE t_default_removed MODIFY COLUMN v UInt16 DEFAULT 300 SETTINGS alter_sync = 0;

SELECT 'merge assigned before', k, v FROM t_default_removed ORDER BY k;
SYSTEM START REPLICATION QUEUES t_default_removed;
SYSTEM SYNC REPLICA t_default_removed;
SELECT 'merge assigned before', k, v FROM t_default_removed ORDER BY k;
SELECT 'merge assigned before, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_removed' AND active;

ALTER TABLE t_default_removed MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_removed DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'merge assigned before', k, v FROM t_default_removed ORDER BY k;

DROP TABLE t_default_removed SYNC;
