-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-parallel, no-fasttest
-- no-parallel: the failpoint holds the mutations finalizing task of every table.
-- no-fasttest: a test that enables a failpoint must run alone, and such tests are kept out of the fast test.
-- `Replicated` databases do not support a non-permanent `DETACH TABLE`.

-- A finished mutation of a `ReplicatedMergeTree` table must be shown as done in `system.mutations`
-- right after the table is attached again, not only after the mutations finalizing task has run.

DROP TABLE IF EXISTS t_mutations_done_after_reattach SYNC;

CREATE TABLE t_mutations_done_after_reattach (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mutations_done_after_reattach', '1')
ORDER BY id;

INSERT INTO t_mutations_done_after_reattach VALUES (1, 1), (2, 2);

ALTER TABLE t_mutations_done_after_reattach DELETE WHERE id = 1 SETTINGS mutations_sync = 2;

SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't_mutations_done_after_reattach';

-- Hold the mutations finalizing task, so the status after the attach comes only from loading the mutations.
SYSTEM ENABLE FAILPOINT rmt_mutations_finalizing_task_skip;

DETACH TABLE t_mutations_done_after_reattach;
ATTACH TABLE t_mutations_done_after_reattach;
-- Loads the mutations from ZooKeeper if the table has not done it yet.
SYSTEM SYNC REPLICA t_mutations_done_after_reattach PULL;

SELECT command, is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't_mutations_done_after_reattach';

SYSTEM DISABLE FAILPOINT rmt_mutations_finalizing_task_skip;

SELECT * FROM t_mutations_done_after_reattach ORDER BY id;

DROP TABLE t_mutations_done_after_reattach SYNC;
